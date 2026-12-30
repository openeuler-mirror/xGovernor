//! Admission of explicitly selected, ignored directories in a source checkout.

use super::{git::source_command, invalid, io, isolation::Bwrap, ProviderControlError, Result};
use platform_workspace_paths::{environment_content, sensitive_environment};
use rustix::fs::{openat, readlinkat, statat, AtFlags, Dir, FileType, Mode, OFlags};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::File;
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

mod baseline;
mod content;
mod delta;
mod links;

pub(super) use baseline::Baseline;
pub(super) use delta::remove_delta;

// The originating link supplies safe diagnostics for a failed Git check.
// Missing entries are only used to prove a deletion against the original tree.
pub(super) type Checkout = BTreeMap<PathBuf, (Option<EnvironmentEntry>, String)>;

/// Limits count regular files and link targets, across all declared roots.
#[derive(Default, Clone, Copy)]
pub struct EnvironmentLimits {
    pub total_bytes: Option<u64>,
    pub files: Option<u64>,
    pub file_bytes: Option<u64>,
}

#[derive(Debug, Default, Clone, serde::Serialize)]
#[serde(transparent)]
pub struct EnvironmentRoots(BTreeSet<PathBuf>);

#[derive(Default)]
pub(super) struct CapturePolicy<'a> {
    pub protected: &'a [PathBuf],
    pub secrets: &'a [String],
    pub bwrap: Option<&'a Bwrap>,
}

// Path components are untrusted and may themselves contain credentials.
// Retain common structural names and a stable SHA-256 prefix for the rest.
fn label(path: &Path) -> String {
    if path.as_os_str().is_empty() {
        return ".".into();
    }
    path.iter()
        .map(|part| match part.to_str() {
            Some(
                name @ ("node_modules" | ".pnpm" | ".bin" | ".venv" | "bin" | "packages"
                | "credentials" | ".env" | ".env.example" | ".env.sample" | ".env.template"),
            ) => name.to_owned(),
            _ => format!(
                "#{}",
                &format!("{:x}", Sha256::digest(part.as_bytes()))[..12]
            ),
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn location(root: &Path, path: &Path) -> String {
    format!(
        "environment root={} relative={}",
        label(root),
        label(path.strip_prefix(root).unwrap_or(path))
    )
}

fn at<'a>(
    root: &'a Path,
    path: &'a Path,
) -> impl FnOnce(ProviderControlError) -> ProviderControlError + 'a {
    move |mut error| {
        let prefix = location(root, path);
        match &mut error {
            ProviderControlError::InvalidRequest { message }
            | ProviderControlError::Transport { message } => {
                *message = format!("{prefix}: {message}");
            }
            _ => {}
        }
        error
    }
}

struct ProtectedFiles(BTreeSet<(u64, u64)>);

impl ProtectedFiles {
    fn check(&self, stat: &rustix::fs::Stat) -> Result<()> {
        if self.0.contains(&(stat.st_dev as u64, stat.st_ino)) {
            return Err(invalid("environment aliases a protected host path"));
        }
        Ok(())
    }
}

impl EnvironmentRoots {
    // The provider uses canonical workspace roots. Check both names of a
    // configured symlink and retain file identities to catch hard links.
    fn protected_files(&self, workspace: &Path, paths: &[PathBuf]) -> Result<ProtectedFiles> {
        let mut identities = BTreeSet::new();
        for path in paths {
            let resolved = super::isolation::protected_directory(path)?;
            for root in &self.0 {
                let absolute = workspace.join(root);
                if super::overlaps(&absolute, path) || super::overlaps(&absolute, &resolved) {
                    return Err(at(root, root)(invalid(
                        "environment overlaps a protected host path",
                    )));
                }
            }
            match path.metadata() {
                Ok(meta) => {
                    identities.insert((meta.dev(), meta.ino()));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io(error)),
            }
        }
        Ok(ProtectedFiles(identities))
    }

    fn root_of<'a>(&self, path: &'a Path) -> Option<&'a Path> {
        path.ancestors().find(|p| self.contains(p))
    }

    fn location(&self, path: &Path) -> String {
        location(self.root_of(path).unwrap_or(path), path)
    }

    fn context<'a>(
        &'a self,
        path: &'a Path,
    ) -> impl FnOnce(ProviderControlError) -> ProviderControlError + 'a {
        move |error| at(self.root_of(path).unwrap_or(path), path)(error)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn contains(&self, path: &Path) -> bool {
        self.0.contains(path)
    }

    // A case-only rename can change the directory entries seen by the
    // checkpoint walker while the frozen spelling still resolves.
    pub(super) fn check_candidate(&self, workspace: &Path) -> Result<()> {
        for root in &self.0 {
            locate_root(workspace, root)?;
        }
        Ok(())
    }

    // Git may retain an older spelling in HEAD or the index. Compare
    // directory identities at the first divergent component, without
    // treating distinct names on a case-sensitive filesystem as aliases.
    pub(super) fn check_git_paths<'a>(
        &self,
        workspace: &Path,
        paths: impl Iterator<Item = &'a Path>,
    ) -> Result<()> {
        let mut parents = BTreeMap::new();
        for root in &self.0 {
            for prefix in root.ancestors().take_while(|p| p.parent().is_some()) {
                let (declared, _) = parents
                    .entry(prefix.parent().unwrap())
                    .or_insert_with(|| (BTreeSet::new(), BTreeSet::new()));
                declared.insert(prefix.file_name().unwrap());
            }
        }
        for path in paths {
            for prefix in path.ancestors() {
                if let Some((_, indexed)) = prefix.parent().and_then(|p| parents.get_mut(p)) {
                    indexed.insert(prefix.file_name().unwrap());
                }
            }
        }
        let anchor = directory(rustix::fs::CWD, workspace)?;
        for (parent, (declared, indexed)) in parents {
            let dir = source_directory(&anchor, parent)?;
            let mut identities = BTreeSet::new();
            for name in &declared {
                require_spelling(&dir, name)?;
                let stat = statat(&dir, *name, AtFlags::SYMLINK_NOFOLLOW).map_err(io)?;
                identities.insert((stat.st_dev, stat.st_ino));
            }
            for name in indexed.difference(&declared) {
                match statat(&dir, *name, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(stat) if identities.contains(&(stat.st_dev, stat.st_ino)) => {
                        return Err(invalid("ambiguous environment path in Git"));
                    }
                    Ok(_) | Err(rustix::io::Errno::NOENT) => {}
                    Err(error) => return Err(io(error)),
                }
            }
        }
        Ok(())
    }
}

enum RootLocation {
    Present(File),
    Absent,
    BlockedByFile,
}

// A missing or replaced ancestor hides the root. Never follow a link
// in its place, even to determine whether the old assets still exist.
fn locate_root(workspace: &Path, root: &Path) -> Result<RootLocation> {
    locate(workspace, root).map_err(at(root, root))
}

fn locate(workspace: &Path, root: &Path) -> Result<RootLocation> {
    let mut parent = directory(rustix::fs::CWD, workspace)?;
    let mut parts = root.iter().peekable();
    while let Some(name) = parts.next() {
        let stat = match statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => return Ok(RootLocation::Absent),
            Err(error) => return Err(io(error)),
        };
        require_spelling(&parent, name)?;
        if parts.peek().is_none() {
            return Ok(RootLocation::Present(parent));
        }
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::RegularFile => return Ok(RootLocation::BlockedByFile),
            FileType::Directory => parent = directory(&parent, Path::new(name))?,
            _ => return Err(invalid("redirected environment root ancestor")),
        }
    }
    Err(invalid("empty environment root"))
}

#[derive(Debug, Clone)]
pub enum EnvironmentEntry {
    Directory,
    File { bytes: u64 },
    Symlink(String),
}

#[derive(Debug)]
pub struct AdmittedEnvironment {
    pub roots: EnvironmentRoots,
    pub entries: BTreeMap<PathBuf, EnvironmentEntry>,
}

fn check_entry(path: &Path, kind: FileType) -> Result<()> {
    if kind == FileType::RegularFile && path.to_str().and_then(environment_content).is_some() {
        // The parent directories have already passed their own path checks.
        return Ok(());
    }
    check_path(path, kind.is_dir())
}

fn check_path(path: &Path, directory: bool) -> Result<()> {
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    let scratch = name
        .strip_prefix("mcts-solver.")
        .or_else(|| name.strip_prefix("mcts-verify."));
    if name.eq_ignore_ascii_case(".git")
        || matches!(name, ".xgovernor" | ".mcts")
        || scratch.is_some_and(|s| s.len() == 6 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
    {
        return Err(invalid("private path in environment"));
    }
    if sensitive_environment(
        path.to_str()
            .ok_or_else(|| invalid("invalid environment path encoding"))?,
        directory,
    ) {
        return Err(invalid("sensitive path in environment"));
    }
    Ok(())
}

/// Check the host selection without opening a checkout or walking its contents.
pub fn validate_roots(paths: &[String]) -> Result<EnvironmentRoots> {
    let mut roots = BTreeSet::new();
    for path in paths {
        let path = path.strip_suffix('/').unwrap_or(path);
        if path.contains(['*', '?', '[', ']', '\\', '\0'])
            || path.as_bytes().get(1) == Some(&b':')
            || path.split('/').any(|p| matches!(p, "" | "." | ".."))
        {
            return Err(at(Path::new(path), Path::new(""))(invalid(
                "expected normalized repository-relative environment directory",
            )));
        }
        let path = Path::new(path);
        // Git may read control files without an explicit pathspec, including
        // when a candidate replaces a declared directory with a regular file.
        if path.file_name().is_some_and(|name| {
            let name = name.to_string_lossy();
            name.eq_ignore_ascii_case(".gitignore") || name.eq_ignore_ascii_case(".gitattributes")
        }) {
            return Err(at(path, path)(invalid(
                "environment root conflicts with Git control file",
            )));
        }
        for prefix in path.ancestors().take_while(|p| p.parent().is_some()) {
            check_path(prefix, true).map_err(at(path, prefix))?;
        }
        if !roots.insert(path.to_owned()) {
            return Err(at(path, path)(invalid("duplicate environment root")));
        }
    }
    for root in &roots {
        if let Some(parent) = root.ancestors().skip(1).find(|p| roots.contains(*p)) {
            return Err(at(parent, root)(invalid("overlapping environment roots")));
        }
    }
    Ok(EnvironmentRoots(roots))
}

fn check_git(workspace: &Path, root: &Path) -> Result<()> {
    let failed = || invalid("cannot verify environment Git identity");
    let index = source_command(workspace)
        .args(["--literal-pathspecs", "ls-files", "--cached", "-z", "--"])
        .arg(root)
        .output()
        .map_err(|_| failed())?;
    if !index.status.success() {
        return Err(failed());
    }
    if !index.stdout.is_empty() {
        return Err(invalid("environment root conflicts with tracked files"));
    }
    // Git cannot re-include descendants of an excluded directory.
    let ignored = source_command(workspace)
        .args(["check-ignore", "--no-index", "-q", "--"])
        .arg(Path::new(".").join(root))
        .output()
        .map_err(|_| failed())?;
    match ignored.status.code() {
        Some(0) => Ok(()),
        Some(1) => Err(invalid("environment directory is not ignored")),
        _ => Err(failed()),
    }
}

fn directory(parent: impl AsFd, name: &Path) -> Result<File> {
    openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|_| invalid("expected accessible environment directory without symlink ancestors"))
}

fn open_file(parent: impl AsFd, name: &Path) -> Result<File> {
    openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|_| invalid("cannot open environment file"))
}

fn check_repository_boundary(dir: &File) -> Result<()> {
    let exists = |name: &str| match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Ok(_) => Ok(true),
        Err(_) => Err(invalid("cannot verify environment repository boundary")),
    };
    if exists(".git")? || (exists("HEAD")? && exists("objects")? && exists("refs")?) {
        return Err(invalid("nested repository in environment path"));
    }
    Ok(())
}

fn require_spelling(parent: &File, name: &OsStr) -> Result<()> {
    for entry in Dir::read_from(parent).map_err(io)? {
        if entry.map_err(io)?.file_name().to_bytes() == name.as_bytes() {
            return Ok(());
        }
    }
    Err(invalid(
        "environment path must match the directory entry exactly",
    ))
}

fn source_directory(workspace: &File, root: &Path) -> Result<File> {
    let mut dir = workspace
        .try_clone()
        .map_err(|_| invalid("cannot open environment workspace"))?;
    for part in root {
        require_spelling(&dir, part)?;
        dir = directory(&dir, Path::new(part))?;
        check_repository_boundary(&dir)?;
    }
    Ok(dir)
}

#[derive(Default)]
struct Budget {
    limits: EnvironmentLimits,
    files: u64,
    bytes: u64,
}

impl Budget {
    fn charge(&mut self, size: u64) -> Result<()> {
        if self.limits.file_bytes.is_some_and(|max| size > max) {
            return Err(invalid("environment file size limit exceeded"));
        }
        self.files += 1;
        if self.limits.files.is_some_and(|max| self.files > max) {
            return Err(invalid("environment file count limit exceeded"));
        }
        self.bytes = self
            .bytes
            .checked_add(size)
            .ok_or_else(|| invalid("environment size overflow"))?;
        if self.limits.total_bytes.is_some_and(|max| self.bytes > max) {
            return Err(invalid("environment total byte limit exceeded"));
        }
        Ok(())
    }
}

/// Enumerate only the selected trees. Links may also reference checkout paths,
/// which are verified separately and never added to the environment.
pub fn admit_environment(
    workspace: &Path,
    paths: &[String],
    limits: EnvironmentLimits,
    known_secrets: &[String],
) -> Result<AdmittedEnvironment> {
    enumerate(
        workspace,
        validate_roots(paths)?,
        limits,
        known_secrets,
        None,
        None,
    )
}

fn enumerate(
    workspace: &Path,
    roots: EnvironmentRoots,
    limits: EnvironmentLimits,
    known_secrets: &[String],
    mut capture: Option<&mut baseline::Capture>,
    bwrap: Option<&Bwrap>,
) -> Result<AdmittedEnvironment> {
    let mut entries = BTreeMap::new();
    let mut budget = Budget {
        limits,
        ..Default::default()
    };
    let mut scanner = content::Scanner::new(known_secrets);
    let anchor = directory(rustix::fs::CWD, workspace)?;
    for root in &roots.0 {
        let dir = source_directory(&anchor, root).map_err(at(root, root))?;
        check_git(workspace, root).map_err(at(root, root))?;
        if let Some(capture) = &mut capture {
            capture
                .directory(root, &rustix::fs::fstat(&dir).map_err(super::io)?)
                .map_err(at(root, root))?;
        }
        entries.insert(root.clone(), EnvironmentEntry::Directory);
        let unreadable = |_| at(root, root)(invalid("cannot enumerate environment directory"));
        let mut pending = vec![(root.clone(), Dir::new(dir).map_err(unreadable)?)];
        while let Some((parent, stream)) = pending.last_mut() {
            let Some(entry) = stream.next() else {
                pending.pop();
                continue;
            };
            let dir = stream.fd().map_err(unreadable)?;
            let entry = entry.map_err(unreadable)?;
            let name = entry
                .file_name()
                .to_str()
                .map_err(|_| invalid("invalid environment path encoding"))?;
            if matches!(name, "." | "..") {
                continue;
            }
            let path = parent.join(name);
            let mut child_dir = None;
            let kind = (|| -> Result<_> {
                let stat = statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(io)?;
                let file_type = FileType::from_raw_mode(stat.st_mode);
                check_entry(&path, file_type)?;
                Ok(match file_type {
                    FileType::Directory => {
                        let child = directory(dir, Path::new(name))?;
                        check_repository_boundary(&child)?;
                        if let Some(capture) = &mut capture {
                            capture.directory(&path, &stat)?;
                        }
                        child_dir = Some(Dir::new(child).map_err(io)?);
                        EnvironmentEntry::Directory
                    }
                    FileType::RegularFile => {
                        let mut file = open_file(dir, Path::new(name))?;
                        let meta = file
                            .metadata()
                            .map_err(|_| invalid("cannot inspect environment file"))?;
                        if !meta.is_file()
                            || meta.len() != stat.st_size as u64
                            || meta.ino() != stat.st_ino
                            || meta.dev() != stat.st_dev as u64
                        {
                            return Err(invalid("environment file changed during admission"));
                        }
                        budget.charge(meta.len())?;
                        if let Some(capture) = &mut capture {
                            capture.file(&path, &stat, &file, &mut scanner)?;
                        } else {
                            scanner.scan(&path, &mut file, &meta)?;
                        }
                        EnvironmentEntry::File { bytes: meta.len() }
                    }
                    FileType::Symlink => {
                        let target = readlinkat(dir, name, Vec::new())
                            .map_err(|_| invalid("cannot read environment symlink"))?
                            .into_string()
                            .map_err(|_| invalid("invalid environment symlink encoding"))?;
                        budget.charge(target.len() as u64)?;
                        if let Some(capture) = &mut capture {
                            capture.symlink(&path, &stat, &target)?;
                        }
                        EnvironmentEntry::Symlink(target)
                    }
                    _ => return Err(invalid("unsupported special file in environment")),
                })
            })()
            .map_err(at(root, &path))?;
            if let Some(child) = child_dir {
                pending.push((path.clone(), child));
            }
            entries.insert(path, kind);
        }
    }
    let checkout = links::captured(
        &anchor,
        &roots,
        &entries,
        capture.as_ref().map(|c| &c.protected),
        bwrap,
    )?;
    if let Some(capture) = capture {
        capture.checkout = checkout;
    }
    Ok(AdmittedEnvironment { roots, entries })
}
