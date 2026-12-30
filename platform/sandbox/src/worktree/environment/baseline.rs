//! A run owns one immutable copy of the admitted tree, outside Git.

use super::{
    check_git, content::Scanner, directory, enumerate, locate_root, open_file, require_spelling,
    source_directory, validate_roots, CapturePolicy, EnvironmentLimits, EnvironmentRoots,
    ProtectedFiles, RootLocation,
};
use crate::worktree::{
    conflict, invalid, io, is_directory, remove_directory, repository, Result, SOURCE_REF,
};
use rustix::fs::{mkdirat, openat, statat, symlinkat, AtFlags, Mode, OFlags, Stat};
use rustix::io::Errno;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

#[derive(Serialize, Deserialize)]
pub(super) struct Entry {
    mode: u32,
    #[serde(flatten)]
    pub(super) kind: Kind,
    #[serde(skip)]
    original: Stamp,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub(super) enum Kind {
    Directory,
    File {
        bytes: u64,
        sha256: String,
    },
    Symlink {
        target: String,
        bytes: u64,
        sha256: String,
    },
}

impl Entry {
    // Branches receive writable copies, even for read-only installations.
    pub(super) fn branch_mode(&self) -> u32 {
        self.mode & 0o777
            | match self.kind {
                Kind::Directory => 0o700,
                Kind::File { .. } => 0o600,
                Kind::Symlink { .. } => 0,
            }
    }
}

#[derive(Default, PartialEq)]
struct Stamp {
    device: u64,
    inode: u64,
    ctime: (i64, i64),
    size: i64,
    mode: u32,
}

impl From<&Stat> for Stamp {
    fn from(stat: &Stat) -> Self {
        Self {
            device: stat.st_dev as u64,
            inode: stat.st_ino,
            ctime: (stat.st_ctime as i64, stat.st_ctime_nsec as i64),
            size: stat.st_size,
            mode: stat.st_mode as u32,
        }
    }
}

pub(super) struct Capture {
    pub(super) checkout: super::Checkout,
    pub(super) protected: ProtectedFiles,
    tree: PathBuf,
    entries: BTreeMap<PathBuf, Entry>,
}

impl Capture {
    fn record(&mut self, path: &Path, stat: &Stat, kind: Kind) {
        self.entries.insert(
            path.to_owned(),
            Entry {
                mode: stat.st_mode as u32 & 0o777,
                kind,
                original: stat.into(),
            },
        );
    }

    pub(super) fn directory(&mut self, path: &Path, stat: &Stat) -> Result<()> {
        fs::create_dir_all(self.tree.join(path)).map_err(io)?;
        self.record(path, stat, Kind::Directory);
        Ok(())
    }

    pub(super) fn symlink(&mut self, path: &Path, stat: &Stat, target: &str) -> Result<()> {
        self.record(
            path,
            stat,
            Kind::Symlink {
                target: target.into(),
                bytes: target.len() as u64,
                sha256: format!("{:x}", Sha256::digest(target.as_bytes())),
            },
        );
        Ok(())
    }

    pub(super) fn file(
        &mut self,
        path: &Path,
        stat: &Stat,
        source: &File,
        scanner: &mut Scanner,
    ) -> Result<()> {
        self.protected.check(stat)?;
        let mut copy = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o400)
            .open(self.tree.join(path))
            .map_err(io)?;
        let bytes = stat.st_size as u64;
        duplicate(source, &copy, bytes, reflink)?;
        copy.rewind().map_err(io)?;
        let meta = copy.metadata().map_err(io)?;
        let sha256 = scanner.scan(path, &mut copy, &meta)?;
        self.record(path, stat, Kind::File { bytes, sha256 });
        Ok(())
    }
}

pub struct Pending {
    protected: Vec<PathBuf>,
    env: PathBuf,
    pub roots: EnvironmentRoots,
    capture: Capture,
    requires_secrets: bool,
    committed: bool,
}

impl Drop for Pending {
    fn drop(&mut self) {
        if !self.committed {
            if let Err(error) = remove_directory(&self.env) {
                tracing::warn!(%error, "could not remove incomplete environment capture");
            }
        }
    }
}

impl Pending {
    pub fn publish(
        mut self,
        workspace: &Path,
        commit: &str,
        publish_source: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        repository(self.env.parent().unwrap())
            .verify_link_paths(commit, std::mem::take(&mut self.capture.checkout))?;
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o400)
            .open(self.env.join("manifest"))
            .map_err(io)?;
        let mut writer = BufWriter::new(file);
        serde_json::to_writer(&mut writer, &(commit, &self.roots, self.requires_secrets))
            .map_err(io)?;
        writer.write_all(b"\n").map_err(io)?;
        serde_json::to_writer(&mut writer, &self.capture.entries).map_err(io)?;
        writer.flush().map_err(io)?;

        // Recheck earlier files too. A directory's ctime covers additions and
        // removals, but not in-place edits to an already scanned child.
        let protected = self.roots.protected_files(workspace, &self.protected)?;
        let anchor = directory(rustix::fs::CWD, workspace)?;
        for root in &self.roots.0 {
            source_directory(&anchor, root).map_err(self.roots.context(root))?;
            check_git(workspace, root).map_err(self.roots.context(root))?;
        }
        for (path, entry) in &self.capture.entries {
            let parent = descend(&anchor, path.parent().unwrap(), false)
                .map_err(self.roots.context(path))?;
            let stat = statat(parent, path.file_name().unwrap(), AtFlags::SYMLINK_NOFOLLOW)
                .map_err(io)
                .map_err(self.roots.context(path))?;
            protected.check(&stat).map_err(self.roots.context(path))?;
            if Stamp::from(&stat) != entry.original {
                return Err(self.roots.context(path)(invalid(
                    "environment changed during capture",
                )));
            }
        }
        fs::rename(&self.capture.tree, self.env.join("baseline")).map_err(io)?;
        publish_source()?;
        self.committed = true;
        Ok(())
    }
}

pub struct Baseline {
    pub id: String,
    pub(super) requires_secrets: bool,
    pub roots: EnvironmentRoots,
    dir: File,
    pub(super) manifest: BufReader<File>,
}

impl Baseline {
    pub fn stage(
        state: &Path,
        workspace: &Path,
        paths: &[String],
        limits: EnvironmentLimits,
        policy: CapturePolicy<'_>,
    ) -> Result<Option<Pending>> {
        if paths.is_empty() {
            return Ok(None);
        }
        let roots = validate_roots(paths)?;
        let CapturePolicy {
            protected,
            secrets,
            bwrap,
        } = policy;
        let files = roots.protected_files(workspace, protected)?;
        let env = state.join("environment");
        fs::DirBuilder::new().mode(0o700).create(&env).map_err(io)?;
        let mut pending = Pending {
            protected: protected.to_vec(),
            capture: Capture {
                checkout: Default::default(),
                protected: files,
                tree: env.join("staging"),
                entries: BTreeMap::new(),
            },
            env,
            roots,
            requires_secrets: secrets.iter().any(|s| !s.is_empty()),
            committed: false,
        };
        let capture = &mut pending.capture;
        enumerate(
            workspace,
            pending.roots.clone(),
            limits,
            secrets,
            Some(capture),
            bwrap,
        )?;
        // Create links only after the entire graph has passed admission.
        for (path, entry) in &capture.entries {
            if let Kind::Symlink { target, .. } = &entry.kind {
                std::os::unix::fs::symlink(target, capture.tree.join(path))
                    .map_err(io)
                    .map_err(pending.roots.context(path))?;
            }
        }
        Ok(Some(pending))
    }

    pub fn open(state: &Path) -> Result<Option<Self>> {
        let env = state.join("environment");
        if !is_directory(&env)? {
            return Ok(None);
        }
        Self::published(state)?
            .map(Some)
            .ok_or_else(|| conflict("environment capture is incomplete"))
    }

    // The manifest is usable only with the matching source ref. An older
    // import may still own that ref when a new capture is interrupted.
    pub fn published(state: &Path) -> Result<Option<Self>> {
        let env = state.join("environment");
        if !is_directory(&env.join("baseline"))? {
            return Ok(None);
        }
        let Some(source) = repository(state).resolve(SOURCE_REF)? else {
            return Ok(None);
        };
        let dir = directory(rustix::fs::CWD, &env)?;
        let file = open_file(&dir, Path::new("manifest"))?;
        if !file.metadata().map_err(io)?.is_file() {
            return Err(invalid("expected regular environment manifest"));
        }
        let mut manifest = BufReader::new(file);
        let mut header = String::new();
        manifest.read_line(&mut header).map_err(io)?;
        let (commit, paths, requires_secrets): (String, Vec<String>, bool) =
            serde_json::from_str(&header).map_err(io)?;
        if commit != source {
            return Ok(None);
        }
        let roots = validate_roots(&paths)?;
        if roots.is_empty() {
            return Err(invalid("missing frozen environment roots"));
        }
        Ok(Some(Self {
            id: commit,
            requires_secrets,
            roots,
            dir,
            manifest,
        }))
    }

    pub fn materialize_with(
        self,
        workspace: &Path,
        removed: &BTreeSet<PathBuf>,
        clone: fn(&File, &File) -> rustix::io::Result<()>,
    ) -> Result<Vec<PathBuf>> {
        let mut links = Vec::new();
        let entries: BTreeMap<PathBuf, Entry> =
            serde_json::from_reader(self.manifest).map_err(io)?;
        let source = directory(&self.dir, Path::new("baseline"))?;
        let destination = directory(rustix::fs::CWD, workspace)?;
        let mut blocked = BTreeSet::new();
        for root in &self.roots.0 {
            if !matches!(entries.get(root).map(|e| &e.kind), Some(Kind::Directory)) {
                return Err(self.roots.context(root)(invalid(
                    "missing environment root in manifest",
                )));
            }
            // A candidate file can occupy an ancestor even when restoring
            // without the candidate delta. Preserve it and skip only that tree.
            match locate_root(workspace, root)? {
                RootLocation::Absent => {}
                RootLocation::BlockedByFile => {
                    blocked.insert(root.as_path());
                }
                _ => {
                    return Err(self.roots.context(root)(invalid(
                        "unexpected checkout entry at environment root",
                    )))
                }
            }
        }
        // Path ordering visits parents first. Only ancestors above an asset
        // root may be shared with the Git checkout.
        for (path, entry) in entries {
            self.roots.validate_entry(&path)?;
            if removed.contains(&path)
                || (!blocked.is_empty() && path.ancestors().any(|p| blocked.contains(p)))
            {
                continue;
            }
            let materialize = || -> Result<()> {
                let parent = path.parent().unwrap();
                let name = path.file_name().unwrap();
                let dest = descend(&destination, parent, self.roots.contains(&path))?;
                // Give the branch owner write access, keeping executable bits but
                // never transferring set-id or other special permissions.
                let mode = entry.branch_mode();
                match entry.kind {
                    Kind::Directory => {
                        mkdirat(&dest, name, Mode::RWXU).map_err(io)?;
                        if self.roots.contains(&path) {
                            require_spelling(&dest, name)?;
                        }
                        directory(&dest, Path::new(name))?
                            .set_permissions(Permissions::from_mode(mode))
                            .map_err(io)?;
                    }
                    Kind::File { bytes, .. } => {
                        let src = descend(&source, parent, false)?;
                        let input = open_file(src, Path::new(name))?;
                        let output = create_file(&dest, Path::new(name))?;
                        duplicate(&input, &output, bytes, clone)?;
                        output
                            .set_permissions(Permissions::from_mode(mode))
                            .map_err(io)?;
                    }
                    Kind::Symlink { target, sha256, .. } => {
                        if format!("{:x}", Sha256::digest(target.as_bytes())) != sha256 {
                            return Err(invalid("environment link manifest mismatch"));
                        }
                        symlinkat(target.as_str(), dest, name).map_err(io)?;
                        links.push(path.clone());
                    }
                }
                Ok(())
            };
            materialize().map_err(self.roots.context(&path))?;
        }
        Ok(links)
    }
}

impl EnvironmentRoots {
    pub(super) fn validate_entry(&self, path: &Path) -> Result<()> {
        if !path
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
            || !path.ancestors().any(|p| self.contains(p))
        {
            return Err(invalid("invalid environment manifest path"));
        }
        Ok(())
    }
}

pub(super) fn create_file(parent: &File, name: &Path) -> Result<File> {
    openat(
        parent,
        name,
        OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )
    .map(File::from)
    .map_err(io)
}

pub(super) fn descend(anchor: &File, path: &Path, create: bool) -> Result<File> {
    let mut dir = anchor.try_clone().map_err(io)?;
    for part in path {
        if create {
            match mkdirat(&dir, part, Mode::RWXU) {
                Ok(()) | Err(Errno::EXIST) => {}
                Err(e) => return Err(io(e)),
            }
            require_spelling(&dir, part)?;
        }
        dir = directory(&dir, Path::new(part))?;
    }
    Ok(dir)
}

#[cfg(target_os = "linux")]
pub(super) fn reflink(output: &File, input: &File) -> rustix::io::Result<()> {
    rustix::fs::ioctl_ficlone(output, input)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn reflink(_: &File, _: &File) -> rustix::io::Result<()> {
    Err(Errno::NOTSUP)
}

pub(super) fn duplicate(
    input: &File,
    mut output: &File,
    bytes: u64,
    clone: impl FnOnce(&File, &File) -> rustix::io::Result<()>,
) -> Result<()> {
    let meta = input.metadata().map_err(io)?;
    if !meta.is_file() || meta.len() != bytes {
        return Err(invalid("environment file changed during copy"));
    }
    match clone(output, input) {
        Ok(()) => {}
        Err(
            Errno::XDEV | Errno::NOTSUP | Errno::INVAL | Errno::NOTTY | Errno::NOSYS | Errno::PERM,
        ) => {
            std::io::copy(&mut input.take(bytes), &mut output).map_err(io)?;
        }
        Err(error) => return Err(io(error)),
    }
    if output.metadata().map_err(io)?.len() != bytes {
        return Err(invalid("incomplete environment copy"));
    }
    Ok(())
}
