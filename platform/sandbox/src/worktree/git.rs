use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::io::{Read, Seek, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use super::environment::{Checkout, EnvironmentEntry, EnvironmentRoots};
use super::{conflict, failure, invalid, io, Id, Result, SourceIndex};

fn command(directory: &Path) -> Command {
    let mut command = Command::new("git");
    command.current_dir(directory);
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    command
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_ATTR_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args(["-c", "core.hooksPath=/dev/null", "-c", "gc.auto=0"])
        .stdin(Stdio::null());
    command
}

fn output(mut command: Command, args: &[impl AsRef<OsStr>]) -> Result<Output> {
    command.args(args).output().map_err(io)
}

fn checked(command: Command, args: &[impl AsRef<OsStr>]) -> Result<Vec<u8>> {
    let output = output(command, args)?;
    if output.status.success() {
        Ok(output.stdout)
    } else {
        Err(failure(format!(
            "git {} failed: {}",
            args[0].as_ref().to_string_lossy(),
            String::from_utf8_lossy(&output.stderr).trim()
        )))
    }
}

fn text(bytes: Vec<u8>) -> Result<String> {
    String::from_utf8(bytes)
        .map(|s| s.trim_end_matches('\n').to_owned())
        .map_err(|_| invalid("git returned an invalid UTF-8 identifier or path"))
}

fn path_string(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| invalid("worktree paths must be UTF-8"))
}

pub(super) fn source_checkout(path: &Path) -> Result<(PathBuf, String)> {
    let root = text(checked(command(path), &["rev-parse", "--show-toplevel"])?)?;
    let root = std::fs::canonicalize(root).map_err(io)?;
    let head = text(checked(
        command(&root),
        &["rev-parse", "--verify", "HEAD^{commit}"],
    )?)?;
    Ok((root, head))
}

pub(super) fn common_dir(source: &Path) -> Result<std::path::PathBuf> {
    let directory = text(checked(
        command(source),
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )?)?;
    std::fs::canonicalize(directory).map_err(io)
}

pub(super) fn checkout_root(source: &Path, common: &Path) -> Result<Option<PathBuf>> {
    let flags = text(checked(
        command(source),
        &["rev-parse", "--is-bare-repository", "--is-inside-work-tree"],
    )?)?;
    match flags.as_str() {
        "true\nfalse" => Ok(None),
        "false\ntrue" => {
            let root = text(checked(command(source), &["rev-parse", "--show-toplevel"])?)?;
            std::fs::canonicalize(root).map(Some).map_err(io)
        }
        _ => {
            let admin = text(checked(
                command(source),
                &["rev-parse", "--absolute-git-dir"],
            )?)?;
            let admin = Path::new(&admin);
            let link = admin.join("gitdir");
            match std::fs::read(&link) {
                Ok(path) => {
                    let checkout = admin.join(text(path)?);
                    std::fs::canonicalize(
                        checkout
                            .parent()
                            .ok_or_else(|| invalid("missing checkout root"))?,
                    )
                    .map(Some)
                    .map_err(io)
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let configured = output(
                        command(source),
                        &["config", "--path", "--get", "core.worktree"],
                    )?;
                    if configured.status.success() {
                        return std::fs::canonicalize(admin.join(text(configured.stdout)?))
                            .map(Some)
                            .map_err(io);
                    }
                    Ok(common
                        .file_name()
                        .filter(|name| *name == ".git")
                        .and_then(|_| common.parent())
                        .map(Path::to_path_buf))
                }
                Err(error) => Err(io(error)),
            }
        }
    }
}

pub(super) enum SnapshotInput<'a> {
    Source {
        roots: EnvironmentRoots,
        capture_id: Id,
    },
    Candidate(Option<&'a EnvironmentRoots>),
}

pub(super) struct Repository {
    pub directory: PathBuf,
}

impl Repository {
    pub fn initialize(&self, source: &Path) -> Result<()> {
        if !self.directory.join("HEAD").is_file() {
            let format = text(checked(
                command(source),
                &["rev-parse", "--show-object-format"],
            )?)?;
            checked(
                command(&self.directory),
                &[
                    "init",
                    "--bare",
                    "--quiet",
                    &format!("--object-format={format}"),
                ],
            )?;
        }
        Ok(())
    }

    pub fn import(&self, source: &Path, commit: &str) -> Result<()> {
        let format = text(checked(
            command(&self.directory),
            &["rev-parse", "--show-object-format"],
        )?)?;
        let length = if format == "sha256" { 64 } else { 40 };
        if commit.len() != length || !commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(invalid("a full Git commit ID is required"));
        }
        // Resolve the object in the configured source before transfer. Fetch
        // by object ID so no source ref or worktree is changed.
        let source_oid = text(checked(
            command(source),
            &["rev-parse", "--verify", &format!("{commit}^{{commit}}")],
        )?)?;
        if !source_oid.eq_ignore_ascii_case(commit) {
            return Err(invalid("the source ID must identify a commit"));
        }
        checked(
            command(&self.directory),
            &[
                "fetch",
                "--quiet",
                "--no-tags",
                "--depth=1",
                "--no-recurse-submodules",
                "--no-write-fetch-head",
                "--",
                path_string(source)?,
                &source_oid,
            ],
        )?;
        Ok(())
    }

    pub fn add_worktree(&self, workspace: &Path, commit: &str) -> Result<()> {
        checked(
            command(&self.directory),
            &[
                "worktree",
                "add",
                "--detach",
                "--quiet",
                "--",
                path_string(workspace)?,
                commit,
            ],
        )?;
        std::fs::remove_file(workspace.join(".git")).map_err(io)?;
        Ok(())
    }

    pub fn worktree_registration(&self, workspace: &Path) -> Result<Option<PathBuf>> {
        let registrations = self.directory.join("worktrees");
        if !super::is_directory(&registrations)? {
            return Ok(None);
        }
        let link = workspace.join(".git");
        let expected = path_string(&link)?.as_bytes();
        let entries = std::fs::read_dir(registrations).map_err(io)?;
        for entry in entries {
            let entry = entry.map_err(io)?;
            if !entry.file_type().map_err(io)?.is_dir() {
                continue;
            }
            let directory = entry.path();
            let gitdir = directory.join("gitdir");
            match std::fs::symlink_metadata(&gitdir) {
                Ok(metadata) if metadata.is_file() => {}
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(io(error)),
            }
            let file = std::fs::read(gitdir).map_err(io)?;
            if file.strip_suffix(b"\n").unwrap_or(&file) == expected {
                return Ok(Some(directory));
            }
        }
        Ok(None)
    }

    pub fn commit(
        &self,
        workspace: &Path,
        index: &Path,
        parent: &str,
        input: SnapshotInput<'_>,
    ) -> Result<(String, SourceIndex)> {
        let private_index = || self.index_command(workspace, index);
        let mut source_index = SourceIndex::default();
        let mut message = None;
        let tree = match input {
            SnapshotInput::Source { roots, capture_id } => {
                // The source ref marks publication. Identical trees captured
                // in the same second must still identify distinct baselines.
                if !roots.is_empty() {
                    message = Some(format!("Worktree snapshot with environment {capture_id}"));
                }
                source_index.environment_roots = roots;
                checked(private_index(), &["read-tree", parent])?;
                self.collect_source(workspace, index, workspace, &mut source_index)?
            }
            SnapshotInput::Candidate(roots) => self.collect_candidate(workspace, index, roots)?,
        };
        let commit = text(checked(
            private_index(),
            &[
                "commit-tree",
                &tree,
                "-m",
                message.as_deref().unwrap_or("Worktree snapshot"),
                "-p",
                parent,
            ],
        )?)?;
        Ok((commit, source_index))
    }

    fn index_command(&self, workspace: &Path, index: &Path) -> Command {
        let mut git = command(workspace);
        git.arg("--git-dir")
            .arg(&self.directory)
            .arg("--work-tree")
            .arg(workspace)
            .env("GIT_INDEX_FILE", index)
            .env("GIT_AUTHOR_NAME", "xGovernor")
            .env("GIT_AUTHOR_EMAIL", "worktree@xgovernor.local")
            .env("GIT_COMMITTER_NAME", "xGovernor")
            .env("GIT_COMMITTER_EMAIL", "worktree@xgovernor.local");
        git
    }

    // Only the trusted source may supply repositories, indexes and Git config.
    // Enumerate candidates ourselves so Git never discovers an embedded repo,
    // even through a gitfile. The branch lease keeps the directory tree stable.
    fn collect_candidate(
        &self,
        workspace: &Path,
        index: &Path,
        environment_roots: Option<&EnvironmentRoots>,
    ) -> Result<String> {
        let git = || self.index_command(workspace, index);
        // A checkpoint must preserve the execution state. Candidate ignore files
        // cannot decide which changes survive a fork or a later product export.
        if let Some(roots) = environment_roots {
            roots.check_candidate(workspace)?;
        }
        let mut directories = vec![PathBuf::new()];
        let mut files = Vec::new();
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(workspace.join(&directory)).map_err(io)? {
                let entry = entry.map_err(io)?;
                let name = entry.file_name();
                if name.as_bytes().eq_ignore_ascii_case(b".git") {
                    continue;
                }
                let path = directory.join(&name);
                if environment_roots.is_some_and(|roots| roots.contains(&path)) {
                    continue;
                }
                // Git opens these implicitly, even when they are absent from stdin.
                let kind = if name.as_bytes().eq_ignore_ascii_case(b".gitignore")
                    || name.as_bytes().eq_ignore_ascii_case(b".gitattributes")
                {
                    let metadata = entry.path().symlink_metadata().map_err(io)?;
                    if !metadata.is_file() && !metadata.is_dir() {
                        return Err(invalid(format!(
                            "{} must be a regular file or directory",
                            path.display()
                        )));
                    }
                    metadata.file_type()
                } else {
                    entry.file_type().map_err(io)?
                };
                if !(kind.is_dir() || kind.is_file() || kind.is_symlink()) {
                    continue;
                }
                if kind.is_dir() {
                    directories.push(path);
                } else {
                    files.extend_from_slice(path.as_os_str().as_bytes());
                    files.push(0);
                }
            }
        }
        checked(git(), &["read-tree", "--empty"])?;
        checked(
            self.with_input(git(), &files)?,
            &["update-index", "--add", "-z", "--stdin"],
        )?;
        text(checked(git(), &["write-tree"])?)
    }

    // Restoring an environment can recreate a deleted package directory.
    // Compare the two source trees before interpreting these paths as packages.
    pub fn removed_directories(&self, base: &str, candidate: &str) -> Result<BTreeSet<PathBuf>> {
        let changes = checked(
            command(&self.directory),
            &[
                "diff-tree",
                "--no-commit-id",
                "--raw",
                "-r",
                "-t",
                "-z",
                "--no-renames",
                "--diff-filter=DT",
                base,
                candidate,
                "--",
            ],
        )?;
        // Without rename detection each raw record has one NUL-delimited path.
        let mut fields = changes.split(|&b| b == 0).filter(|field| !field.is_empty());
        let mut removed = BTreeSet::new();
        while let Some(header) = fields.next() {
            let name = fields
                .next()
                .ok_or_else(|| invalid("incomplete Git tree change"))?;
            if header.starts_with(b":040000 ") {
                removed.insert(PathBuf::from(OsStr::from_bytes(name)));
            }
        }
        Ok(removed)
    }

    // Empty or ignored paths may disappear from the snapshot. A changed
    // checkout symlink could also redirect the saved environment on restore.
    pub fn verify_link_paths(&self, commit: &str, mut paths: Checkout) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }
        let tree = checked(command(&self.directory), &["ls-tree", "-rtz", commit])?;
        for (header, path) in staged_paths(&tree) {
            let Some((entry, location)) = paths.remove(path) else {
                continue;
            };
            let matches = match entry {
                None => true,
                Some(EnvironmentEntry::Directory) => header.starts_with(b"040000 "),
                Some(EnvironmentEntry::File { .. }) => header.starts_with(b"100"),
                Some(EnvironmentEntry::Symlink(target)) => {
                    let oid = header
                        .strip_prefix(b"120000 blob ")
                        .ok_or_else(|| invalid(format!("{location}: expected checkout symlink")))?;
                    checked(
                        command(&self.directory),
                        &["cat-file", "blob", std::str::from_utf8(oid).map_err(io)?],
                    )? == target.as_bytes()
                }
            };
            if !matches {
                return Err(invalid(format!(
                    "{location}: environment symlink depends on a changed checkout path"
                )));
            }
        }
        if let Some((_, location)) = paths.values().next() {
            return Err(invalid(format!(
                "{location}: environment symlink depends on an unsaved checkout path"
            )));
        }
        Ok(())
    }

    fn collect_source(
        &self,
        workspace: &Path,
        index: &Path,
        root: &Path,
        source_index: &mut SourceIndex,
    ) -> Result<String> {
        let private_index = || self.index_command(workspace, index);
        let source = || source_command(workspace);
        let write_index = || {
            let mut git = source();
            git.env("GIT_OBJECT_DIRECTORY", self.directory.join("objects"))
                .env("GIT_INDEX_FILE", index);
            git
        };
        let nested = nested_repositories(workspace, source)?;
        // The seed tree can still track a now ignored file removed from the
        // source index. Remove it before Git can ingest the installed copy.
        let environment = &source_index.environment_roots;
        let has_assets = workspace == root && !environment.is_empty();
        let excluded = |path: &Path| {
            path.ancestors()
                .any(|p| nested.contains_key(p) || (has_assets && environment.contains(p)))
        };
        let staged = checked(private_index(), &["ls-files", "--stage", "-z"])?;
        let names = checked(source(), &["ls-files", "--cached", "-z"])?;
        if has_assets {
            environment.check_git_paths(
                workspace,
                staged_paths(&staged)
                    .map(|(_, path)| path)
                    .chain(zpaths(&names)),
            )?;
        }
        let paths: Vec<_> = staged_paths(&staged)
            .filter(|(header, path)| header.starts_with(b"160000 ") || excluded(path))
            .flat_map(|(_, path)| path.as_os_str().as_bytes().iter().copied().chain([0]))
            .collect();
        if !paths.is_empty() {
            checked(
                self.with_input(private_index(), &paths)?,
                &["update-index", "--force-remove", "-z", "--stdin"],
            )?;
        }
        let add = write_index();
        let mut untracked = Vec::new();
        if has_assets {
            // Naming ignored directories even in negative pathspecs can make
            // git add fail. Filter literal names before writing any objects.
            checked(add, &["add", "--update"])?;
            untracked = checked(
                write_index(),
                &["ls-files", "--others", "--exclude-standard", "-z"],
            )?;
        } else if nested.is_empty() {
            checked(add, &["add", "--all"])?;
        } else {
            let mut exclude = Vec::new();
            for path in nested.keys() {
                exclude.extend_from_slice(b":(exclude,literal)");
                exclude.extend_from_slice(path.as_os_str().as_bytes());
                exclude.push(0);
            }
            checked(
                self.with_input(add, &exclude)?,
                &[
                    "add",
                    "--all",
                    "--pathspec-from-file=-",
                    "--pathspec-file-nul",
                ],
            )?;
        }
        let tracked_ignored = checked(
            source(),
            &[
                "ls-files",
                "--cached",
                "--ignored",
                "--exclude-standard",
                "-z",
            ],
        )?;
        let paths: Vec<_> = zpaths(&untracked)
            .chain(zpaths(&tracked_ignored))
            .filter(|path| !excluded(path))
            .flat_map(|path| path.as_os_str().as_bytes().iter().copied().chain([0]))
            .collect();
        if !paths.is_empty() {
            checked(
                self.with_input(write_index(), &paths)?,
                &["update-index", "--add", "--remove", "-z", "--stdin"],
            )?;
        }
        // The private import commit also contains untracked input. Keep the
        // original index membership separate, including initialized submodules.
        let prefix = workspace
            .strip_prefix(root)
            .map_err(|_| invalid("invalid source path"))?;
        if !prefix.as_os_str().is_empty() {
            source_index
                .repositories
                .push(path_string(prefix)?.to_owned());
        }
        for path in zpaths(&names) {
            if !nested.contains_key(path) {
                source_index
                    .tracked
                    .push(path_string(&prefix.join(path))?.to_owned());
            }
        }
        for (path, initialized) in nested {
            if !initialized {
                continue;
            }
            let child = workspace.join(&path);
            let scratch = tempfile::tempdir_in(&self.directory).map_err(io)?;
            let index = scratch.path().join("index");
            let mut read = source_command(&child);
            read.env("GIT_INDEX_FILE", &index);
            let head = output(
                source_command(&child),
                &["rev-parse", "--verify", "--quiet", "HEAD^{tree}"],
            )?;
            match head.status.code() {
                Some(0) => {
                    checked(read, &["read-tree", "HEAD"])?;
                }
                Some(1) => {
                    checked(read, &["read-tree", "--empty"])?;
                }
                _ => return Err(failure("could not resolve nested repository HEAD")),
            }
            let tree = self.collect_source(&child, &index, root, source_index)?;
            let mut prefix = OsString::from("--prefix=");
            prefix.push(path);
            prefix.push("/");
            checked(
                private_index(),
                &[OsStr::new("read-tree"), &prefix, OsStr::new(&tree)],
            )?;
        }
        text(checked(private_index(), &["write-tree"])?)
    }

    fn with_input(&self, mut git: Command, input: &[u8]) -> Result<Command> {
        let mut file = tempfile::tempfile_in(&self.directory).map_err(io)?;
        file.write_all(input).map_err(io)?;
        file.rewind().map_err(io)?;
        git.stdin(Stdio::from(file));
        Ok(git)
    }

    pub fn publish(&self, name: &str, commit: &str) -> Result<()> {
        self.update_ref(name, commit, None)
    }

    pub fn update_ref(&self, name: &str, commit: &str, previous: Option<&str>) -> Result<()> {
        let missing = "0".repeat(commit.len());
        checked(
            command(&self.directory),
            &["update-ref", name, commit, previous.unwrap_or(&missing)],
        )?;
        Ok(())
    }

    pub fn has_ref(&self, name: &str, commit: &str) -> Result<bool> {
        Ok(self.resolve(name)?.as_deref() == Some(commit))
    }

    pub fn verify(&self, name: &str, commit: &str) -> Result<()> {
        if self.has_ref(name, commit)? {
            Ok(())
        } else {
            Err(conflict("private Git ref does not match its ledger record"))
        }
    }

    pub fn retire(&self, name: &str, commit: &str) -> Result<()> {
        if let Some(actual) = self.resolve(name)? {
            if actual != commit {
                return Err(conflict("private Git ref does not match its ledger record"));
            }
            checked(
                command(&self.directory),
                &["update-ref", "-d", name, commit],
            )?;
        }
        Ok(())
    }

    pub fn resolve(&self, name: &str) -> Result<Option<String>> {
        let out = output(
            command(&self.directory),
            &["rev-parse", "--verify", "--quiet", name],
        )?;
        match out.status.code() {
            Some(0) => text(out.stdout).map(Some),
            Some(1) => Ok(None),
            _ => Err(failure(format!("cannot resolve private Git ref {name}"))),
        }
    }
}

pub(super) fn source_command(workspace: &Path) -> Command {
    let mut git = command(workspace);
    git.args([
        "-c",
        "core.excludesFile=/dev/null",
        "-c",
        "core.splitIndex=false",
        "-c",
        "core.fsmonitor=false",
    ]);
    git
}

fn zpaths(bytes: &[u8]) -> impl Iterator<Item = &Path> {
    bytes
        .split(|&byte| byte == 0)
        .filter(|entry| !entry.is_empty())
        .map(|entry| Path::new(OsStr::from_bytes(entry.strip_suffix(b"/").unwrap_or(entry))))
}

fn staged_paths(staged: &[u8]) -> impl Iterator<Item = (&[u8], &Path)> {
    staged.split(|&byte| byte == 0).filter_map(|entry| {
        let mut fields = entry.splitn(2, |&byte| byte == b'\t');
        let header = fields.next()?;
        let path = Path::new(OsStr::from_bytes(fields.next()?));
        Some((header, path))
    })
}

fn gitlinks(git: Command) -> Result<Vec<PathBuf>> {
    let staged = checked(git, &["ls-files", "--stage", "-z"])?;
    Ok(staged_paths(&staged)
        .filter(|(header, _)| header.starts_with(b"160000 "))
        .map(|(_, path)| path.to_path_buf())
        .collect())
}

fn nested_checkout(workspace: &Path, path: &Path) -> Result<bool> {
    let mut directory = workspace.to_path_buf();
    for component in path.components() {
        directory.push(component);
        match std::fs::symlink_metadata(&directory) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Ok(false),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(io(error)),
        }
    }
    let marker = directory.join(".git");
    match std::fs::symlink_metadata(&marker) {
        Ok(metadata) if metadata.is_dir() => Ok(marker.join("HEAD").is_file()),
        Ok(metadata) if metadata.is_file() => {
            let mut prefix = *b"gitdir: ";
            match std::fs::File::open(marker).and_then(|mut file| file.read_exact(&mut prefix)) {
                Ok(()) => Ok(&prefix == b"gitdir: "),
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
                Err(error) => Err(io(error)),
            }
        }
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io(error)),
    }
}

fn nested_repositories(
    workspace: &Path,
    git: impl Fn() -> Command,
) -> Result<BTreeMap<PathBuf, bool>> {
    let mut nested = BTreeMap::new();
    for path in gitlinks(git())? {
        nested.insert(path.clone(), nested_checkout(workspace, &path)?);
    }
    let names = checked(
        git(),
        &[
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
        ],
    )?;
    let mut checked_paths = BTreeSet::new();
    for name in names
        .split(|&byte| byte == 0)
        .filter(|name| !name.is_empty())
    {
        let (name, directory) = match name.strip_suffix(b"/") {
            Some(name) => (name, true),
            None => (name, false),
        };
        for path in Path::new(OsStr::from_bytes(name))
            .ancestors()
            .skip(usize::from(!directory))
            .take_while(|path| !path.as_os_str().is_empty())
        {
            if checked_paths.insert(path.to_path_buf()) && nested_checkout(workspace, path)? {
                nested.insert(path.to_path_buf(), true);
            }
        }
    }
    // Each child collects its own nested repositories.
    let roots = nested.keys().cloned().collect::<BTreeSet<_>>();
    nested.retain(|path, _| {
        !path
            .ancestors()
            .skip(1)
            .any(|parent| roots.contains(parent))
    });
    Ok(nested)
}

pub(super) fn uninitialized_submodules(workspace: &Path) -> Result<Vec<String>> {
    fn visit(root: &Path, prefix: &Path, missing: &mut Vec<String>) -> Result<()> {
        let workspace = root.join(prefix);
        for (path, initialized) in nested_repositories(&workspace, || source_command(&workspace))? {
            let path = prefix.join(path);
            if initialized {
                visit(root, &path, missing)?;
            } else {
                missing.push(path_string(&path)?.to_owned());
            }
        }
        Ok(())
    }
    let mut missing = Vec::new();
    visit(workspace, Path::new(""), &mut missing)?;
    Ok(missing)
}

pub(super) fn remove_index(root: &Path, id: &Id) -> Result<()> {
    for file in [
        root.join(format!("{id}.index")),
        root.join(format!("{id}.index.lock")),
    ] {
        match std::fs::remove_file(file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io(error)),
        }
    }
    Ok(())
}
