use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::io::{Read, Seek, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use super::{conflict, failure, invalid, io, Id, Result};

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

    pub fn owns_worktree(&self, workspace: &Path) -> Result<bool> {
        Ok(self.worktree_registration(workspace)?.is_some())
    }

    pub fn remove_worktree(&self, workspace: &Path) -> Result<()> {
        if let Some(registration) = self.worktree_registration(workspace)? {
            if super::is_directory(workspace)? {
                Self::restore_git_link(workspace, &registration)?;
            }
            checked(
                command(&self.directory),
                &[
                    "worktree",
                    "remove",
                    "--force",
                    "--force",
                    "--",
                    path_string(workspace)?,
                ],
            )?;
        }
        super::remove_directory(workspace)
    }

    fn worktree_registration(&self, workspace: &Path) -> Result<Option<PathBuf>> {
        let link = workspace.join(".git");
        let expected = path_string(&link)?.as_bytes();
        let entries = match std::fs::read_dir(self.directory.join("worktrees")) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io(error)),
        };
        for entry in entries {
            let entry = entry.map_err(io)?;
            if !entry.file_type().map_err(io)?.is_dir() {
                continue;
            }
            let directory = entry.path();
            match std::fs::read(directory.join("gitdir")) {
                Ok(file) if file.strip_suffix(b"\n").unwrap_or(&file) == expected => {
                    return Ok(Some(directory));
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io(error)),
            }
        }
        Ok(None)
    }

    fn restore_git_link(workspace: &Path, registration: &Path) -> Result<()> {
        let link = workspace.join(".git");
        let contents = format!("gitdir: {}\n", path_string(registration)?);
        match std::fs::symlink_metadata(&link) {
            Ok(metadata)
                if metadata.is_file()
                    && std::fs::read(&link).map_err(io)? == contents.as_bytes() =>
            {
                Ok(())
            }
            Ok(_) => Err(conflict(
                "worktree Git link differs from the private repository",
            )),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let mut file = std::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&link)
                    .map_err(io)?;
                file.write_all(contents.as_bytes()).map_err(io)
            }
            Err(error) => Err(io(error)),
        }
    }

    pub fn commit(
        &self,
        workspace: &Path,
        index: &Path,
        parent: &str,
        from_source: bool,
    ) -> Result<(String, Vec<String>)> {
        let private_index = || self.index_command(workspace, index);
        checked(private_index(), &["read-tree", parent])?;
        let mut missing = Vec::new();
        let tree = self.collect(workspace, index, from_source, workspace, &mut missing)?;
        let commit = text(checked(
            private_index(),
            &[
                "commit-tree",
                &tree,
                "-m",
                "Worktree snapshot",
                "-p",
                parent,
            ],
        )?)?;
        Ok((commit, missing))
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

    fn collect(
        &self,
        workspace: &Path,
        index: &Path,
        from_source: bool,
        root: &Path,
        missing: &mut Vec<String>,
    ) -> Result<String> {
        let private_index = || self.index_command(workspace, index);
        let source = || {
            if from_source {
                source_command(workspace)
            } else {
                private_index()
            }
        };
        let write_index = || {
            let mut git = source();
            git.env("GIT_OBJECT_DIRECTORY", self.directory.join("objects"))
                .env("GIT_INDEX_FILE", index);
            git
        };
        let nested = nested_repositories(workspace, source)?;
        // Remove old links from the seed tree even if the user has staged a
        // replacement. Only paths registered or discovered now are excluded.
        let staged = checked(private_index(), &["ls-files", "--stage", "-z"])?;
        let paths: Vec<_> = staged_paths(&staged)
            .filter(|(header, path)| {
                header.starts_with(b"160000 ")
                    || path.ancestors().any(|parent| nested.contains_key(parent))
            })
            .flat_map(|(_, path)| path.as_os_str().as_bytes().iter().copied().chain([0]))
            .collect();
        if !paths.is_empty() {
            checked(
                self.with_input(private_index(), &paths)?,
                &["update-index", "--force-remove", "-z", "--stdin"],
            )?;
        }
        let add = write_index();
        if nested.is_empty() {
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
        if from_source {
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
            let paths: Vec<_> = zpaths(&tracked_ignored)
                .filter(|path| !nested.keys().any(|root| path.starts_with(root)))
                .flat_map(|path| path.as_os_str().as_bytes().iter().copied().chain([0]))
                .collect();
            if !paths.is_empty() {
                checked(
                    self.with_input(write_index(), &paths)?,
                    &["update-index", "--add", "--remove", "-z", "--stdin"],
                )?;
            }
        }
        for (path, initialized) in nested {
            if !initialized {
                let absolute = workspace.join(path);
                let relative = absolute
                    .strip_prefix(root)
                    .map_err(|_| invalid("invalid submodule path"))?;
                missing.push(path_string(relative)?.to_owned());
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
            let tree = self.collect(&child, &index, true, root, missing)?;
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
        checked(
            command(&self.directory),
            &["update-ref", name, commit, &"0".repeat(commit.len())],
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

    fn resolve(&self, name: &str) -> Result<Option<String>> {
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

fn source_command(workspace: &Path) -> Command {
    let mut git = command(workspace);
    git.env_remove("GIT_CONFIG_GLOBAL").args([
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
