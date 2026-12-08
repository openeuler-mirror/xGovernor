use std::io::{Seek, Write};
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

fn output(mut command: Command, args: &[&str]) -> Result<Output> {
    command.args(args).output().map_err(io)
}

fn checked(command: Command, args: &[&str]) -> Result<Vec<u8>> {
    let output = output(command, args)?;
    if output.status.success() {
        Ok(output.stdout)
    } else {
        Err(failure(format!(
            "git {} failed: {}",
            args[0],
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
    ) -> Result<String> {
        let command_for_index = || {
            let mut command = command(workspace);
            command
                .arg("--git-dir")
                .arg(&self.directory)
                .arg("--work-tree")
                .arg(workspace)
                .env("GIT_INDEX_FILE", index)
                .env("GIT_AUTHOR_NAME", "xGovernor")
                .env("GIT_AUTHOR_EMAIL", "worktree@xgovernor.local")
                .env("GIT_COMMITTER_NAME", "xGovernor")
                .env("GIT_COMMITTER_EMAIL", "worktree@xgovernor.local");
            command
        };
        checked(command_for_index(), &["read-tree", parent])?;
        if from_source {
            // Read the source's Git ignore rules, but write objects and index
            // entries only to the run's private repository.
            let source = || {
                let mut git = command(workspace);
                git.env_remove("GIT_CONFIG_GLOBAL").args([
                    "-c",
                    "core.splitIndex=false",
                    "-c",
                    "core.fsmonitor=false",
                ]);
                git
            };
            let private_index = || {
                let mut git = source();
                git.env("GIT_OBJECT_DIRECTORY", self.directory.join("objects"))
                    .env("GIT_INDEX_FILE", index);
                git
            };
            checked(private_index(), &["add", "--all"])?;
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
            if !tracked_ignored.is_empty() {
                let mut paths = tempfile::tempfile_in(&self.directory).map_err(io)?;
                paths.write_all(&tracked_ignored).map_err(io)?;
                paths.rewind().map_err(io)?;
                let mut git = private_index();
                git.stdin(Stdio::from(paths));
                checked(git, &["update-index", "--add", "--remove", "-z", "--stdin"])?;
            }
        } else {
            checked(command_for_index(), &["add", "--all"])?;
        }
        let entries = checked(command_for_index(), &["ls-files", "--stage", "-z"])?;
        if entries
            .split(|&byte| byte == 0)
            .any(|entry| entry.starts_with(b"160000 "))
        {
            return Err(invalid(
                "snapshot contains a nested Git repository or submodule",
            ));
        }
        let tree = text(checked(command_for_index(), &["write-tree"])?)?;
        text(checked(
            command_for_index(),
            &[
                "commit-tree",
                &tree,
                "-m",
                "Worktree snapshot",
                "-p",
                parent,
            ],
        )?)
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
