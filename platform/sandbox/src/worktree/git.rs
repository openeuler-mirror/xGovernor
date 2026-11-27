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

pub(super) fn common_dir(source: &Path) -> Result<std::path::PathBuf> {
    let directory = text(checked(
        command(source),
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )?)?;
    std::fs::canonicalize(directory).map_err(io)
}

pub(super) fn worktree_paths(directory: &Path) -> Result<Vec<PathBuf>> {
    let result = output(
        command(directory),
        &["worktree", "list", "--porcelain", "-z"],
    )?;
    let raw = if result.status.success() {
        return Ok(result
            .stdout
            .split(|&byte| byte == 0)
            .filter_map(|item| item.strip_prefix(b"worktree "))
            .map(|path| PathBuf::from(std::ffi::OsStr::from_bytes(path)))
            .collect());
    } else {
        // Git versions shipped in older task images lack the NUL form.
        checked(command(directory), &["worktree", "list", "--porcelain"])?
    };
    raw.split(|&byte| byte == b'\n')
        .filter_map(|entry| entry.strip_prefix(b"worktree "))
        .map(unquote_worktree_path)
        .collect()
}

fn unquote_worktree_path(raw: &[u8]) -> Result<PathBuf> {
    use std::ffi::{OsStr, OsString};
    use std::os::unix::ffi::OsStringExt;

    if !raw.starts_with(b"\"") {
        return Ok(PathBuf::from(OsStr::from_bytes(raw)));
    }
    let raw = raw
        .strip_prefix(b"\"")
        .and_then(|path| path.strip_suffix(b"\""))
        .ok_or_else(|| invalid("unterminated Git worktree path"))?;
    let mut decoded = Vec::new();
    let mut bytes = raw.iter().copied();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            decoded.push(byte);
            continue;
        }
        let byte = match bytes.next() {
            Some(byte @ (b'\\' | b'"')) => byte,
            Some(b'a') => 7,
            Some(b'b') => 8,
            Some(b't') => b'\t',
            Some(b'n') => b'\n',
            Some(b'v') => 11,
            Some(b'f') => 12,
            Some(b'r') => b'\r',
            Some(a @ b'0'..=b'3') => {
                let mut value = a - b'0';
                for _ in 0..2 {
                    let digit = bytes
                        .next()
                        .filter(|b| (b'0'..=b'7').contains(b))
                        .ok_or_else(|| invalid("invalid Git worktree path octal escape"))?;
                    value = value * 8 + (digit - b'0');
                }
                value
            }
            _ => return Err(invalid("invalid Git worktree path escape")),
        };
        decoded.push(byte);
    }
    Ok(OsString::from_vec(decoded).into())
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
        Ok(worktree_paths(&self.directory)?
            .iter()
            .any(|path| path == workspace))
    }

    pub fn remove_worktree(&self, workspace: &Path) -> Result<()> {
        if self.owns_worktree(workspace)? {
            if super::is_directory(workspace)? {
                self.restore_git_link(workspace)?;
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

    fn restore_git_link(&self, workspace: &Path) -> Result<()> {
        use std::io::Write;
        let link = workspace.join(".git");
        let expected = path_string(&link)?.as_bytes();
        for entry in std::fs::read_dir(self.directory.join("worktrees")).map_err(io)? {
            let entry = entry.map_err(io)?;
            if !entry.file_type().map_err(io)?.is_dir() {
                continue;
            }
            let directory = entry.path();
            let file = match std::fs::read(directory.join("gitdir")) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(io(error)),
            };
            if file.strip_suffix(b"\n").unwrap_or(&file) != expected {
                continue;
            }
            let contents = format!("gitdir: {}\n", path_string(&directory)?);
            match std::fs::symlink_metadata(&link) {
                Ok(metadata)
                    if metadata.is_file()
                        && std::fs::read(&link).map_err(io)? == contents.as_bytes() => {}
                Ok(_) => {
                    return Err(conflict(
                        "worktree Git link differs from the private repository",
                    ))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let mut file = std::fs::OpenOptions::new()
                        .create_new(true)
                        .write(true)
                        .open(&link)
                        .map_err(io)?;
                    file.write_all(contents.as_bytes()).map_err(io)?;
                }
                Err(error) => return Err(io(error)),
            }
            return Ok(());
        }
        Err(conflict("worktree Git identity is missing"))
    }

    pub fn commit(&self, workspace: &Path, index: &Path, parent: Option<&str>) -> Result<String> {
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
        checked(
            command_for_index(),
            &["read-tree", parent.unwrap_or("--empty")],
        )?;
        checked(command_for_index(), &["add", "--all"])?;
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
        let mut args = vec!["commit-tree", &tree, "-m", "Worktree snapshot"];
        if let Some(parent) = parent {
            args.extend(["-p", parent]);
        }
        text(checked(command_for_index(), &args)?)
    }

    pub fn restore_home(&self, home: &Path, index: &Path, commit: &str) -> Result<()> {
        let git = || {
            let mut git = command(home);
            git.arg("--git-dir")
                .arg(&self.directory)
                .arg("--work-tree")
                .arg(home)
                .env("GIT_INDEX_FILE", index);
            git
        };
        checked(git(), &["read-tree", commit])?;
        checked(git(), &["checkout-index", "--all"])?;
        Ok(())
    }

    pub fn publish(&self, name: &str, commit: &str) -> Result<()> {
        checked(
            command(&self.directory),
            &["update-ref", name, commit, &"0".repeat(commit.len())],
        )?;
        Ok(())
    }

    pub fn verify(&self, name: &str, commit: &str) -> Result<()> {
        if self.resolve(name)?.as_deref() == Some(commit) {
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
