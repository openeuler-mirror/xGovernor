//! Give Git a private view of the index, file names and repository ignore rules.
//! Git never opens the original repository's config, hooks or working tree.
use super::{root::entries, *};
use std::{fs, io, os::unix::fs::PermissionsExt};
use tempfile::TempDir;

pub(super) fn snapshot(root: &Root, limits: WorkspaceLimits) -> Result<(TempDir, Inventory)> {
    let view = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let mut budget = limits.git_metadata_max_bytes;
    mirror(&root.directory, view.path(), 0, &mut 0, &mut budget, limits)?;
    let mut inventory = Inventory::default();
    collect(
        root,
        Path::new(""),
        view.path(),
        &mut budget,
        limits,
        &mut inventory,
    )?;
    Ok((view, inventory))
}

#[derive(Default)]
pub(super) struct Inventory {
    pub(super) files: BTreeSet<String>,
    pub(super) uninitialized: BTreeSet<String>,
}

fn collect(
    root: &Root,
    prefix: &Path,
    view: &Path,
    budget: &mut Option<u64>,
    limits: WorkspaceLimits,
    inventory: &mut Inventory,
) -> Result<()> {
    let checkout = root.repository().join(prefix);
    let directory = root.checkout_directory(prefix)?;
    let local_view = view.join(prefix);
    copy_repository(root, &checkout, &directory, &local_view, budget, limits)?;
    let staged = git(&local_view, &["ls-files", "--stage", "-z"])?;
    let links = staged
        .split(|b| *b == 0)
        .filter(|entry| entry.starts_with(b"160000 "))
        .map(|entry| {
            let path = entry
                .splitn(2, |b| *b == b'\t')
                .nth(1)
                .context("invalid index entry")?;
            Ok(std::str::from_utf8(path)?)
        })
        .collect::<Result<BTreeSet<_>>>()?;
    let listed = git(
        &local_view,
        &["ls-files", "-c", "-o", "--exclude-standard", "-z"],
    )?;
    let names = listed.split(|b| *b == 0).filter(|name| !name.is_empty());
    let mut children = BTreeSet::new();
    for name in names {
        let name = std::str::from_utf8(name).context("non-UTF-8 workspace path is unsupported")?;
        let name = name.strip_suffix('/').unwrap_or(name);
        ensure!(safe_path(name), "unsafe workspace path: {name}");
        let path = prefix.join(name);
        let display = path
            .to_str()
            .context("non-UTF-8 workspace path is unsupported")?;
        if sensitive(display) {
            inventory.files.insert(display.to_owned());
        } else if let Some(child) = Path::new(name)
            .ancestors()
            .filter(|parent| !parent.as_os_str().is_empty())
            .filter(|parent| local_view.join(parent).join(".git").is_dir())
            .last()
        {
            children.insert(prefix.join(child));
        } else if links.contains(name) {
            inventory.uninitialized.insert(display.to_owned());
        } else {
            inventory.files.insert(display.to_owned());
        }
    }
    for child in children {
        collect(root, &child, view, budget, limits, inventory)?;
    }
    Ok(())
}

fn create_metadata(view: &Path) -> Result<PathBuf> {
    let metadata = view.join(".git");
    fs::create_dir_all(metadata.join("objects"))?;
    fs::create_dir_all(metadata.join("refs"))?;
    fs::create_dir_all(metadata.join("info"))?;
    fs::write(metadata.join("HEAD"), b"ref: refs/heads/workspace\n")?;
    Ok(metadata)
}

fn copy_repository(
    root: &Root,
    checkout: &Path,
    directory_fd: &File,
    view: &Path,
    budget: &mut Option<u64>,
    limits: WorkspaceLimits,
) -> Result<()> {
    let local = directory(directory_fd, OsStr::new(".git"))?;
    let (git, common) = match local {
        Some(git) => (git.try_clone()?, git),
        None => worktree_metadata(root, checkout, directory_fd)?,
    };
    let metadata = create_metadata(view)?;
    let head =
        read(&git, OsStr::new("HEAD"), Some(4096))?.context("Git repository HEAD is missing")?;
    fs::write(metadata.join("HEAD"), head)?;
    let hash_len = configure_index_format(&common, view, limits.git_auxiliary_file_max_bytes)?;
    copy(
        &git,
        &metadata,
        OsStr::new("index"),
        limits.git_index_max_bytes,
        budget,
    )?;
    for entry in entries(&git)? {
        let name = entry?;
        if name.to_str().is_some_and(|name| {
            name.strip_prefix("sharedindex.").is_some_and(|sha| {
                sha.len() == hash_len && sha.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        }) {
            copy(&git, &metadata, &name, limits.git_index_max_bytes, budget)?;
        }
    }
    if let Some(info) = directory(&common, OsStr::new("info"))? {
        copy(
            &info,
            &metadata.join("info"),
            OsStr::new("exclude"),
            limits.git_auxiliary_file_max_bytes,
            budget,
        )?;
    }
    Ok(())
}

fn worktree_metadata(root: &Root, checkout: &Path, directory: &File) -> Result<(File, File)> {
    let pointer = read(directory, OsStr::new(".git"), Some(4096))?
        .context("expected a Git repository root")?;
    let pointer = std::str::from_utf8(&pointer)?
        .trim_end_matches(['\n', '\r'])
        .strip_prefix("gitdir: ")
        .filter(|path| !path.is_empty())
        .context("invalid Git worktree metadata reference")?;
    let (git_path, git) = root.git_directory(checkout, Path::new(pointer))?;
    let common = read(&git, OsStr::new("commondir"), Some(4096))?;
    if let Some(common) = common {
        let backlink = read(&git, OsStr::new("gitdir"), Some(4096))?
            .context("Git worktree metadata is missing its back-reference")?;
        let backlink = Path::new(std::str::from_utf8(&backlink)?.trim_end_matches(['\n', '\r']));
        let backlink = root.scoped_path(&git_path, backlink)?;
        ensure!(
            backlink == checkout.join(".git"),
            "Git worktree metadata belongs to a different checkout"
        );
        let common = std::str::from_utf8(&common)?.trim_end_matches(['\n', '\r']);
        let (_, common) = root.git_directory(&git_path, Path::new(common))?;
        Ok((git, common))
    } else {
        // A repository initialized with --separate-git-dir has no commondir.
        Ok((git.try_clone()?, git))
    }
}

fn configure_index_format(common: &File, view: &Path, limit: Option<u64>) -> Result<usize> {
    let Some(config) = read(common, OsStr::new("config"), limit)? else {
        return Ok(40);
    };
    let input = tempfile::NamedTempFile::new_in(view)?;
    fs::write(input.path(), config)?;
    let output = Command::new("git")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args(["config", "--no-includes", "--file"])
        .arg(input.path())
        .args(["--get", "extensions.objectFormat"])
        .output()?;
    match (output.status.code(), output.stdout.as_slice()) {
        (Some(1), b"") | (Some(0), b"sha1\n") => Ok(40),
        (Some(0), b"sha256\n") => {
            fs::write(
                view.join(".git/config"),
                "[core]\n\trepositoryformatversion = 1\n[extensions]\n\tobjectformat = sha256\n",
            )?;
            Ok(64)
        }
        _ => anyhow::bail!("invalid or unsupported Git repository object format"),
    }
}

fn mirror(
    directory_fd: &File,
    destination: &Path,
    depth: usize,
    count: &mut usize,
    budget: &mut Option<u64>,
    limits: WorkspaceLimits,
) -> Result<()> {
    ensure!(
        limits.git_max_depth.is_none_or(|limit| depth <= limit),
        "workspace directory depth limit exceeded"
    );
    for entry in entries(directory_fd)? {
        let name = entry?;
        if name == ".git" {
            continue;
        }
        *count += 1;
        ensure!(
            limits.git_max_entries.is_none_or(|limit| *count <= limit),
            "workspace inventory limit exceeded; reduce scope"
        );
        let path = destination.join(&name);
        if let Some(child) = directory(directory_fd, &name)? {
            fs::create_dir(&path)?;
            // Sensitive subtrees are not read. The index still reports any tracked paths.
            if !sensitive(name.to_str().unwrap_or_default()) {
                if directory(&child, OsStr::new(".git"))?.is_some()
                    || read(&child, OsStr::new(".git"), Some(4096))?
                        .is_some_and(|pointer| pointer.starts_with(b"gitdir: "))
                {
                    create_metadata(&path)?;
                }
                mirror(&child, &path, depth + 1, count, budget, limits)?;
            }
        } else if name == ".gitignore" {
            copy(
                directory_fd,
                destination,
                &name,
                limits.git_auxiliary_file_max_bytes,
                budget,
            )?;
        } else {
            File::create_new(path)?;
        }
    }
    Ok(())
}

fn directory(parent: &File, name: &OsStr) -> Result<Option<File>> {
    match open_at(parent, name, libc::O_DIRECTORY) {
        Ok(child) => Ok(Some(child)),
        Err(error)
            if matches!(
                error.raw_os_error(),
                Some(libc::ENOENT | libc::ENOTDIR | libc::ELOOP)
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

fn copy(
    parent: &File,
    destination: &Path,
    name: &OsStr,
    limit: Option<u64>,
    budget: &mut Option<u64>,
) -> Result<()> {
    if let Some(bytes) = read(parent, name, limit.into_iter().chain(*budget).min())? {
        if let Some(remaining) = budget {
            *remaining -= bytes.len() as u64;
        }
        fs::write(destination.join(name), bytes)?;
    }
    Ok(())
}

fn read(parent: &File, name: &OsStr, limit: Option<u64>) -> Result<Option<Vec<u8>>> {
    let file = match open_at(parent, name, libc::O_NONBLOCK) {
        Ok(file) => file,
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ELOOP) =>
        {
            return Ok(None)
        }
        Err(error) => return Err(error.into()),
    };
    if !file.metadata()?.is_file() {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    match limit {
        Some(limit) => file.take(limit.saturating_add(1)).read_to_end(&mut bytes)?,
        None => (&file).read_to_end(&mut bytes)?,
    };
    ensure!(
        limit.is_none_or(|limit| bytes.len() as u64 <= limit),
        "Git inventory metadata limit exceeded"
    );
    Ok(Some(bytes))
}
