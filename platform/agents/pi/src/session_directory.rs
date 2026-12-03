use platform_agent_support::RuntimeHostError;
use std::io;
use std::path::{Path, PathBuf};
use tokio::fs;
use uuid::Uuid;

pub(crate) fn validate_runtime_id(runtime_id: &str) -> Result<(), RuntimeHostError> {
    if runtime_id.is_empty()
        || runtime_id.len() > 128
        || runtime_id.starts_with('.')
        || !runtime_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return Err(RuntimeHostError::InvalidRequest {
            message: "invalid Pi runtime_id".into(),
        });
    }
    Ok(())
}

fn directory_unavailable(error: io::Error) -> RuntimeHostError {
    RuntimeHostError::Unavailable {
        message: format!("pi_session_state_lost: {error}"),
    }
}

async fn canonical_directory(path: &Path) -> Result<PathBuf, RuntimeHostError> {
    let metadata = fs::symlink_metadata(path)
        .await
        .map_err(directory_unavailable)?;
    if !metadata.is_dir() {
        return Err(RuntimeHostError::InvalidRequest {
            message: "Pi session directory must be a directory and cannot be a symbolic link"
                .into(),
        });
    }
    fs::canonicalize(path).await.map_err(directory_unavailable)
}

async fn checked_child(root: &Path, path: PathBuf) -> Result<PathBuf, RuntimeHostError> {
    if canonical_directory(&path).await? != path || path.parent() != Some(root) {
        return Err(RuntimeHostError::InvalidRequest {
            message: "Pi session directory must be directly inside its session root".into(),
        });
    }
    Ok(path)
}

pub(crate) async fn create(
    root: &Path,
    runtime_id: &str,
    branch: bool,
) -> Result<PathBuf, RuntimeHostError> {
    validate_runtime_id(runtime_id)?;
    fs::create_dir_all(root)
        .await
        .map_err(directory_unavailable)?;
    let root = canonical_directory(root).await?;
    let name = if branch {
        format!(".branch-{runtime_id}-{}", Uuid::new_v4())
    } else {
        // Keep the on-disk name used by tools that collect the live transcript.
        runtime_id.to_owned()
    };
    let path = root.join(name);
    match platform_agent_support::process::create_private_dir(&path).await {
        Ok(()) => {}
        Err(error) if !branch && error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(directory_unavailable(error)),
    }
    checked_child(&root, path).await
}

fn is_branch_directory(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .and_then(|suffix| Uuid::parse_str(suffix).ok().map(|id| (suffix, id)))
        .is_some_and(|(suffix, id)| id.to_string() == suffix)
}

pub(crate) async fn reopen(
    configured_root: &Path,
    runtime_id: &str,
    stored_path: &Path,
    owner: Option<&str>,
) -> Result<PathBuf, RuntimeHostError> {
    validate_runtime_id(runtime_id)?;
    let root = canonical_directory(configured_root).await?;
    let name = stored_path.file_name().and_then(|name| name.to_str());
    // Legacy branch directories do not encode their owner. Their records
    // must name the runtime explicitly.
    let owned_name = name.filter(|name| match owner {
        Some(owner) if owner == runtime_id => {
            *name == runtime_id
                || is_branch_directory(name, &format!(".branch-{runtime_id}-"))
                || is_branch_directory(name, "branch-")
        }
        None => *name == runtime_id,
        Some(_) => false,
    });
    if let Some(name) = owned_name {
        let path = root.join(name);
        if stored_path == path || stored_path == configured_root.join(name) {
            return checked_child(&root, path).await;
        }
    }
    Err(RuntimeHostError::InvalidRequest {
        message: "Pi live state does not reference an owned directory inside the session root; create a new checkpoint before branching".into(),
    })
}

#[cfg(unix)]
pub(crate) mod checkpoint_credentials {
    use std::ffi::CString;
    use std::fs::{File, OpenOptions};
    use std::io::{self, Read, Write};
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::path::Path;

    const DIRECTORY: &std::ffi::CStr = c".checkpoint-credentials";

    fn secure(file: &File, directory: bool) -> io::Result<()> {
        let metadata = file.metadata()?;
        let (kind, mode) = if directory {
            (metadata.is_dir(), 0o700)
        } else {
            (metadata.is_file(), 0o600)
        };
        if !kind || metadata.mode() & 0o7777 != mode || metadata.uid() != unsafe { libc::geteuid() }
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    fn open_at(directory: &File, name: &std::ffi::CStr, flags: i32, mode: u32) -> io::Result<File> {
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                name.as_ptr(),
                flags | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                mode as libc::c_uint,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    fn directory(root: &Path, create: bool) -> io::Result<File> {
        let root = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(root)?;
        if create && unsafe { libc::mkdirat(root.as_raw_fd(), DIRECTORY.as_ptr(), 0o700) } < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::AlreadyExists {
                return Err(error);
            }
        }
        let directory = open_at(&root, DIRECTORY, libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        secure(&directory, true)?;
        Ok(directory)
    }

    fn name(reference: &str) -> io::Result<CString> {
        let Some(id) = reference.strip_suffix(".json") else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        if !uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(CString::new(reference)?)
    }

    pub(crate) fn write(root: &Path, reference: &str, bytes: &[u8]) -> io::Result<()> {
        let directory = directory(root, true)?;
        let name = name(reference)?;
        let mut file = open_at(
            &directory,
            &name,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o600,
        )?;
        if let Err(error) = file.write_all(bytes) {
            let _ = unlink(&directory, &name);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn read(root: &Path, reference: &str) -> io::Result<Vec<u8>> {
        let dir = directory(root, false)?;
        let mut file = open_at(
            &dir,
            &name(reference)?,
            libc::O_RDONLY | libc::O_NONBLOCK,
            0,
        )?;
        secure(&file, false)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    fn unlink(dir: &File, name: &std::ffi::CStr) -> io::Result<()> {
        if unsafe { libc::unlinkat(dir.as_raw_fd(), name.as_ptr(), 0) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub(crate) fn delete(root: &Path, reference: &str) -> io::Result<()> {
        unlink(&directory(root, false)?, &name(reference)?)
    }
}

#[cfg(not(unix))]
pub(crate) mod checkpoint_credentials {
    use std::io;
    use std::path::Path;

    pub(crate) fn write(_: &Path, _: &str, _: &[u8]) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub(crate) fn read(_: &Path, _: &str) -> io::Result<Vec<u8>> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub(crate) fn delete(_: &Path, _: &str) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn checkpoint_credentials_require_a_private_real_directory() {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let link = root.path().join(".checkpoint-credentials");
        let name = format!("{}.json", Uuid::new_v4());
        std::os::unix::fs::symlink(other.path(), &link).unwrap();
        assert!(checkpoint_credentials::write(root.path(), &name, b"fixture").is_err());
        assert!(checkpoint_credentials::read(root.path(), &name).is_err());
        assert!(checkpoint_credentials::delete(root.path(), &name).is_err());
        assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 0);

        std::fs::remove_file(&link).unwrap();
        checkpoint_credentials::write(root.path(), &name, b"fixture").unwrap();
        assert_eq!(
            checkpoint_credentials::read(root.path(), &name).unwrap(),
            b"fixture"
        );
        checkpoint_credentials::delete(root.path(), &name).unwrap();
    }

    #[tokio::test]
    async fn reopens_current_and_legacy_directories_for_the_same_runtime() {
        let root = tempfile::tempdir().unwrap();
        let id = "A_valid.runtime-42";

        for branch in [false, true] {
            let path = create(root.path(), id, branch).await.unwrap();
            assert_eq!(
                reopen(root.path(), id, &path, Some(id)).await.unwrap(),
                path
            );
        }

        let legacy = root.path().join(id);
        assert_eq!(
            reopen(root.path(), id, &legacy, None).await.unwrap(),
            fs::canonicalize(legacy).await.unwrap()
        );

        let outside = tempfile::tempdir().unwrap();
        let unrelated = outside.path().join(id);
        fs::create_dir(&unrelated).await.unwrap();
        assert!(matches!(
            reopen(root.path(), id, &unrelated, Some(id)).await,
            Err(RuntimeHostError::InvalidRequest { .. })
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejects_symlinked_session_directories_on_create_and_reopen() {
        let root = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let id = "session-1";
        let path = root.path().join(id);
        std::os::unix::fs::symlink(target.path(), &path).unwrap();

        assert!(matches!(
            create(root.path(), id, false).await,
            Err(RuntimeHostError::InvalidRequest { .. })
        ));
        assert!(matches!(
            reopen(root.path(), id, &path, Some(id)).await,
            Err(RuntimeHostError::InvalidRequest { .. })
        ));
    }
}
