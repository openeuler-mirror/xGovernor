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
    match fs::create_dir(&path).await {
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

#[cfg(test)]
mod tests {
    use super::*;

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
