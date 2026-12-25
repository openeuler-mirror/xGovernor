use crate::local::backend::{io_error_for_path, system_time_millis, LocalBackendState};
use async_trait::async_trait;
use platform_contracts_operation::{
    capability::{
        filesystem::{
            ReadBytesRequest, TempPathKind, TempPathRequest, WriteBytesOutcome, WriteBytesRequest,
            WriteMode,
        },
        OperationFileSystem,
    },
    BackendPath, OperationError, PathStat,
};
use std::fs::{Metadata, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) struct LocalFileSystem {
    _state: Arc<LocalBackendState>,
}

impl LocalFileSystem {
    pub(crate) fn new(state: Arc<LocalBackendState>) -> Self {
        Self { _state: state }
    }

    // Resolve the final link before choosing the directory for an atomic replacement.
    fn file_target(
        &self,
        mut host: PathBuf,
    ) -> Result<(PathBuf, Option<Metadata>), OperationError> {
        let meta = match host.symlink_metadata() {
            Ok(meta) if meta.is_symlink() => {
                let in_workspace = host.starts_with(&self._state.workspace_root_host);
                host = host
                    .canonicalize()
                    .map_err(|e| io_error_for_path(&host, e))?;
                if in_workspace && !host.starts_with(&self._state.workspace_root_host) {
                    return Err(OperationError::PermissionDenied {
                        path: host.display().to_string(),
                    });
                }
                host.symlink_metadata()
                    .map_err(|e| io_error_for_path(&host, e))?
            }
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((host, None)),
            Err(e) => return Err(io_error_for_path(&host, e)),
        };
        if !meta.is_file() {
            return Err(OperationError::NotFile {
                path: host.display().to_string(),
            });
        }
        Ok((host, Some(meta)))
    }
}

#[async_trait]
impl OperationFileSystem for LocalFileSystem {
    async fn stat(&self, path: &BackendPath) -> Result<PathStat, OperationError> {
        let host_path = self._state.backend_path_to_host(path)?;
        self._state.policy.check_read(host_path.as_path(), "stat")?;
        self._state.stat_for_path(host_path.as_path())
    }

    async fn read_bytes(&self, request: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        let host_path = self._state.backend_path_to_host(&request.path)?;
        self._state
            .policy
            .check_read(host_path.as_path(), "file_read")?;
        let (host_path, _) = self.file_target(host_path)?;
        std::fs::read(host_path.as_path())
            .map_err(|error| io_error_for_path(host_path.as_path(), error))
    }

    async fn write_bytes(
        &self,
        request: WriteBytesRequest,
    ) -> Result<WriteBytesOutcome, OperationError> {
        let host_path = self._state.backend_path_to_host(&request.path)?;
        self._state
            .policy
            .check_write(host_path.as_path(), "file_write")?;
        let (host_path, existing) = self.file_target(host_path)?;
        let parent = host_path
            .parent()
            .ok_or_else(|| OperationError::InvalidPath {
                message: format!(
                    "path does not have a parent directory: {}",
                    host_path.display()
                ),
            })?;
        self._state.policy.check_write(parent, "file_write")?;
        self._state.ensure_directory(parent)?;

        match request.mode {
            WriteMode::Create => {
                let mut file = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(host_path.as_path())
                    .map_err(|error| io_error_for_path(host_path.as_path(), error))?;
                file.write_all(request.content.as_slice())
                    .map_err(|error| OperationError::Transport {
                        message: format!("{}: {error}", host_path.display()),
                    })?;
            }
            WriteMode::Overwrite => {
                let mut file = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(host_path.as_path())
                    .map_err(|error| io_error_for_path(host_path.as_path(), error))?;
                file.write_all(request.content.as_slice())
                    .map_err(|error| OperationError::Transport {
                        message: format!("{}: {error}", host_path.display()),
                    })?;
            }
            WriteMode::AtomicOverwrite => {
                atomic_write(parent, &host_path, existing.as_ref(), &request.content)?;
            }
        }

        Ok(WriteBytesOutcome {
            path: request.path,
            created: existing.is_none(),
        })
    }

    async fn create_dir_all(&self, path: &BackendPath) -> Result<(), OperationError> {
        let host_path = self._state.backend_path_to_host(path)?;
        self._state
            .policy
            .check_write(host_path.as_path(), "create_dir_all")?;
        std::fs::create_dir_all(host_path.as_path())
            .map_err(|error| io_error_for_path(host_path.as_path(), error))
    }

    async fn temp_path(&self, request: TempPathRequest) -> Result<BackendPath, OperationError> {
        let parent = match request.preferred_parent.as_ref() {
            Some(path) => self._state.backend_path_to_host(path)?,
            None => self._state.temp_root_host.clone(),
        };
        self._state
            .policy
            .check_write(parent.as_path(), "temp_path")?;
        self._state.ensure_directory(parent.as_path())?;

        let generated = temp_entry_path(
            parent.as_path(),
            request.prefix.as_deref().unwrap_or("tmp-"),
            request.suffix.as_deref().unwrap_or(""),
        )?;
        self._state
            .policy
            .check_write(generated.as_path(), "temp_path")?;

        match request.kind {
            TempPathKind::File => {
                OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(generated.as_path())
                    .map_err(|error| io_error_for_path(generated.as_path(), error))?;
            }
            TempPathKind::Directory => {
                std::fs::create_dir(generated.as_path())
                    .map_err(|error| io_error_for_path(generated.as_path(), error))?;
            }
        }

        self._state.host_path_to_backend(generated.as_path())
    }
}

fn atomic_write(
    parent: &Path,
    host_path: &Path,
    existing: Option<&Metadata>,
    content: &[u8],
) -> Result<(), OperationError> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(".atomic-");
    #[cfg(unix)]
    if existing.is_none() {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let mut file = builder
        .tempfile_in(parent)
        .map_err(|e| io_error_for_path(parent, e))?;
    file.write_all(content)
        .map_err(|e| io_error_for_path(file.path(), e))?;
    if let Some(meta) = existing {
        file.as_file()
            .set_permissions(meta.permissions())
            .map_err(|e| io_error_for_path(file.path(), e))?;
    }
    file.persist(host_path)
        .map_err(|e| io_error_for_path(host_path, e.error))?;
    Ok(())
}

fn temp_entry_path(parent: &Path, prefix: &str, suffix: &str) -> Result<PathBuf, OperationError> {
    let timestamp = system_time_millis(std::time::SystemTime::now());
    let candidate = parent.join(format!(
        "{prefix}{}-{timestamp}{suffix}",
        std::process::id()
    ));
    Ok(candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local::backend::LocalBackendState;
    use crate::local::policy::LocalBackendPolicy;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEST_ROOT: AtomicU64 = AtomicU64::new(0);

    fn test_root() -> PathBuf {
        let sequence = NEXT_TEST_ROOT.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "xgovernor-local-fs-policy-{}-{sequence}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(root.as_path());
        std::fs::create_dir_all(root.join("workspace")).unwrap();
        std::fs::create_dir_all(root.join("outside")).unwrap();
        root
    }

    fn filesystem(root: &Path) -> LocalFileSystem {
        let workspace = root.join("workspace");
        let temp = workspace.join("tmp");
        std::fs::create_dir_all(temp.as_path()).unwrap();
        LocalFileSystem::new(Arc::new(LocalBackendState {
            backend_id: "local-test".to_string(),
            workspace_root: BackendPath(workspace.display().to_string()),
            workspace_root_host: workspace.clone(),
            home_dir: None,
            home_dir_host: None,
            temp_root_host: temp.clone(),
            default_shell: None,
            policy: LocalBackendPolicy::test_macos_seatbelt(
                vec![workspace.clone(), temp.clone()],
                vec![temp],
                false,
            ),
        }))
    }

    #[test]
    fn failed_replacement_leaves_no_temporary_file() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("destination");
        std::fs::create_dir(&path).unwrap();
        assert!(atomic_write(root.path(), &path, None, b"data").is_err());
        assert!(path.is_dir());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn atomic_write_follows_an_outside_link_after_a_policy_grant() {
        use platform_contracts_operation::{SandboxPermissionGrantRequest, SandboxPermissionScope};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let fs = filesystem(&root);
        let target = root.join("target");
        let link = root.join("link");
        std::fs::write(&target, b"old").unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let request = WriteBytesRequest {
            path: BackendPath(link.display().to_string()),
            content: b"new".to_vec(),
            mode: WriteMode::AtomicOverwrite,
        };
        let Err(OperationError::SandboxPolicyDenied { denial }) =
            fs.write_bytes(request.clone()).await
        else {
            panic!("expected a policy denial before the grant");
        };
        fs._state
            .policy
            .grant(SandboxPermissionGrantRequest {
                denial,
                scope: SandboxPermissionScope::Once,
            })
            .unwrap();
        fs.write_bytes(request).await.unwrap();
        assert!(link.is_symlink());
        assert_eq!(std::fs::read(target).unwrap(), b"new");
    }

    #[test]
    fn write_outside_writable_root_is_denied() {
        let root = test_root();
        let file = root.join("workspace").join("src.txt");
        std::fs::write(&file, b"user data").unwrap();
        let fs = filesystem(root.as_path());

        let result = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(fs.write_bytes(WriteBytesRequest {
                path: BackendPath(file.display().to_string()),
                content: b"change".to_vec(),
                mode: WriteMode::Overwrite,
            }));

        assert!(matches!(
            result,
            Err(OperationError::SandboxPolicyDenied { .. })
        ));
        assert_eq!(std::fs::read(&file).unwrap(), b"user data");
        let _ = std::fs::remove_dir_all(root.as_path());
    }
}
