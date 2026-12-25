use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use platform_contracts_operation::{
    capability::{
        export::ExportFileRequest,
        filesystem::{
            ReadBytesRequest, TempPathKind, TempPathRequest, WriteBytesOutcome, WriteBytesRequest,
            WriteMode,
        },
        OperationExport, OperationFileSystem,
    },
    BackendPath, ExportedFileHandle, ExportedFileMeta, ExportedFileReader, OperationError,
    PathKind, PathStat, SharedExportedFileHandle,
};
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::json;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, ReadBuf};

use super::backend::{connect_json, http_error, shell_quote, E2bBackendState};
use super::error::E2bFailure;
use super::exec::E2bExec;
use super::http::send_replayable;

pub(crate) struct E2bFileSystem {
    state: Arc<E2bBackendState>,
    exec: E2bExec,
}

impl E2bFileSystem {
    pub(crate) fn new(state: Arc<E2bBackendState>) -> Self {
        Self {
            exec: E2bExec::new(Arc::clone(&state)),
            state,
        }
    }

    async fn file_target(
        &self,
        path: &BackendPath,
        atomic: bool,
    ) -> Result<FileTarget, OperationError> {
        let script = prepare_file(&self.state.workspace_root.0, &path.0, atomic);
        let output = self.exec.run_shell_script(&script, None).await?;
        match output.exit_code {
            Some(0) => {
                serde_json::from_slice(&output.stdout).map_err(|e| OperationError::Transport {
                    message: format!("invalid E2B file target: {e}"),
                })
            }
            Some(2) => Err(OperationError::NotFile {
                path: path.0.clone(),
            }),
            Some(3) => Err(OperationError::PermissionDenied {
                path: path.0.clone(),
            }),
            _ => Err(OperationError::ExecutionFailed {
                message: String::from_utf8_lossy(&output.stderr).into_owned(),
            }),
        }
    }

    async fn replace_file(
        &self,
        temp: &BackendPath,
        path: &BackendPath,
        content: Vec<u8>,
    ) -> Result<(), OperationError> {
        let result = async {
            self.upload_raw(temp, content).await?;
            let script = commit_file(&temp.0, &path.0);
            let output = self.exec.run_shell_script(&script, None).await?;
            match output.exit_code {
                Some(0) => Ok(()),
                Some(2) => Err(OperationError::NotFile {
                    path: path.0.clone(),
                }),
                _ => Err(OperationError::ExecutionFailed {
                    message: String::from_utf8_lossy(&output.stderr).into_owned(),
                }),
            }
        }
        .await;
        if let Err(error) = result {
            // Upload or dispatch can fail before the remote cleanup handler runs.
            let cleanup = format!("rm -f -- {}", shell_quote(&temp.0));
            let cleanup = self.exec.run_shell_script(&cleanup, None).await;
            if !matches!(cleanup, Ok(output) if output.exit_code == Some(0)) {
                return Err(OperationError::ExecutionFailed {
                    message: format!("{error}; failed to remove {}", temp.0),
                });
            }
            return Err(error);
        }
        Ok(())
    }

    async fn upload_raw(&self, path: &BackendPath, content: Vec<u8>) -> Result<(), OperationError> {
        let _lease = self.state.lease_use();
        let request = self
            .state
            .envd_request(Method::POST, "/files")
            .query(&[("path", path.0.as_str())])
            .header(ACCEPT, "application/json");
        let response = if self.state.envd_file_upload_multipart {
            use reqwest::multipart::{Form, Part};
            let name = path.0.rsplit('/').next().unwrap_or("file").to_string();
            request
                .multipart(Form::new().part("file", Part::bytes(content).file_name(name)))
                .send()
        } else {
            request
                .header(CONTENT_TYPE, "application/octet-stream")
                .body(content)
                .send()
        }
        .await
        .map_err(|error| OperationError::Transport {
            message: E2bFailure::from_reqwest("failed to upload e2b file", error).message,
        })?;

        if response.status().is_success() {
            return Ok(());
        }
        Err(http_error("upload e2b file", response).await)
    }
}

#[derive(Deserialize)]
struct FileTarget {
    path: BackendPath,
    exists: bool,
    temp: Option<BackendPath>,
}

// Check the link itself even when envd reports the type of its referent.
fn prepare_file(root: &str, path: &str, atomic: bool) -> String {
    let script = r#"
import json, os, stat, sys, tempfile
from pathlib import Path
root = Path(sys.argv[1])
resolved_root = root.resolve()
path = root / sys.argv[2]
try:
    entry = path.lstat()
except FileNotFoundError:
    entry = None
link = entry is not None and stat.S_ISLNK(entry.st_mode)
target = path.resolve(strict=entry is not None)
if entry is not None and not stat.S_ISREG(target.lstat().st_mode):
    sys.exit(2)
if (link or root in path.parents or resolved_root in path.parents) and resolved_root not in target.parents:
    sys.exit(3)
str(target).encode('utf-8')
temp = None
try:
    if sys.argv[3] == 'replace':
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, temp = tempfile.mkstemp(dir=target.parent, prefix='.atomic-')
        os.close(fd)
    print(json.dumps(dict(path=str(target), exists=entry is not None, temp=temp)), flush=True)
except BaseException:
    if temp is not None:
        os.unlink(temp)
    raise
"#;
    format!(
        "python3 -I -c {} {} {} {}",
        shell_quote(script),
        shell_quote(root),
        shell_quote(path),
        if atomic { "replace" } else { "resolve" }
    )
}

fn commit_file(temp: &str, path: &str) -> String {
    let script = r#"
import os, stat, sys
temp, path = sys.argv[1:]
try:
    try:
        mode = os.lstat(path).st_mode
    except FileNotFoundError:
        mode = 0o666 & ~os.umask(0)
    else:
        if not stat.S_ISREG(mode):
            sys.exit(2)
    fd = os.open(temp, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(f'not a regular file: {temp}')
        os.fchmod(fd, stat.S_IMODE(mode))
    finally:
        os.close(fd)
    os.replace(temp, path)
except BaseException:
    try:
        os.unlink(temp)
    except FileNotFoundError:
        pass
    raise
"#;
    format!(
        "python3 -I -c {} {} {}",
        shell_quote(script),
        shell_quote(temp),
        shell_quote(path)
    )
}

struct E2bExportedFileHandle {
    state: Arc<E2bBackendState>,
    path: BackendPath,
    metadata: ExportedFileMeta,
}

#[async_trait]
impl ExportedFileHandle for E2bExportedFileHandle {
    fn metadata(&self) -> &ExportedFileMeta {
        &self.metadata
    }

    async fn open_read(&self) -> Result<ExportedFileReader, OperationError> {
        let state = self.state.clone();
        state.ensure_active()?;
        let lease = state.lease_use();
        let response = open_download(&state, &self.path).await?;
        let chunks = futures::stream::try_unfold(
            (response, state, lease),
            |(mut response, state, lease)| async move {
                let chunk = tokio::select! {
                    biased;
                    reason = state.lease_failed() => return Err(io::Error::other(reason)),
                    chunk = response.chunk() => chunk.map_err(|error| io::Error::other(
                        E2bFailure::from_reqwest("failed to read e2b file response", error).message
                    ))?,
                };
                Ok(chunk.map(|chunk| (chunk, (response, state, lease))))
            },
        );
        Ok(Box::new(ExportReader(chunks.boxed().into_async_read())))
    }
}

struct ExportReader<R>(R);

impl<R: futures::io::AsyncRead + Unpin> AsyncRead for ExportReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let count =
            std::task::ready!(Pin::new(&mut self.0).poll_read(cx, buffer.initialize_unfilled()))?;
        buffer.advance(count);
        Poll::Ready(Ok(()))
    }
}

async fn open_download(
    state: &E2bBackendState,
    path: &BackendPath,
) -> Result<reqwest::Response, OperationError> {
    let download = state
        .envd_request(Method::GET, "/files")
        .query(&[("path", path.0.as_str())])
        .header(ACCEPT, "application/octet-stream");
    let response = tokio::select! {
        reason = state.lease_failed() => return Err(OperationError::Transport { message: reason }),
        response = send_replayable(download, "envd_read_file", "failed to download e2b file") => response,
    }.map_err(|error| OperationError::Transport { message: error.message })?;
    if response.status() == StatusCode::NOT_FOUND {
        return Err(OperationError::NotFound {
            path: path.0.clone(),
        });
    }
    if !response.status().is_success() {
        return Err(http_error("download e2b file", response).await);
    }
    Ok(response)
}

#[async_trait]
impl OperationFileSystem for E2bFileSystem {
    async fn stat(&self, path: &BackendPath) -> Result<PathStat, OperationError> {
        self.state.ensure_active()?;
        let response: Result<StatResponse, OperationError> = connect_json(
            &self.state,
            "/filesystem.Filesystem/Stat",
            json!({ "path": path.0 }),
        )
        .await;

        match response {
            Ok(response) => Ok(path_stat_from_entry(response.entry)),
            Err(OperationError::NotFound { .. }) => Ok(PathStat {
                exists: false,
                kind: None,
                size_bytes: None,
                modified_at: None,
            }),
            Err(error) => Err(error),
        }
    }

    async fn read_bytes(&self, request: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        self.state.ensure_active()?;
        let _lease = self.state.lease_use();
        let target = self.file_target(&request.path, false).await?;
        let response = open_download(&self.state, &target.path).await?;

        tokio::select! {
            reason = self.state.lease_failed() => Err(OperationError::Transport { message: reason }),
            bytes = response.bytes() => bytes.map(|bytes| bytes.to_vec()).map_err(|error| OperationError::Transport {
                message: E2bFailure::from_reqwest("failed to read e2b file response", error).message,
            }),
        }
    }

    async fn write_bytes(
        &self,
        request: WriteBytesRequest,
    ) -> Result<WriteBytesOutcome, OperationError> {
        self.state.ensure_active()?;
        let target = self
            .file_target(&request.path, request.mode == WriteMode::AtomicOverwrite)
            .await?;
        if request.mode == WriteMode::Create && target.exists {
            return Err(OperationError::AlreadyExists {
                path: request.path.0,
            });
        }
        match request.mode {
            WriteMode::AtomicOverwrite => {
                let temp = target.temp.ok_or_else(|| OperationError::Transport {
                    message: "missing E2B temporary file".into(),
                })?;
                self.replace_file(&temp, &target.path, request.content)
                    .await?;
            }
            WriteMode::Create | WriteMode::Overwrite => {
                self.upload_raw(&target.path, request.content).await?;
            }
        }

        Ok(WriteBytesOutcome {
            path: request.path,
            created: !target.exists,
        })
    }

    async fn create_dir_all(&self, path: &BackendPath) -> Result<(), OperationError> {
        let script = format!("mkdir -p {}", shell_quote(path.0.as_str()));
        let output = self.exec.run_shell_script(script.as_str(), None).await?;
        if output.exit_code == Some(0) {
            return Ok(());
        }
        Err(OperationError::ExecutionFailed {
            message: String::from_utf8_lossy(output.stderr.as_slice()).to_string(),
        })
    }

    async fn temp_path(&self, request: TempPathRequest) -> Result<BackendPath, OperationError> {
        let parent = request
            .preferred_parent
            .unwrap_or_else(|| self.state.temp_root.clone());
        let quoted_parent = shell_quote(parent.0.as_str());
        let prefix = shell_quote(request.prefix.as_deref().unwrap_or("tmp-"));
        let suffix = shell_quote(request.suffix.as_deref().unwrap_or(""));
        let creation = match request.kind {
            TempPathKind::File => ": > \"$path\"",
            TempPathKind::Directory => "mkdir \"$path\"",
        };
        let script = format!(
            "mkdir -p {quoted_parent}\nprefix={prefix}\nsuffix={suffix}\nwhile true; do\n  path=\"{parent}/$prefix$(date +%s%N)-$RANDOM$suffix\"\n  if [ ! -e \"$path\" ]; then\n    {creation}\n    printf '%s' \"$path\"\n    exit 0\n  fi\ndone",
            parent = parent.0,
        );
        let output = self.exec.run_shell_script(script.as_str(), None).await?;
        if output.exit_code != Some(0) {
            return Err(OperationError::ExecutionFailed {
                message: String::from_utf8_lossy(output.stderr.as_slice()).to_string(),
            });
        }
        let text = String::from_utf8_lossy(output.stdout.as_slice())
            .trim()
            .to_string();
        Ok(BackendPath(text))
    }
}

#[async_trait]
impl OperationExport for E2bFileSystem {
    async fn export_file(
        &self,
        request: ExportFileRequest,
    ) -> Result<SharedExportedFileHandle, OperationError> {
        let stat = self.stat(&request.path).await?;
        if !stat.exists {
            return Err(OperationError::NotFound {
                path: request.path.0.clone(),
            });
        }
        if stat.kind != Some(PathKind::File) {
            return Err(OperationError::NotFile {
                path: request.path.0.clone(),
            });
        }
        let file_name = request.preferred_name.unwrap_or_else(|| {
            request
                .path
                .0
                .rsplit('/')
                .next()
                .unwrap_or("exported-file")
                .to_string()
        });
        Ok(Arc::new(E2bExportedFileHandle {
            state: Arc::clone(&self.state),
            path: request.path,
            metadata: ExportedFileMeta {
                file_name,
                size_bytes: stat.size_bytes,
                media_type: None,
            },
        }))
    }
}

fn path_stat_from_entry(entry: Option<EntryInfo>) -> PathStat {
    let Some(entry) = entry else {
        return PathStat {
            exists: false,
            kind: None,
            size_bytes: None,
            modified_at: None,
        };
    };
    PathStat {
        exists: true,
        kind: file_type_to_kind(entry.file_type.as_deref()),
        size_bytes: entry.size.and_then(|size| size.as_u64()),
        modified_at: None,
    }
}

fn file_type_to_kind(value: Option<&str>) -> Option<PathKind> {
    match value {
        Some("FILE_TYPE_FILE") => Some(PathKind::File),
        Some("FILE_TYPE_DIRECTORY") => Some(PathKind::Directory),
        Some("FILE_TYPE_SYMLINK") => Some(PathKind::Symlink),
        Some("FILE_TYPE_UNSPECIFIED") | None => None,
        Some(_) => Some(PathKind::Other),
    }
}

#[derive(Debug, Deserialize)]
struct StatResponse {
    entry: Option<EntryInfo>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EntryInfo {
    #[serde(rename = "type")]
    file_type: Option<String>,
    size: Option<SizeValue>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SizeValue {
    Number(u64),
    String(String),
}

impl SizeValue {
    fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::String(value) => value.parse().ok(),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::path::Path;
    use std::process::{Command, Output};

    fn run(script: String) -> Output {
        Command::new("sh").args(["-c", &script]).output().unwrap()
    }

    fn prepare(root: &Path, name: &str) -> FileTarget {
        let result = run(prepare_file(root.to_str().unwrap(), name, true));
        assert!(result.status.success(), "{:?}", result.stderr);
        serde_json::from_slice(&result.stdout).unwrap()
    }

    #[test]
    fn atomic_upload_replaces_the_link_target_in_its_own_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let bin = root.join("user's bin");
        fs::create_dir(&bin).unwrap();
        let script = bin.join("run");
        fs::write(&script, b"old").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o750)).unwrap();
        symlink("user's bin/run", root.join("link")).unwrap();

        let target = prepare(&root, "link");
        let temp = target.temp.unwrap().0;
        assert_eq!(Path::new(&temp).parent(), Some(bin.as_path()));
        fs::write(&temp, b"new").unwrap();
        assert!(run(commit_file(&temp, &target.path.0)).status.success());
        assert!(root.join("link").is_symlink());
        assert_eq!(fs::read(&script).unwrap(), b"new");
        assert_eq!(
            script.metadata().unwrap().permissions().mode() & 0o777,
            0o750
        );
        assert!(!Path::new(&temp).exists());
    }

    #[test]
    fn outside_and_dangling_links_are_rejected_before_transfer() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("workspace");
        fs::create_dir(&root).unwrap();
        fs::write(dir.path().join("outside"), b"original").unwrap();
        symlink("../outside", root.join("outside")).unwrap();
        symlink("missing", root.join("dangling")).unwrap();
        for name in ["outside", "dangling"] {
            for atomic in [false, true] {
                let output = run(prepare_file(root.to_str().unwrap(), name, atomic));
                assert!(!output.status.success());
            }
        }
        assert_eq!(fs::read_dir(root).unwrap().count(), 2);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn resolved_workspace_path_cannot_escape_through_a_parent_link() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let workspace = root.join("workspace");
        let alias = root.join("alias");
        fs::create_dir(&workspace).unwrap();
        symlink(&workspace, &alias).unwrap();
        symlink("..", workspace.join("parent")).unwrap();
        let path = workspace.join("parent/file");
        for atomic in [false, true] {
            let output = run(prepare_file(
                alias.to_str().unwrap(),
                path.to_str().unwrap(),
                atomic,
            ));
            assert_eq!(output.status.code(), Some(3));
        }
    }

    #[test]
    fn directory_is_rejected_before_upload_and_if_created_during_upload() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let target = prepare(root, "destination");
        let temp = target.temp.unwrap().0;
        fs::write(&temp, b"content").unwrap();
        let destination = root.join("destination");
        fs::create_dir(&destination).unwrap();

        let commit = commit_file(&temp, &target.path.0);
        assert_eq!(run(commit.clone()).status.code(), Some(2));
        assert!(!Path::new(&temp).exists());
        assert_eq!(run(commit).status.code(), Some(2));
        let output = run(prepare_file(root.to_str().unwrap(), "destination", true));
        assert_eq!(output.status.code(), Some(2));
        assert_eq!(fs::read_dir(root).unwrap().count(), 1);
        assert_eq!(fs::read_dir(destination).unwrap().count(), 0);
    }
}
