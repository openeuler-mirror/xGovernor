use super::{args, invalid, transport};
use platform_contracts_sandbox::ProviderControlError;
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
};

pub use platform_deployment::limits::DockerLimits;

#[derive(Clone, Debug)]
pub struct DockerConfig {
    pub executable: String,
    pub socket: String,
    pub image: String,
    pub deployment: String,
    pub limits: DockerLimits,
    pub state_dir: PathBuf,
}
fn env(name: &str, default: &str) -> String {
    std::env::var(format!("XGOVERNOR_DOCKER_{name}")).unwrap_or_else(|_| default.into())
}
fn is_provider_setting(name: &std::ffi::OsStr) -> bool {
    let Some(suffix) = name
        .to_str()
        .and_then(|name| name.strip_prefix("XGOVERNOR_DOCKER_"))
    else {
        return false;
    };
    matches!(
        suffix,
        "CLI"
            | "SOCKET"
            | "IMAGE"
            | "DEPLOYMENT"
            | "STATE_DIR"
            | "BOOTSTRAP_DIR"
            | "CPUS"
            | "MEMORY_MB"
            | "PIDS"
            | "MAX_CONTAINERS"
            | "TIMEOUT_MS"
            | "MAX_TIMEOUT_MS"
            | "TOOL_FILE_BYTES"
            | "OUTPUT_BYTES"
            | "SEARCH_ENTRIES"
            | "DISK_BYTES"
            | "RESERVE_BYTES"
            | "MONITOR_MS"
            | "RESOURCE_TTL_SECS"
            | "SNAPSHOT_TTL_SECS"
            | "CGROUP_PARENT"
            | "SNAPSHOT_ENABLED"
            | "SNAPSHOT_MAX_COUNT"
            | "SNAPSHOT_MAX_BYTES"
            | "SNAPSHOT_TIMEOUT_MS"
    )
}

impl DockerConfig {
    /// Whether the host has supplied any Docker provider setting.
    pub fn is_configured() -> bool {
        std::env::vars_os().any(|(name, _)| is_provider_setting(&name))
    }

    pub fn from_env() -> Result<Self, ProviderControlError> {
        let limits = DockerLimits::from_env().map_err(invalid)?;
        let fallback = std::env::var("XGOVERNOR_DB_PATH")
            .ok()
            .map(PathBuf::from)
            .and_then(|p| p.parent().map(|p| p.join("docker-state")))
            .unwrap_or_else(|| PathBuf::from(".xgovernor/docker-state"));
        let config = Self {
            executable: env("CLI", "docker"),
            socket: env("SOCKET", "/var/run/docker.sock"),
            image: env("IMAGE", "xgovernor-tool-prototype:v2"),
            deployment: env("DEPLOYMENT", "docker-prototype"),
            limits,
            state_dir: std::env::var_os("XGOVERNOR_DOCKER_STATE_DIR")
                .map(PathBuf::from)
                .unwrap_or(fallback),
        };
        config.validate()?;
        Ok(config)
    }
    pub(super) fn validate(&self) -> Result<(), ProviderControlError> {
        let l = &self.limits;
        if !self.socket.starts_with('/')
            || self.executable.is_empty()
            || self.image.is_empty()
            || self.image.starts_with('-')
            || self.deployment.is_empty()
            || self.deployment.len() > 64
            || !self
                .deployment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(invalid(
                "Docker requires a local socket, executable, image and safe deployment identifier",
            ));
        }
        l.validate().map_err(invalid)?;
        Ok(())
    }
    pub(super) fn file_limit(&self) -> Option<usize> {
        self.limits.file_bytes
    }

    pub(super) fn output_limit(&self) -> Option<usize> {
        self.limits.output_bytes
    }

    pub(super) fn command(&self, args: &[String]) -> Command {
        let mut command = Command::new(&self.executable);
        command
            .arg("--host")
            .arg(format!("unix://{}", self.socket))
            .args(args)
            .env_clear()
            .env(
                "PATH",
                std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
            )
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        command
    }

    pub(crate) async fn run(
        &self,
        args: &[String],
        input: Option<Vec<u8>>,
        timeout_ms: impl Into<Option<u64>>,
    ) -> Result<std::process::Output, ProviderControlError> {
        self.run_with_stop(
            args,
            input,
            timeout_ms.into(),
            false,
            std::future::pending(),
        )
        .await
    }

    pub(super) async fn run_with_stop(
        &self,
        args: &[String],
        input: Option<Vec<u8>>,
        timeout_ms: Option<u64>,
        framed: bool,
        stopped: impl std::future::Future<Output = ()> + Send,
    ) -> Result<std::process::Output, ProviderControlError> {
        let tool = args
            .last()
            .is_some_and(|arg| arg == "/usr/local/lib/xgovernor/helper.py");
        let mut command = self.command(args);
        let mut child = command.spawn().map_err(transport)?;
        let mut stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let run = async {
            let stop_input = async move {
                let write = async move {
                    if let Some(input) = input {
                        stdin.write_all(&input).await.map_err(transport)?;
                        if framed {
                            stdin.write_all(b"\n").await.map_err(transport)?;
                            // EOF tells the helper to stop its command.
                            std::future::pending::<()>().await;
                        }
                    }
                    Ok::<(), ProviderControlError>(())
                };
                tokio::pin!(stopped);
                tokio::select! {
                    result = write => { result?; stopped.await; }
                    _ = &mut stopped => {}
                }
                Ok::<(), ProviderControlError>(())
            };
            let collect = async {
                let stdout = async {
                    if tool {
                        let mut stdout = stdout;
                        let mut bytes = Vec::new();
                        stdout.read_to_end(&mut bytes).await.map_err(transport)?;
                        Ok(bytes)
                    } else {
                        bounded(stdout, 1024 * 1024).await
                    }
                };
                tokio::try_join!(stdout, bounded(stderr, 1024 * 1024), async {
                    child.wait().await.map_err(transport)
                })
            };
            tokio::pin!(collect);
            let (stdout, stderr, status) = tokio::select! {
                result = &mut collect => result?,
                result = stop_input => {
                    result?;
                    tokio::time::timeout(crate::exec_control::CLEANUP_WAIT, collect).await
                        .map_err(|_| transport("Docker helper cleanup unconfirmed"))??
                }
            };
            Ok(std::process::Output {
                status,
                stdout,
                stderr,
            })
        };
        let result = match timeout_ms {
            Some(timeout_ms) => tokio::time::timeout(Duration::from_millis(timeout_ms), run)
                .await
                .unwrap_or_else(|_| {
                    Err(ProviderControlError::Timeout {
                        operation: "docker CLI".into(),
                        timeout_ms,
                    })
                }),
            None => run.await,
        };
        if result.is_err() {
            let _ = child.kill().await;
        }
        result
    }
    pub(super) async fn checked(
        &self,
        args: Vec<String>,
    ) -> Result<std::process::Output, ProviderControlError> {
        let output = self.run(&args, None, 30_000).await?;
        if !output.status.success() {
            return Err(transport(String::from_utf8_lossy(&output.stderr)));
        }
        Ok(output)
    }
    pub(super) async fn free_bytes(&self) -> Result<u64, ProviderControlError> {
        let out = self
            .checked(args(&["info", "--format", "{{.DockerRootDir}}"]))
            .await?;
        let path = String::from_utf8(out.stdout).map_err(transport)?;
        #[cfg(unix)]
        {
            let path = std::ffi::CString::new(path.trim()).map_err(transport)?;
            let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
            if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
                return Err(transport(std::io::Error::last_os_error()));
            }
            let stat = unsafe { stat.assume_init() };
            Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Err(invalid("Docker backend requires a local Unix host"))
        }
    }
}
// The previous deployment settings stored a concrete value even when unset.
async fn bounded(
    reader: impl AsyncRead + Unpin,
    limit: usize,
) -> Result<Vec<u8>, ProviderControlError> {
    let mut bytes = Vec::new();
    reader
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(transport)?;
    if bytes.len() > limit {
        return Err(transport("Docker response exceeds configured buffer limit"));
    }
    Ok(bytes)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn bounds_transport_output() {
        assert!(bounded(&b"12345"[..], 4).await.is_err());
        assert_eq!(bounded(&b"1234"[..], 4).await.unwrap(), b"1234");
    }
    #[test]
    fn only_provider_settings_enable_docker() {
        let enables = |name: &str| is_provider_setting(std::ffi::OsStr::new(name));
        assert!(!enables("XGOVERNOR_DOCKER_FILE_BYTES"));
        assert!(!enables("XGOVERNOR_DOCKER_UNKNOWN"));
        assert!(enables("XGOVERNOR_DOCKER_IMAGE"));
        assert!(enables("XGOVERNOR_DOCKER_TOOL_FILE_BYTES"));
    }

    #[test]
    fn validates_limits() {
        let mut c = DockerConfig {
            executable: "docker".into(),
            socket: "/run/docker.sock".into(),
            image: "test".into(),
            deployment: "test".into(),
            limits: Default::default(),
            state_dir: "/tmp/test".into(),
        };
        assert!(c.validate().is_ok());
        c.limits.max_timeout_ms = Some(10_000);
        c.limits.timeout_ms = Some(10_001);
        assert!(c.validate().is_err());
        c.limits = Default::default();
        c.limits.max_containers = 0;
        assert!(c.validate().is_err());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn helper_cleans_the_command_group_when_its_input_closes() {
        use std::{process::Stdio, time::Duration};
        use tokio::io::AsyncWriteExt;
        let dir = tempfile::tempdir().unwrap();
        let mut helper = tokio::process::Command::new("python3")
            .args([
                "-I",
                concat!(env!("CARGO_MANIFEST_DIR"), "/src/docker/image/helper.py"),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let script = r#"import os, signal, sys
from pathlib import Path
def finish(*_):
    Path('ended').touch()
    sys.exit(0)
signal.signal(signal.SIGTERM, finish)
Path('leader').write_text(str(os.getpid()))
signal.pause()"#;
        let request = serde_json::json!({"op":"exec", "command":"python3","args":["-c",script],
            "cwd":dir.path(), "termination_grace_ms":crate::process_group::TERMINATION_GRACE.as_millis() as u64});
        let mut input = helper.stdin.take().unwrap();
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let leader = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(pid) = std::fs::read_to_string(dir.path().join("leader"))
                    .ok()
                    .and_then(|s| s.trim().parse::<i32>().ok())
                {
                    break pid;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(input);
        let output = tokio::time::timeout(Duration::from_secs(5), helper.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        assert!(dir.path().join("ended").exists());
        assert_eq!(unsafe { libc::kill(-leader, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}
