#[cfg(unix)]
#[allow(unused_imports)]
use std::os::unix::process::CommandExt;

use crate::local::backend::LocalBackendState;
use async_trait::async_trait;
use platform_contracts_operation::{
    capability::{exec::ExecRequest, exec::ExecResult, OperationExec},
    OperationError,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

pub(crate) struct LocalExec {
    _state: Arc<LocalBackendState>,
    pub(super) control: Arc<crate::exec_control::CommandControl>,
}

impl LocalExec {
    pub(super) fn prepare(&self, request: &ExecRequest) -> Result<Command, OperationError> {
        let command_spec = build_command_spec(request)?;
        let command_cwd = if let Some(cwd) = request.cwd.as_ref() {
            let cwd = self._state.backend_path_to_host(cwd)?;
            self._state.policy.check_exec_cwd(cwd.as_path())?;
            self._state.ensure_directory(cwd.as_path())?;
            Some(cwd)
        } else if self._state.policy.requires_exec_cwd() {
            let cwd = self._state.workspace_root_host.clone();
            self._state.policy.check_exec_cwd(cwd.as_path())?;
            self._state.ensure_directory(cwd.as_path())?;
            Some(cwd)
        } else {
            None
        };

        let mut command =
            command_from_spec(command_spec, &self._state.policy, command_cwd.as_deref());

        if self._state.policy.is_workspace_scoped() {
            // The strict workspace mode keeps scratch state inside the
            // workspace; do this before applying caller-supplied env so an
            // explicit TMPDIR still wins.
            command.env("TMPDIR", &self._state.temp_root_host);
            command.env("TMP", &self._state.temp_root_host);
            command.env("TEMP", &self._state.temp_root_host);
        }

        if let Some(env_vars) = &request.env {
            for (k, v) in env_vars {
                command.env(k, v);
            }
        }

        if let Some(cwd) = command_cwd {
            command.current_dir(cwd);
        }

        command.kill_on_drop(true);
        command.stdin(std::process::Stdio::null());
        command.stdout(std::process::Stdio::piped());
        command.stderr(std::process::Stdio::piped());

        #[cfg(unix)]
        {
            command.process_group(0);
        }

        Ok(command)
    }

    pub(crate) fn new(state: Arc<LocalBackendState>) -> Self {
        Self {
            _state: state,
            control: Default::default(),
        }
    }
}

#[async_trait]
impl OperationExec for LocalExec {
    fn default_shell(&self) -> Option<&str> {
        self._state.default_shell.as_deref()
    }

    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        let mut command = self.prepare(&request)?;
        let control = self.control.clone();
        let flight = control.register_operation(
            crate::execution::OPERATION_CONTEXT
                .try_with(Clone::clone)
                .ok(),
        )?;
        crate::execution::supervise(move |mut stopped| async move {
            let cancel = async {
                tokio::select! { _ = &mut stopped => flight.request_stop(), _ = flight.stopped() => {} }
            };
            let result = match command.spawn() {
                Ok(child) => run_command(child, request.timeout_ms, cancel).await,
                Err(error) => {
                    control.complete(&flight, true);
                    return Err(execution_failed(error));
                }
            };
            control.complete(&flight, result.is_ok());
            result
        })
        .await
        .map_err(execution_failed)?
    }
}

fn execution_failed(error: impl std::fmt::Display) -> OperationError {
    OperationError::ExecutionFailed {
        message: error.to_string(),
    }
}

async fn run_command(
    mut child: tokio::process::Child,
    timeout_ms: Option<u64>,
    cancel: impl std::future::Future<Output = ()>,
) -> Result<ExecResult, OperationError> {
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let mut output = ExecResult {
        stdout: vec![],
        stderr: vec![],
        exit_code: None,
        timed_out: false,
    };
    let stop = async {
        let deadline = async {
            match timeout_ms.filter(|ms| *ms > 0) {
                Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! { _ = cancel => false, _ = deadline => true }
    };
    let result = async {
        output.timed_out = {
            let lifecycle = async {
                #[cfg(unix)]
                {
                    let pid = child.id().expect("spawned command") as libc::pid_t;
                    let mut observed = tokio::task::spawn_blocking(move || observe_exit(pid));
                    let timed_out = tokio::select! {
                        biased;
                        value = &mut observed => { value??; return Ok(false); },
                        timed_out = stop => timed_out,
                    };
                    crate::process_group::signal_owned_group(pid, libc::SIGTERM)?;
                    match tokio::time::timeout(
                        crate::process_group::TERMINATION_GRACE,
                        &mut observed,
                    )
                    .await
                    {
                        Ok(exited) => exited??,
                        Err(_) => {
                            crate::process_group::signal_owned_group(pid, libc::SIGKILL)?;
                            tokio::time::timeout(crate::exec_control::CLEANUP_WAIT, observed)
                                .await???;
                        }
                    }
                    Ok::<_, std::io::Error>(timed_out)
                }
                #[cfg(not(unix))]
                {
                    tokio::select! {
                        biased;
                        value = child.wait() => { value?; Ok(false) }
                        timed_out = stop => { child.kill().await?; Ok(timed_out) }
                    }
                }
            };
            tokio::pin!(lifecycle);
            tokio::select! {
                biased;
                result = &mut lifecycle => result?,
                drained = drain_pipes(&mut stdout, &mut stderr, &mut output) => {
                    drained?;
                    lifecycle.await?
                }
            }
        };
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let (out, err) = (
                pipe_pending(stdout.as_raw_fd())?,
                pipe_pending(stderr.as_raw_fd())?,
            );
            let mut stdout = (&mut stdout).take(out);
            let mut stderr = (&mut stderr).take(err);
            tokio::try_join!(
                stdout.read_to_end(&mut output.stdout),
                stderr.read_to_end(&mut output.stderr)
            )?;
        }
        let status = child.wait().await?;
        output.exit_code = status.code();
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            output.exit_code = output.exit_code.or_else(|| {
                status
                    .signal()
                    .map(|signal| crate::process_group::shell_exit_code(-signal))
            });
        }
        Ok::<_, std::io::Error>(())
    }
    .await;
    result.map_err(|error| OperationError::ExecutionInterrupted {
        message: format!("local command cleanup unconfirmed: {error}"),
        stdout: std::mem::take(&mut output.stdout),
        stderr: std::mem::take(&mut output.stderr),
        state: platform_contracts_operation::ExecutionState::RunningOrCompleted,
        exit_code: output.exit_code,
        timed_out: output.timed_out.then_some(true),
    })?;
    Ok(output)
}

#[cfg(unix)]
fn observe_exit(pid: libc::pid_t) -> std::io::Result<()> {
    let mut info = std::mem::MaybeUninit::uninit();
    loop {
        if unsafe {
            libc::waitid(
                libc::P_PID,
                pid as _,
                info.as_mut_ptr(),
                libc::WEXITED | libc::WNOWAIT,
            )
        } == 0
        {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

async fn drain_pipes(
    stdout: &mut tokio::process::ChildStdout,
    stderr: &mut tokio::process::ChildStderr,
    result: &mut ExecResult,
) -> std::io::Result<()> {
    async fn drain(
        read: &mut (impl tokio::io::AsyncRead + Unpin),
        write: &mut Vec<u8>,
    ) -> std::io::Result<()> {
        while read.read_buf(write).await? != 0 {}
        Ok(())
    }
    tokio::try_join!(
        drain(stdout, &mut result.stdout),
        drain(stderr, &mut result.stderr)
    )?;
    Ok(())
}

#[cfg(unix)]
fn pipe_pending(fd: std::os::fd::RawFd) -> std::io::Result<u64> {
    let mut bytes: libc::c_int = 0;
    if unsafe { libc::ioctl(fd, libc::FIONREAD, &mut bytes) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(bytes as u64)
}

#[cfg(all(test, unix))]
fn test_workspace_root(prefix: &str, name: &str) -> std::path::PathBuf {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let root = std::env::temp_dir().join(format!("{prefix}{name}-{}-{millis}", std::process::id()));
    let _ = std::fs::remove_dir_all(root.as_path());
    std::fs::create_dir_all(root.join("workspace")).unwrap();
    root
}

struct LocalCommandSpec {
    program: String,
    args: Vec<String>,
}

fn build_command_spec(request: &ExecRequest) -> Result<LocalCommandSpec, OperationError> {
    if request.command.trim().is_empty() {
        return Err(OperationError::ExecutionFailed {
            message: "command cannot be empty".to_string(),
        });
    }

    if let Some(shell) = request.shell.as_deref() {
        if !request.args.is_empty() {
            return Err(OperationError::Unsupported {
                message: "shell execution does not support args".to_string(),
            });
        }
        return Ok(LocalCommandSpec {
            program: shell.to_string(),
            args: vec!["-c".to_string(), request.command.clone()],
        });
    }

    Ok(LocalCommandSpec {
        program: request.command.clone(),
        args: request.args.clone(),
    })
}

fn command_from_spec(
    spec: LocalCommandSpec,
    policy: &crate::local::policy::LocalBackendPolicy,
    cwd: Option<&std::path::Path>,
) -> Command {
    if let Some(profile) = policy.seatbelt_profile() {
        let mut command = Command::new("sandbox-exec");
        command.arg("-p").arg(profile.to_profile_text());
        command.arg(spec.program);
        command.args(spec.args);
        return command;
    }

    if let Some(cwd) = cwd {
        if let Some(args) = policy.bubblewrap_args(cwd) {
            let mut command = Command::new("bwrap");
            command.args(args);
            command.arg(spec.program);
            command.args(spec.args);
            return command;
        }
    }

    let mut command = Command::new(spec.program);
    command.args(spec.args);
    command
}

#[cfg(all(test, target_os = "linux"))]
mod linux_bubblewrap_tests {
    use super::*;
    use crate::local::factory::local_backend_with_isolation;
    use platform_contracts_operation::{
        BackendPath, SandboxPermissionCapability, SandboxPermissionGrantRequest,
        SandboxPermissionScope, SandboxPolicyDenial,
    };
    use serde_json::json;
    use std::path::{Path, PathBuf};

    #[test]
    fn bubblewrap_exec_enforces_filesystem_policy() {
        if !has_bwrap() {
            return;
        }
        let root = super::test_workspace_root("xgovernor-bubblewrap-", "fs");
        let workspace = root.join("workspace");
        let writable = workspace.join("tmp");
        let outside = root.join("outside");
        std::fs::create_dir_all(writable.as_path()).unwrap();
        std::fs::create_dir_all(outside.as_path()).unwrap();
        std::fs::write(workspace.join("readable.txt"), b"visible").unwrap();
        std::fs::write(outside.join("secret.txt"), b"secret").unwrap();

        let backend = bubblewrap_backend(workspace.clone(), writable.clone(), false);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let read = runtime.block_on(exec_bash(backend.as_ref(), &workspace, "cat readable.txt"));
        assert_eq!(read.exit_code, Some(0));
        assert_eq!(String::from_utf8_lossy(read.stdout.as_slice()), "visible");

        let write = runtime.block_on(exec_bash(
            backend.as_ref(),
            &workspace,
            "printf ok > tmp/out.txt",
        ));
        assert_eq!(write.exit_code, Some(0));
        assert_eq!(
            std::fs::read_to_string(writable.join("out.txt")).unwrap(),
            "ok"
        );

        let denied_write = runtime.block_on(exec_bash(
            backend.as_ref(),
            &workspace,
            "printf no > blocked.txt",
        ));
        assert_ne!(denied_write.exit_code, Some(0));
        assert!(!workspace.join("blocked.txt").exists());

        let outside_path = outside.join("secret.txt");
        let denied_read = runtime.block_on(exec_bash(
            backend.as_ref(),
            &workspace,
            format!("cat {}", shell_quote(outside_path.as_path())).as_str(),
        ));
        assert_ne!(denied_read.exit_code, Some(0));
        assert!(!String::from_utf8_lossy(denied_read.stdout.as_slice()).contains("secret"));

        backend
            .permission_control()
            .unwrap()
            .grant(SandboxPermissionGrantRequest {
                denial: SandboxPolicyDenial {
                    backend_id: backend.backend_id().to_string(),
                    isolation: "linux_bubblewrap".to_string(),
                    operation: "test".to_string(),
                    capability: SandboxPermissionCapability::Read,
                    path: outside_path.display().to_string(),
                },
                scope: SandboxPermissionScope::Session,
            })
            .unwrap();

        let granted_read = runtime.block_on(exec_bash(
            backend.as_ref(),
            &workspace,
            format!("cat {}", shell_quote(outside_path.as_path())).as_str(),
        ));
        assert_eq!(granted_read.exit_code, Some(0));
        assert_eq!(
            String::from_utf8_lossy(granted_read.stdout.as_slice()),
            "secret"
        );

        let _ = std::fs::remove_dir_all(root.as_path());
    }

    #[test]
    fn bubblewrap_exec_can_unshare_network() {
        if !has_bwrap() {
            return;
        }
        let root = super::test_workspace_root("xgovernor-bubblewrap-", "net");
        let workspace = root.join("workspace");
        let writable = workspace.join("tmp");
        std::fs::create_dir_all(writable.as_path()).unwrap();

        let backend = bubblewrap_backend(workspace.clone(), writable, false);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(exec_bash(backend.as_ref(), &workspace, "cat /proc/net/dev"));

        assert_eq!(result.exit_code, Some(0));
        let interfaces = String::from_utf8_lossy(result.stdout.as_slice())
            .lines()
            .filter_map(|line| {
                line.split_once(':')
                    .map(|(name, _)| name.trim().to_string())
            })
            .collect::<Vec<_>>();
        assert!(
            interfaces.iter().all(|name| name == "lo"),
            "unexpected interfaces in unshared network namespace: {interfaces:?}"
        );

        let _ = std::fs::remove_dir_all(root.as_path());
    }

    fn bubblewrap_backend(
        workspace: PathBuf,
        writable: PathBuf,
        allow_network: bool,
    ) -> std::sync::Arc<dyn platform_contracts_operation::OperationBackend> {
        local_backend_with_isolation(
            workspace.clone(),
            None,
            Some(writable.clone()),
            None,
            Some(json!({
                "kind": "linux_bubblewrap",
                "allow_network": allow_network,
                "readable_roots": [workspace.to_string_lossy().to_string()],
                "writable_roots": [writable.to_string_lossy().to_string()]
            })),
        )
        .unwrap()
    }

    async fn exec_bash(
        backend: &dyn platform_contracts_operation::OperationBackend,
        cwd: &Path,
        command: &str,
    ) -> ExecResult {
        backend
            .exec()
            .exec(ExecRequest {
                command: command.to_string(),
                args: vec![],
                shell: Some("bash".to_string()),
                cwd: Some(BackendPath(cwd.to_string_lossy().into_owned())),
                timeout_ms: Some(5_000),
                env: None,
                extra: None,
            })
            .await
            .unwrap()
    }

    fn has_bwrap() -> bool {
        std::env::var_os("PATH")
            .map(|paths| std::env::split_paths(&paths).any(|dir| dir.join("bwrap").is_file()))
            .unwrap_or(false)
    }

    fn shell_quote(path: &Path) -> String {
        format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
    }
}

#[cfg(all(test, unix))]
mod pipe_drain_tests {
    use crate::local::backend::LocalBackendState;
    use crate::local::factory::local_backend;
    use crate::local::policy::LocalBackendPolicy;
    use platform_contracts_operation::capability::OperationExec;
    use platform_contracts_operation::{capability::exec::ExecRequest, BackendPath};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn dropping_unlimited_exec_reaps_process_group() {
        let root = tempfile::tempdir().unwrap();
        let backend = local_backend(root.path().into(), None, None, None).unwrap();
        let pid_file = root.path().join("pid");
        let caller = tokio::spawn(async move {
            backend
                .exec()
                .exec(ExecRequest {
                    command: "trap '' TERM; echo $$ > pid; exec sleep 30".into(),
                    shell: Some("sh".into()),
                    cwd: Some(BackendPath(backend.paths().workspace_root().0.clone())),
                    ..Default::default()
                })
                .await
        });
        let pid = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(pid) = std::fs::read_to_string(&pid_file) {
                    if let Ok(pid) = pid.trim().parse::<libc::pid_t>() {
                        break pid;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(unsafe { libc::kill(-pid, 0) }, 0);
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(5), async {
            while unsafe { libc::kill(-pid, 0) } == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("exec process group is gone after cancellation");
    }

    // Regression test for the stdout-pipe deadlock: a background process spawned
    // by the script (`sleep 3 &`) inherits bash's piped stdout and keeps its
    // write end open for longer than the exec timeout. The old implementation
    // only wrapped `child.wait()` in the timeout; bash exits almost instantly,
    // then the subsequent unbounded `stdout_task.await` blocked until the
    // background `sleep` finally exited (~3s) and released the pipe. With the
    // fix, the post-exit drain is bounded by `DRAIN_GRACE` (1s), so exec returns
    // promptly with the partial output captured before the drain gave up.
    #[cfg(unix)]
    #[tokio::test]
    async fn signal_exit_is_reported_with_the_commands_output() {
        let root = tempfile::tempdir().unwrap();
        let backend = local_backend(root.path().to_path_buf(), None, None, None).unwrap();
        let output = backend
            .exec()
            .exec(ExecRequest {
                command: "printf before; printf warning >&2; kill -TERM $$".into(),
                shell: Some("/bin/sh".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(output.exit_code, Some(128 + libc::SIGTERM));
        assert!(!output.timed_out);
        assert_eq!(output.stdout, b"before");
        assert_eq!(output.stderr, b"warning");
    }

    #[test]
    fn exec_returns_promptly_when_background_process_holds_stdout_pipe() {
        let root = super::test_workspace_root("xgovernor-pipe-", "pipe");
        let workspace = root.join("workspace");

        let backend =
            local_backend(workspace.clone(), None, None, Some("bash".to_string())).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let command = "echo main-output; sleep 3 &";
        let start = Instant::now();
        let result = runtime.block_on(async {
            backend
                .exec()
                .exec(ExecRequest {
                    command: command.to_string(),
                    args: vec![],
                    shell: Some("bash".to_string()),
                    cwd: Some(BackendPath(workspace.to_string_lossy().into_owned())),
                    timeout_ms: Some(2_000),
                    env: None,
                    extra: None,
                })
                .await
                .unwrap()
        });
        let elapsed = start.elapsed();

        assert_eq!(result.exit_code, Some(0));
        assert!(!result.timed_out, "should not hit the overall timeout");
        let out = String::from_utf8_lossy(result.stdout.as_slice());
        assert!(out.contains("main-output"), "captured stdout was: {out:?}");
        // The background `sleep 3` keeps the pipe open for 3s. The fix must
        // return within the ~1s drain grace, well before that — the old impl
        // returned only after ~3s.
        assert!(
            elapsed < Duration::from_secs(2),
            "exec took {elapsed:?}, expected to return within the drain grace (~1s)"
        );

        let _ = std::fs::remove_dir_all(root.as_path());
    }

    // When the background writer releases the pipe on its own *before* the
    // drain grace elapses, the reader observes EOF normally and we capture the
    // full stream including the background writer's output.
    #[test]
    fn foreground_exit_delivers_output_while_background_writer_is_alive() {
        let root = super::test_workspace_root("xgovernor-pipe-", "bg");
        let workspace = root.join("workspace");

        let backend =
            local_backend(workspace.clone(), None, None, Some("bash".to_string())).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let command = "sleep 5 & echo $!; echo foreground-done; exit 124";
        let result = runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                backend
                    .exec()
                    .exec(ExecRequest {
                        command: command.to_string(),
                        args: vec![],
                        shell: Some("bash".to_string()),
                        cwd: Some(BackendPath(workspace.to_string_lossy().into_owned())),
                        timeout_ms: Some(5_000),
                        env: None,
                        extra: None,
                    })
                    .await
                    .unwrap()
            })
            .await
            .expect("foreground result must not depend on background EOF")
        });

        let out = String::from_utf8_lossy(&result.stdout);
        let (pid, tail) = out.split_once('\n').unwrap();
        let pid: i32 = pid.parse().unwrap();
        assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        assert_eq!(tail, "foreground-done\n");
        assert_eq!(result.exit_code, Some(124));
        assert!(!result.timed_out);

        let _ = std::fs::remove_dir_all(root.as_path());
    }

    #[test]
    fn workspace_scoped_exec_pins_cwd_to_workspace_and_tmpdir_to_session_temp() {
        let root = super::test_workspace_root("xgovernor-workspace-cwd-", "cwd");
        let workspace = std::fs::canonicalize(root.join("workspace")).unwrap();
        let temp = workspace.join(".xgovernor").join("tmp");
        std::fs::create_dir_all(temp.as_path()).unwrap();

        let exec = super::LocalExec::new(Arc::new(LocalBackendState {
            backend_id: "test".to_string(),
            workspace_root: BackendPath(workspace.to_string_lossy().into_owned()),
            workspace_root_host: workspace.clone(),
            home_dir: None,
            home_dir_host: None,
            temp_root_host: temp.clone(),
            default_shell: Some("/bin/sh".to_string()),
            policy: LocalBackendPolicy::test_workspace_scoped_without_os_sandbox(),
        }));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime
            .block_on(exec.exec(ExecRequest {
                command: "printf '%s\\n%s' \"$PWD\" \"$TMPDIR\"".to_string(),
                args: vec![],
                shell: Some("/bin/sh".to_string()),
                cwd: None,
                timeout_ms: Some(5_000),
                env: None,
                extra: None,
            }))
            .expect("workspace-scoped exec");

        assert_eq!(result.exit_code, Some(0));
        let stdout = String::from_utf8_lossy(result.stdout.as_slice());
        let mut lines = stdout.lines();
        assert_eq!(lines.next().unwrap_or(""), workspace.to_string_lossy());
        assert_eq!(lines.next().unwrap_or(""), temp.to_string_lossy());

        let _ = std::fs::remove_dir_all(root.as_path());
    }
}
