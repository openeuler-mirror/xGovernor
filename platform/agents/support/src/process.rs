use crate::process_group;
use platform_contracts_agent::RuntimeError;
use std::{
    ffi::OsStr,
    io,
    ops::{Deref, DerefMut},
    path::Path,
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncWriteExt,
    process::{Child, Command},
};

/// Resolve a default command from absolute launcher PATH entries.
pub fn launcher_executable(name: &OsStr) -> Option<std::path::PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    std::env::split_paths(&std::env::var_os("PATH")?)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(name))
        .find(|path| {
            path.metadata()
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
}

/// Start with only the explicitly allowed environment and search path.
pub fn isolated_command(
    executable: impl AsRef<OsStr>,
    directory: &Path,
    path: impl AsRef<OsStr>,
) -> Command {
    let mut command = Command::new(executable);
    command
        .env_clear()
        .current_dir(directory)
        .env("PATH", path)
        .kill_on_drop(true);
    command
}

pub fn private_tempdir(prefix: &str, parent: Option<&Path>) -> io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    match parent {
        Some(parent) => builder.tempdir_in(parent),
        None => builder.tempdir(),
    }
}

pub async fn create_private_dir(path: &Path) -> io::Result<()> {
    let mut builder = tokio::fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(path).await
}

pub async fn write_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    let mut file = options.open(path).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .await?;
    }
    file.write_all(bytes).await?;
    file.flush().await
}

/// Leave time inside the caller's deadline to terminate and reap a probe.
/// Run within the work deadline, then confirm process cleanup before exposing the outcome.
pub async fn run_probe<P, T>(
    process: &mut P,
    deadline: Instant,
    work: impl AsyncFnOnce(&mut P) -> T,
    reap: impl AsyncFnOnce(&mut P, Instant) -> Result<(), RuntimeError>,
) -> Result<Result<T, tokio::time::error::Elapsed>, RuntimeError> {
    let outcome =
        tokio::time::timeout_at(probe_work_deadline(deadline).into(), work(process)).await;
    reap(process, deadline).await?;
    Ok(outcome)
}

pub fn probe_work_deadline(deadline: Instant) -> Instant {
    deadline - (deadline.saturating_duration_since(Instant::now()) / 2).min(Duration::from_secs(1))
}

#[derive(Clone, Copy)]
pub enum ProcessGroup {
    Own,
    /// The parent's supervisor owns this group. Only signal the direct child here.
    Inherited,
}

/// Owns a child from the moment it is spawned, including during protocol readiness.
pub struct ControlledChild {
    child: Child,
    pgid: i32,
}

const REAP_TIMEOUT: Duration = Duration::from_secs(2);

impl ControlledChild {
    pub fn spawn(command: &mut Command, group: ProcessGroup) -> io::Result<Self> {
        #[cfg(unix)]
        if matches!(group, ProcessGroup::Own) {
            command.process_group(0);
        }
        process_group::kill_on_parent_death(command.as_std_mut());
        let child = command.kill_on_drop(true).spawn()?;
        let pgid = if cfg!(unix) && matches!(group, ProcessGroup::Own) {
            child.id().unwrap_or_default() as i32
        } else {
            0
        };
        process_group::register_pgid(pgid);
        Ok(Self { child, pgid })
    }

    pub fn pgid(&self) -> i32 {
        self.pgid
    }

    pub fn start_terminate(&mut self) {
        if self.pgid > 0 {
            process_group::send_sigkill_to_group(self.pgid);
            process_group::unregister_pgid(self.pgid);
            self.pgid = 0;
        }
        let _ = self.child.start_kill();
    }

    pub async fn reap_probe(&mut self, deadline: Instant) -> Result<(), RuntimeError> {
        let group = self.pgid;
        self.start_terminate();
        let report_margin =
            (deadline.saturating_duration_since(Instant::now()) / 2).min(Duration::from_millis(25));
        let result = tokio::time::timeout_at((deadline - report_margin).into(), async {
            self.child.wait().await?;
            while process_group::process_group_exists(group) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, io::Error>(())
        })
        .await;
        if !matches!(result, Ok(Ok(()))) {
            return Err(RuntimeError::OperationResultUnknown {
                code: "operation_result_unknown".into(),
                message: "Agent probe process cleanup could not be confirmed".into(),
            });
        }
        Ok(())
    }

    pub async fn reap_group(&mut self) -> bool {
        self.reap_probe(Instant::now() + REAP_TIMEOUT).await.is_ok()
    }

    pub async fn terminate(&mut self) {
        if self.pgid > 0 {
            process_group::send_sigterm_to_group(self.pgid);
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        self.start_terminate();
        let _ = tokio::time::timeout(REAP_TIMEOUT, self.child.wait()).await;
    }
}

impl Deref for ControlledChild {
    type Target = Child;

    fn deref(&self) -> &Child {
        &self.child
    }
}

impl DerefMut for ControlledChild {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.child
    }
}

impl Drop for ControlledChild {
    fn drop(&mut self) {
        self.start_terminate();
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn timed_out_probe_is_reaped_before_returning() {
        let mut command = Command::new("/bin/sleep");
        command.arg("30");
        let mut child = ControlledChild::spawn(&mut command, ProcessGroup::Own).unwrap();
        let group = child.pgid();
        let deadline = Instant::now() + Duration::from_secs(1);
        let outcome = run_probe(
            &mut child,
            deadline,
            async |child| child.wait().await,
            ControlledChild::reap_probe,
        )
        .await
        .unwrap();
        assert!(outcome.is_err());
        assert!(child.try_wait().unwrap().is_some());
        assert!(!process_group::process_group_exists(group));
    }
}
