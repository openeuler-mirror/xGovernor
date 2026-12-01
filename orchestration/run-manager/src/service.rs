//! Entry client: durable acceptance followed by a detached worker process.
use crate::{Result, RunManager};
use orchestration_contract::run::*;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};

pub struct Service {
    pub manager: RunManager,
    pub configuration: PathBuf,
    pub executable: PathBuf,
}

impl Service {
    pub fn start_run(&self, request: StartRequest) -> Result<StartResponse> {
        self.spawn_accepted(self.manager.start_run(request)?)
    }

    pub async fn supervise_worker(&self, run_id: &str) -> Result<()> {
        let exit = tokio::process::Command::new(&self.executable)
            .arg("--config")
            .arg(&self.configuration)
            .arg("worker")
            .arg(run_id)
            .status()
            .await;
        self.manager.worker_exited(run_id)?;
        exit?;
        Ok(())
    }

    pub(crate) fn spawn_accepted(&self, response: StartResponse) -> Result<StartResponse> {
        if response.status == RunStatus::Accepted {
            // Multiple identical entry requests may spawn workers; the durable
            // claim admits exactly one. Children have no entry-owned stdio.
            let mut command = Command::new(&self.executable);
            crate::config::Configuration::load(&self.configuration)?
                .limits
                .configure_worker(&mut command);
            command
                .arg("--config")
                .arg(&self.configuration)
                .arg("worker")
                .arg("--supervise")
                .arg(&response.run_id)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            // Start a new session as well as disconnecting stdio: terminal
            // hangup and entry-process group signals must not stop this run.
            unsafe {
                command.pre_exec(|| {
                    if libc::setsid() == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let child = command.spawn()?;
            std::thread::spawn(move || {
                let mut child = child;
                let _ = child.wait();
            });
        }
        Ok(response)
    }
}
