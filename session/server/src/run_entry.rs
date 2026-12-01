//! Trusted adapter between a hosted session and the standalone run worker.
use std::{path::Path, path::PathBuf};

use orchestration_contract::run::{
    CodeSource, RunError, RunErrorCode, SourceSession, StartRequest, StartResponse,
};
use orchestration_run_manager::{
    config::Configuration,
    entry::{
        resume_hosted, start_hosted, E2bSnapshotOrigin, HostedRootStatus, HostedSnapshot,
        HostedStartError,
    },
    service::Service,
    Result, RunManager,
};
use session_contract::SessionLeaseClaim;
use session_core::{SecurityContext, SessionApplication};

mod application;
mod feedback;
mod preparation_store;
pub use application::SessionRunApplication;
pub(crate) use application::{EntryError, SlashOptions};

/// Assembly uses operator-owned paths. Neither the client nor its selected
/// algorithm chooses which program receives the private checkpoint binding.
pub struct HostedRunEntry {
    service: Service,
    config: Configuration,
}

impl HostedRunEntry {
    pub fn open(configuration: &Path, executable: PathBuf) -> Result<Self> {
        if !executable.is_absolute() {
            return Err("worker executable must be absolute".into());
        }
        let configuration = configuration.canonicalize()?;
        let config = Configuration::load(&configuration)?;
        let manager = RunManager::open(&config.runs_dir, Vec::new())?;
        Ok(Self {
            service: Service {
                manager,
                configuration,
                executable,
            },
            config,
        })
    }

    fn resume(
        &self,
        runtime_id: &str,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<Option<StartResponse>> {
        resume_hosted(&self.service, runtime_id, checkpoint_id, start_key)
    }

    pub async fn start_checkpoint(
        &self,
        sessions: &SessionApplication,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: &SessionLeaseClaim,
        checkpoint_id: &str,
        request: StartRequest,
    ) -> Result<StartResponse> {
        let source = SourceSession {
            session_id: runtime_id.into(),
            turn_id: None,
        };
        if !matches!(&request.code_source, CodeSource::Snapshot { state_id } if state_id == checkpoint_id)
            || request
                .source_session
                .as_ref()
                .is_some_and(|candidate| candidate != &source)
        {
            return Err(RunError::new(
                RunErrorCode::InvalidRequest,
                "request differs from the verified session and checkpoint",
            )
            .into());
        }
        let pinned = sessions
            .pin_run_checkpoint(ctx, runtime_id, lease, checkpoint_id, &request.start_key)
            .await?;
        let result = start_hosted(
            &self.service,
            &self.config,
            request,
            HostedSnapshot {
                checkpoint_id: checkpoint_id.into(),
                source,
                source_instance_id: pinned.source.instance_id,
                source_allows_internet: pinned.source.allow_internet,
                origin: E2bSnapshotOrigin {
                    api_url: pinned.source.api_url,
                    domain: pinned.source.domain,
                    envd_scheme: pinned.source.envd_scheme,
                    credential_env: pinned.source.credential_env,
                },
                manifest: pinned.manifest,
            },
        )
        .await;
        if matches!(&result, Err(HostedStartError::Rejected(_))) {
            sessions.rollback_run_checkpoint(&pinned.attempt_id).await?;
        }
        result.map_err(Into::into)
    }

    /// Retain an unresolved pin across restarts. The caller can retry this
    /// operation after observing the run progress or after a host restart.
    pub async fn release_checkpoint_if_ready(
        &self,
        sessions: &SessionApplication,
        run_id: &str,
        runtime_id: &str,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<bool> {
        if self
            .service
            .manager
            .hosted_root_status(run_id, runtime_id, checkpoint_id, start_key)?
            == HostedRootStatus::Retain
        {
            return Ok(false);
        }
        sessions
            .release_run_checkpoint(runtime_id, checkpoint_id, start_key)
            .await?;
        Ok(true)
    }
}
