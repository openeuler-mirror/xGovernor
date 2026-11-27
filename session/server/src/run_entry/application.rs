use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use orchestration_contract::run::*;
use orchestration_mcp::RunClient;
use orchestration_run_manager::{
    entry::{start, HostedStartError, WorkspaceConsent},
    Result,
};
use serde::Deserialize;
use serde_json::{json, Value};
use session_contract::{
    SessionCheckpointDeleteRequest, SessionCheckpointRequest, SessionLeaseClaim, SessionTurnRequest,
};
use session_core::{SecurityContext, SessionApplication, SessionDomainError};
use sha2::{Digest, Sha256};

use super::{
    preparation_store::{Feedback, Preparation, PreparationStore},
    HostedRunEntry,
};

const SESSION_WORKSPACE: &str = "session_workspace";
const HOSTED_KEY_PREFIX: &str = "hosted-";
const MAX_GOAL_BYTES: usize = 16 * 1024;
const MAX_CONTENT_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SlashOptions {
    config: RunConfig,
    approval: Option<StartApproval>,
}

impl SlashOptions {
    pub(crate) fn from_turn(turn: &SessionTurnRequest) -> serde_json::Result<Option<Self>> {
        turn.ext
            .get("xg_go")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
    }
}

pub struct SessionRunApplication {
    pub(super) sessions: SessionApplication,
    pub(super) entry: HostedRunEntry,
    pub(super) store: PreparationStore,
    workspace_roots: Vec<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum EntryError {
    #[error("{0}")]
    BadRequest(String),
    #[error("start key is already bound to a different request")]
    Conflict,
    #[error(transparent)]
    Session(#[from] SessionDomainError),
    #[error("run entry temporarily unavailable")]
    Unavailable,
}

impl SessionRunApplication {
    pub fn open(
        sessions: SessionApplication,
        config: &Path,
        executable: PathBuf,
        database: &Path,
        workspace_roots: Vec<PathBuf>,
    ) -> Result<Self> {
        if !config.is_absolute() || !executable.is_file() {
            return Err("run configuration and installed worker must be absolute paths".into());
        }
        let workspace_roots = workspace_roots
            .into_iter()
            .map(|path| {
                if !path.is_absolute() {
                    return Err("allowed workspace root must be absolute".into());
                }
                if !path.is_dir() {
                    return Err("allowed workspace root must be a directory".into());
                }
                Ok(path)
            })
            .collect::<Result<Vec<_>>>()?;
        let entry = HostedRunEntry::open(config, executable)?;
        let store = PreparationStore::open(database)?;
        store.reconcile_uncertain_feedback()?;
        Ok(Self {
            sessions,
            entry,
            store,
            workspace_roots,
        })
    }

    pub fn spawn(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let app = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                match app.store.pending() {
                    Ok(pending) => {
                        for (mut job, client_id) in pending {
                            let lease = SessionLeaseClaim {
                                client_id: Some(client_id),
                                ..Default::default()
                            };
                            job.waiting = None;
                            if let Err(error) = app.progress(&mut job, &lease).await {
                                tracing::warn!(preparation = %job.id, %error, "hosted run progress deferred");
                                job.waiting =
                                    Some("waiting for run or session reconciliation".into());
                            }
                            if let Err(error) = app.store.save(&job) {
                                tracing::error!(preparation = %job.id, %error, "could not store hosted run progress");
                            }
                        }
                    }
                    Err(error) => tracing::warn!(%error, "could not read hosted run preparations"),
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        })
    }

    pub(crate) fn client(
        self: &Arc<Self>,
        ctx: SecurityContext,
        binding: Option<(String, SessionLeaseClaim)>,
    ) -> SessionRunClient {
        SessionRunClient {
            app: self.clone(),
            ctx,
            binding,
        }
    }

    pub(crate) async fn slash(
        &self,
        ctx: &SecurityContext,
        turn: SessionTurnRequest,
        goal: &str,
        options: Option<SlashOptions>,
    ) -> std::result::Result<Value, EntryError> {
        let Some(SlashOptions {
            config,
            approval: Some(approval),
        }) = options
        else {
            let generation = self
                .sessions
                .hosted_run_generation(ctx, &turn.runtime_id)
                .await?;
            self.sessions
                .authorize_hosted_run(ctx, &turn.runtime_id, generation, &turn.lease)
                .await?;
            return Ok(json!({
                "status": "budget_confirmation_required",
                "start_key": turn.client_request_id,
                "goal": goal,
                "budget": options.as_ref().map(|options| &options.config.budget),
                "message": "Confirm the budget in ext.xg_go.approval and submit with client_request_id."
            }));
        };
        let request = StartRequest {
            start_key: turn.client_request_id.unwrap_or_default(),
            goal: goal.into(),
            content: String::new(),
            code_source: CodeSource::Snapshot {
                state_id: SESSION_WORKSPACE.into(),
            },
            config,
            approval,
            source_session: None,
        };
        self.prepare(ctx, &turn.runtime_id, &turn.lease, request)
            .await
    }

    async fn prepare(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: &SessionLeaseClaim,
        mut request: StartRequest,
    ) -> std::result::Result<Value, EntryError> {
        let generation = self.sessions.hosted_run_generation(ctx, runtime_id).await?;
        self.sessions
            .authorize_hosted_run(ctx, runtime_id, generation, lease)
            .await?;
        let source = SourceSession {
            session_id: runtime_id.into(),
            turn_id: None,
        };
        if request
            .source_session
            .as_ref()
            .is_some_and(|candidate| candidate != &source)
            || !matches!(&request.code_source, CodeSource::Snapshot { state_id } if state_id == SESSION_WORKSPACE)
            || request.approval.workspace.is_some()
        {
            return Err(EntryError::BadRequest(
                "use the bound session workspace without a separate source or upload approval"
                    .into(),
            ));
        }
        if request.start_key.trim().is_empty()
            || request.start_key.len() > 256
            || request.goal.trim().is_empty()
            || request.goal.len() > MAX_GOAL_BYTES
            || request.content.len() > MAX_CONTENT_BYTES
        {
            return Err(EntryError::BadRequest(
                "a bounded start key, goal and context are required".into(),
            ));
        }
        if request.config.budget != request.approval.budget {
            return Err(EntryError::BadRequest(
                "approved budget must match the requested budget".into(),
            ));
        }
        orchestration_run_manager::config::check_request_cost(&self.entry.config, &request)
            .map_err(|error| SessionDomainError::InvalidRequest {
                message: error.to_string(),
            })?;
        request.source_session = Some(source);
        let key = request.start_key.clone();
        let id = format!(
            "{HOSTED_KEY_PREFIX}{:x}",
            Sha256::digest(
                serde_json::to_vec(&(ctx.owner_ref(), runtime_id, generation, &key))
                    .map_err(|_| EntryError::Unavailable)?
            )
        );
        let job = Preparation {
            id,
            runtime_id: runtime_id.into(),
            generation,
            request,
            goal: None,
            receipt: None,
            rejection: None,
            checkpoint_retired: false,
            feedback: Feedback::Pending,
            waiting: None,
        };
        let client_id = lease.client_id.as_deref().ok_or(EntryError::Unavailable)?;
        let job = self
            .store
            .admit(job, client_id)
            .map_err(|_| EntryError::Unavailable)?
            .ok_or(EntryError::Conflict)?;
        if let Some(receipt) = job.receipt {
            return Ok(json!(receipt));
        }
        if let Some(rejection) = job.rejection {
            return Ok(json!({"status": "rejected", "start_key": key, "reason": rejection}));
        }
        Ok(json!({"status": "preparing", "start_key": key, "waiting": job.waiting}))
    }

    async fn progress(&self, job: &mut Preparation, lease: &SessionLeaseClaim) -> Result<()> {
        let ctx = SecurityContext::new("service");
        if job.receipt.is_none() && job.rejection.is_none() {
            self.advance_preparation(job, &ctx, lease).await?;
        }
        if job.receipt.is_none() && job.rejection.is_none() {
            return Ok(());
        }
        // Save admission before retiring its source, even if delivery fails.
        self.store.save(job)?;
        if !job.checkpoint_retired {
            let checkpoint = job.checkpoint_id();
            let release = match &job.receipt {
                Some(receipt) => {
                    self.entry
                        .release_checkpoint_if_ready(
                            &self.sessions,
                            &receipt.run_id,
                            &job.runtime_id,
                            &checkpoint,
                            &job.id,
                        )
                        .await
                }
                None => Ok(true),
            };
            if let Ok(true) = release.as_ref() {
                let deletion = self
                    .sessions
                    .delete_checkpoint(
                        &ctx,
                        SessionCheckpointDeleteRequest {
                            checkpoint_id: checkpoint,
                            lease: Default::default(),
                        },
                    )
                    .await;
                job.checkpoint_retired = match deletion {
                    Ok(_) | Err(SessionDomainError::NotFound { .. }) => true,
                    Err(error) => {
                        tracing::warn!(preparation = %job.id, %error, "could not retire hosted checkpoint");
                        false
                    }
                };
            } else if let Err(error) = release {
                tracing::warn!(preparation = %job.id, %error, "could not confirm root handoff");
            }
        }
        if job.receipt.is_some() && matches!(job.feedback, Feedback::Pending) {
            self.deliver(job, &ctx, lease).await?;
        }
        Ok(())
    }

    async fn advance_preparation(
        &self,
        job: &mut Preparation,
        ctx: &SecurityContext,
        lease: &SessionLeaseClaim,
    ) -> Result<()> {
        let checkpoint = job.checkpoint_id();
        if let Some(receipt) = self.entry.resume(&job.runtime_id, &checkpoint, &job.id)? {
            job.receipt = Some(receipt);
            return Ok(());
        }
        if let Err(error) =
            orchestration_run_manager::config::check_request_cost(&self.entry.config, &job.request)
        {
            job.rejection = Some(error.to_string());
            return Ok(());
        }
        match self
            .sessions
            .authorize_hosted_run(ctx, &job.runtime_id, job.generation, lease)
            .await
        {
            Ok(()) => {}
            Err(SessionDomainError::NotFound { .. }) => {
                job.rejection = Some("source session closed or changed generation".into());
                return Ok(());
            }
            Err(
                SessionDomainError::LeaseRequired { .. } | SessionDomainError::LeaseConflict { .. },
            ) => {
                job.waiting = Some("waiting for the session writer lease".into());
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
        if job.goal.is_none() {
            job.goal = Some(
                crate::httpserver::mcts_context::extract_hosted_goal(
                    &self.sessions,
                    ctx,
                    &job.runtime_id,
                    &job.request.goal,
                )
                .await,
            );
            self.store.save(job)?;
        }
        match self
            .sessions
            .checkpoint_hosted_run(
                ctx,
                SessionCheckpointRequest {
                    runtime_id: job.runtime_id.clone(),
                    name: None,
                    requested_scope: None,
                    lease: lease.clone(),
                },
                job.generation,
                &checkpoint,
            )
            .await
        {
            Ok(_) => {}
            Err(
                SessionDomainError::UnsupportedCapability { .. }
                | SessionDomainError::InvalidRequest { .. },
            ) => {
                job.rejection =
                    Some("source workspace cannot provide a hosted filesystem checkpoint".into());
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
        self.sessions
            .authorize_hosted_run(ctx, &job.runtime_id, job.generation, lease)
            .await?;
        let mut request = job.request.clone();
        request.start_key = job.id.clone();
        request.goal = job.goal.clone().unwrap_or_else(|| request.goal.clone());
        request.code_source = CodeSource::Snapshot {
            state_id: checkpoint.clone(),
        };
        match self
            .entry
            .start_checkpoint(
                &self.sessions,
                ctx,
                &job.runtime_id,
                lease,
                &checkpoint,
                request,
            )
            .await
        {
            Ok(receipt) => job.receipt = Some(receipt),
            Err(error)
                if matches!(
                    error.downcast_ref::<HostedStartError>(),
                    Some(HostedStartError::Rejected(_))
                ) =>
            {
                let public_error = error
                    .downcast_ref::<HostedStartError>()
                    .and_then(std::error::Error::source)
                    .and_then(|cause| cause.downcast_ref::<RunError>());
                job.rejection = Some(public_error.map_or_else(
                    || "run admission rejected the checkpoint or requested configuration".into(),
                    |error| error.message.clone(),
                ));
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn start_standalone(&self, request: StartRequest) -> Result<Value> {
        if request.start_key.starts_with(HOSTED_KEY_PREFIX) {
            return Err(RunError::new(
                RunErrorCode::InvalidRequest,
                "start key uses a reserved namespace",
            )
            .into());
        }
        if request.source_session.as_ref().is_some_and(|source| {
            !source
                .session_id
                .strip_prefix("plugin:")
                .is_some_and(|label| {
                    label
                        .split_once(':')
                        .is_some_and(|(plugin, id)| !plugin.is_empty() && !id.is_empty())
                })
        }) {
            return Err(RunError::new(
                RunErrorCode::InvalidRequest,
                "standalone source must use plugin:<name>:<id>",
            )
            .into());
        }
        match &request.code_source {
            CodeSource::Task { .. } => {}
            CodeSource::LocalRepository { path } => {
                if !path.is_absolute()
                    || path
                        .components()
                        .any(|part| part == std::path::Component::ParentDir)
                    || !self
                        .workspace_roots
                        .iter()
                        .any(|root| path.starts_with(root))
                {
                    return Err(RunError::new(
                        RunErrorCode::InvalidRequest,
                        "repository is not an allowed workspace",
                    )
                    .into());
                }
            }
            _ => {
                return Err(RunError::new(
                    RunErrorCode::InvalidRequest,
                    "standalone start requires a task or local repository",
                )
                .into())
            }
        }
        start(
            &self.entry.service,
            &self.entry.config,
            request,
            WorkspaceConsent::Preview,
        )
        .await
    }
}

pub(crate) struct SessionRunClient {
    app: Arc<SessionRunApplication>,
    ctx: SecurityContext,
    binding: Option<(String, SessionLeaseClaim)>,
}

fn public_error(error: Box<dyn std::error::Error + Send + Sync>) -> String {
    error.downcast_ref::<RunError>().map_or_else(
        || "run entry temporarily unavailable".into(),
        RunError::json,
    )
}

impl SessionRunClient {
    async fn generation(&self, runtime: &str) -> std::result::Result<u64, String> {
        self.app
            .sessions
            .hosted_run_generation(&self.ctx, runtime)
            .await
            .map_err(|_| "bound session was not found".into())
    }

    fn owned(
        &self,
        run_id: &str,
        runtime: &str,
        generation: u64,
    ) -> std::result::Result<Preparation, String> {
        self.app
            .store
            .by_run(run_id)
            .map_err(public_error)?
            .filter(|job| job.runtime_id == runtime && job.generation == generation)
            .ok_or_else(|| "run was not found for the bound session".into())
    }

    async fn checked_result(
        &self,
        request: ResultRequest,
    ) -> std::result::Result<(ResultResponse, Option<Preparation>), String> {
        let job = match &self.binding {
            Some((runtime, _)) => {
                Some(self.owned(&request.run_id, runtime, self.generation(runtime).await?)?)
            }
            None => None,
        };
        let result = self
            .app
            .entry
            .service
            .manager
            .result_run(request)
            .map_err(public_error)?;
        Ok((result, job))
    }
}

#[async_trait]
impl RunClient for SessionRunClient {
    async fn start(&self, request: StartRequest) -> std::result::Result<StartResponse, String> {
        serde_json::from_value(self.start_entry(request).await?)
            .map_err(|_| "run has not been accepted".into())
    }

    async fn start_entry(&self, request: StartRequest) -> std::result::Result<Value, String> {
        match &self.binding {
            Some((runtime, lease)) => self
                .app
                .prepare(&self.ctx, runtime, lease, request)
                .await
                .map_err(|error| error.to_string()),
            None => self
                .app
                .start_standalone(request)
                .await
                .map_err(public_error),
        }
    }

    async fn status(&self, request: StatusRequest) -> std::result::Result<StatusResponse, String> {
        if let Some((runtime, _)) = &self.binding {
            self.owned(&request.run_id, runtime, self.generation(runtime).await?)?;
        }
        self.app
            .entry
            .service
            .manager
            .status_run(request)
            .map_err(public_error)
    }

    async fn cancel(&self, request: CancelRequest) -> std::result::Result<CancelResponse, String> {
        if let Some((runtime, lease)) = &self.binding {
            let generation = self.generation(runtime).await?;
            self.owned(&request.run_id, runtime, generation)?;
            self.app
                .sessions
                .authorize_hosted_run(&self.ctx, runtime, generation, lease)
                .await
                .map_err(|error| error.to_string())?;
        }
        self.app
            .entry
            .service
            .manager
            .cancel_run(request)
            .map_err(public_error)
    }

    async fn result(&self, request: ResultRequest) -> std::result::Result<ResultResponse, String> {
        self.checked_result(request).await.map(|(result, _)| result)
    }

    async fn result_entry(&self, request: ResultRequest) -> std::result::Result<Value, String> {
        let (result, job) = self.checked_result(request).await?;
        let mut result = json!(result);
        if let Some(job) = job {
            result["writeback"] = json!({"delivery": job.feedback, "waiting": job.waiting});
        }
        Ok(result)
    }

    async fn list(&self, mut request: ListRequest) -> std::result::Result<ListResponse, String> {
        let generation = match &self.binding {
            Some((runtime, _)) => {
                if request
                    .source_session_id
                    .as_ref()
                    .is_some_and(|source| source != runtime)
                {
                    return Err("source filter differs from the bound session".into());
                }
                request.source_session_id = Some(runtime.clone());
                Some(self.generation(runtime).await?)
            }
            None => None,
        };
        let mut page = self
            .app
            .entry
            .service
            .manager
            .list_runs(request)
            .map_err(public_error)?;
        if let (Some((runtime, _)), Some(generation)) = (&self.binding, generation) {
            let mut owned = Vec::with_capacity(page.runs.len());
            for run in page.runs {
                if self
                    .app
                    .store
                    .by_run(&run.run_id)
                    .map_err(public_error)?
                    .is_some_and(|job| &job.runtime_id == runtime && job.generation == generation)
                {
                    owned.push(run);
                }
            }
            page.runs = owned;
        }
        Ok(page)
    }
}
