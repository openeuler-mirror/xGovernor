use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use futures_util::{stream::FuturesUnordered, StreamExt};
use orchestration_contract::run::*;
use orchestration_mcp::RunClient;
use orchestration_run_manager::{
    config::installed_algorithms,
    entry::command::{command_error, confirm_run, Command, CommandSource},
    entry::{public_error, start, HostedStartError},
    Result,
};
use serde_json::{json, Map, Value};
use session_contract::{
    SessionCheckpointDeleteRequest, SessionCheckpointRequest, SessionLeaseClaim, SessionTurnRequest,
};
use session_core::{SecurityContext, SessionApplication, SessionDomainError};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

use super::{
    preparation_store::{Feedback, Preparation, PreparationStore},
    HostedRunEntry,
};

const SESSION_WORKSPACE: &str = "session_workspace";
const HOSTED_KEY_PREFIX: &str = "hosted-";

pub(crate) struct SlashOptions(Map<String, Value>);

fn algorithm_trigger(
    text: &str,
    installed: impl FnOnce(&str) -> bool,
) -> Option<(String, Option<String>)> {
    let text = text.trim_start().strip_prefix('/')?;
    let name = text.split(char::is_whitespace).next()?;
    (!name.is_empty() && installed(name)).then(|| {
        (
            text[name.len()..].trim_start().to_owned(),
            Some(name.to_owned()),
        )
    })
}

impl SlashOptions {
    pub(crate) fn from_turn(turn: &SessionTurnRequest) -> Result<Option<Self>> {
        let Some(raw) = turn.ext.get("xg_go") else {
            return Ok(None);
        };
        let fields = raw.as_object().ok_or("invalid xg_go options")?;
        if fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "config" | "algorithm" | "algorithm_parameters"
            )
        }) {
            return Err("invalid xg_go option".into());
        }
        Ok(Some(Self(fields.clone())))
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
    #[error(transparent)]
    Run(#[from] RunError),
    #[error(transparent)]
    Session(#[from] SessionDomainError),
    #[error("run entry temporarily unavailable")]
    Unavailable,
}

impl EntryError {
    fn public(self) -> String {
        match self {
            Self::Run(error) => error.json(),
            error => error.to_string(),
        }
    }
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
            let mut ticker = tokio::time::interval(Duration::from_secs(2));
            let mut active = HashSet::new();
            let mut pending_tasks = FuturesUnordered::new();
            loop {
                tokio::select! {
                    _ = ticker.tick() => match app.store.pending() {
                        Ok(pending) => {
                            for (mut job, client_id) in pending {
                                if !active.insert(job.runtime_id.clone()) {
                                    continue;
                                }
                                let app = Arc::clone(&app);
                                pending_tasks.push(async move {
                                    let lease = SessionLeaseClaim {
                                        client_id: Some(client_id),
                                        ..Default::default()
                                    };
                                    job.waiting = None;
                                    if let Err(error) = app.progress(&mut job, &lease).await {
                                        tracing::warn!(preparation = %job.id, %error, "hosted run progress deferred");
                                        job.waiting = Some("waiting for run or session reconciliation".into());
                                    }
                                    if !matches!(job.feedback, Feedback::Submitting) {
                                        if let Err(error) = app.store.save(&job) {
                                            tracing::error!(preparation = %job.id, %error, "could not store hosted run progress");
                                        }
                                    }
                                    job.runtime_id
                                });
                            }
                        }
                        Err(error) => tracing::warn!(%error, "could not read hosted run preparations"),
                    },
                    Some(runtime_id) = pending_tasks.next() => {
                        active.remove(&runtime_id);
                    }
                }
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

    pub(crate) fn has_workspace_roots(&self) -> bool {
        !self.workspace_roots.is_empty()
    }

    pub(crate) fn algorithm_trigger(&self, text: &str) -> Option<(String, Option<String>)> {
        algorithm_trigger(text, |name| {
            installed_algorithms(&self.entry.config)
                .is_ok_and(|names| names.iter().any(|n| n == name))
        })
    }

    pub(crate) async fn slash(
        self: &Arc<Self>,
        ctx: &SecurityContext,
        turn: SessionTurnRequest,
        goal: &str,
        algorithm_hint: Option<&str>,
        options: Option<SlashOptions>,
    ) -> std::result::Result<Value, EntryError> {
        let mut fields = options.map(|value| value.0).unwrap_or_default();
        let structured = !fields.is_empty();
        let command = Command::turn(goal, algorithm_hint.is_some()).map_err(command_error)?;
        if structured
            && (!fields.contains_key("config")
                || (command.has_confirmation() && turn.client_request_id.is_none()))
        {
            return Err(RunError::new(
                RunErrorCode::InvalidRequest,
                "provide ext.xg_go.config and supply client_request_id on confirmation",
            )
            .into());
        }
        if command.action.is_none() {
            if let Some(key) = turn.client_request_id {
                fields.insert("start_key".into(), json!(key));
            }
        }
        let status = command.action == Some(orchestration_mcp::RunAction::Status);
        let mut response = self
            .client(ctx.clone(), Some((turn.runtime_id, turn.lease)))
            .dispatch(
                command.with_fields(fields).map_err(command_error)?,
                algorithm_hint,
                !structured,
            )
            .await?;
        if status {
            response.as_object_mut().unwrap().remove("display");
        }
        Ok(response)
    }

    async fn prepare(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: &SessionLeaseClaim,
        mut request: StartRequest,
        token: Option<&str>,
        summarize_goal: bool,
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
            return Err(RunError::new(
                RunErrorCode::InvalidRequest,
                "use the bound session workspace without a separate source or upload approval",
            )
            .into());
        }
        request.source_session = Some(source);
        if let Some(preview) = confirm_run(&request, token).map_err(command_error)? {
            return Ok(preview);
        }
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
            goal: (!summarize_goal).then(|| request.goal.clone()),
            request,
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
            .ok_or_else(|| {
                RunError::new(
                    RunErrorCode::StartKeyConflict,
                    "start key conflicts with an existing request",
                )
            })?;
        if let Some(receipt) = job.receipt {
            let (current, _) = self
                .entry
                .service
                .manager
                .result_with_patch(
                    ResultRequest {
                        run_id: receipt.run_id,
                    },
                    0,
                )
                .map_err(|_| EntryError::Unavailable)?;
            return Ok(json!({
                "run_id": current.run.run_id,
                "status": current.run.status,
                "algorithm": job.request.config.algorithm.namespace,
            }));
        }
        if let Some(rejection) = job.rejection {
            return Err(rejection.into());
        }
        Ok(json!({
            "status": "preparing", "start_key": key, "waiting": job.waiting,
        }))
    }

    async fn progress(
        self: &Arc<Self>,
        job: &mut Preparation,
        lease: &SessionLeaseClaim,
    ) -> Result<()> {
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
        match self
            .sessions
            .authorize_hosted_run(ctx, &job.runtime_id, job.generation, lease)
            .await
        {
            Ok(()) => {}
            Err(SessionDomainError::NotFound { .. }) => {
                job.rejection = Some(RunError::new(
                    RunErrorCode::InvalidRequest,
                    "source session closed or changed generation",
                ));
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
                job.rejection = Some(RunError::new(
                    RunErrorCode::CapabilityMismatch,
                    "source workspace cannot provide a hosted filesystem checkpoint",
                ));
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
                job.rejection = Some(public_error.cloned().unwrap_or_else(|| {
                    RunError::new(
                        RunErrorCode::InvalidRequest,
                        "run admission rejected the checkpoint or requested configuration",
                    )
                }));
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn start_standalone(&self, request: StartRequest, token: Option<&str>) -> Result<Value> {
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
        start(&self.entry.service, &self.entry.config, request, token).await
    }
}

pub(crate) struct SessionRunClient {
    app: Arc<SessionRunApplication>,
    ctx: SecurityContext,
    binding: Option<(String, SessionLeaseClaim)>,
}

impl SessionRunClient {
    async fn authorize_read(&self, run: &str) -> std::result::Result<(), String> {
        if let Some((runtime, _)) = &self.binding {
            self.owned(run, runtime, self.generation(runtime).await?)?;
        }
        Ok(())
    }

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
            .ok_or_else(|| RunError::new(RunErrorCode::InvalidRequest, "run was not found").json())
    }

    async fn query_command(&self, command: Command) -> Result<Value> {
        let latest = match &self.binding {
            Some((runtime, _)) if command.needs_run_id() => {
                let generation = self
                    .app
                    .sessions
                    .hosted_run_generation(&self.ctx, runtime)
                    .await?;
                let runs = self.app.store.accepted_run_ids(runtime, generation)?;
                self.app.entry.service.manager.latest_accepted_run(&runs)?
            }
            _ => None,
        };
        command.query(self, latest).await
    }

    async fn dispatch(
        &self,
        command: Command,
        hint: Option<&str>,
        summarize_goal: bool,
    ) -> std::result::Result<Value, EntryError> {
        if command.action.is_some() {
            return self
                .query_command(command)
                .await
                .map_err(|error| command_error(error).into());
        }
        let source = if self.binding.is_some() {
            CommandSource::Session
        } else {
            CommandSource::Server
        };
        let (request, token) = command
            .request(&self.app.entry.config, source, hint)
            .map_err(command_error)?;
        let token = token.as_deref();
        match &self.binding {
            Some((runtime, lease)) => {
                self.app
                    .prepare(&self.ctx, runtime, lease, request, token, summarize_goal)
                    .await
            }
            None => self
                .app
                .start_standalone(request, token)
                .await
                .map_err(|error| command_error(error).into()),
        }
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
        let manager = &self.app.entry.service.manager;
        let result = manager.result_run(request).map_err(public_error)?;
        Ok((result, job))
    }
}

#[async_trait]
impl RunClient for SessionRunClient {
    async fn command(
        &self,
        text: &str,
        fields: Map<String, Value>,
    ) -> std::result::Result<Value, String> {
        let summarize = fields.is_empty();
        self.dispatch(
            Command::parse(text, false)
                .and_then(|cmd| cmd.with_fields(fields))
                .map_err(public_error)?,
            None,
            summarize,
        )
        .await
        .map_err(EntryError::public)
    }

    async fn status(
        &self,
        request: StatusRequest,
    ) -> std::result::Result<orchestration_mcp::query::StatusPage, String> {
        self.authorize_read(&request.run_id).await?;
        self.app
            .entry
            .service
            .manager
            .status_with_patch_limit(request, None)
            .map_err(public_error)
    }

    async fn follow_checkpoint(
        &self,
        run: &str,
        after: u64,
        layout: &orchestration_mcp::display::Settings,
    ) -> std::result::Result<Option<orchestration_mcp::follow::Follow>, String> {
        self.authorize_read(run).await?;
        self.app
            .entry
            .service
            .manager
            .follow_checkpoint(run, after, layout)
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
            .cancel_with_config(request, &self.app.entry.config)
            .map_err(public_error)
    }

    async fn result(&self, request: ResultRequest) -> std::result::Result<ResultResponse, String> {
        self.checked_result(request).await.map(|(result, _)| result)
    }

    async fn result_entry(&self, request: ResultRequest) -> std::result::Result<Value, String> {
        let (result, job) = self.checked_result(request).await?;
        let patch = result.patch_view.clone();
        let mut result = orchestration_mcp::result_value(result);
        if let Some(job) = job {
            let delivered = matches!(job.feedback, Feedback::Delivered { .. });
            result["writeback"] = json!({"delivery": job.feedback, "waiting": job.waiting});
            let patch_delivery = match patch {
                PatchView::Unregistered => None,
                PatchView::Delivered { .. } if !delivered => None,
                state => Some(state),
            };
            if let Some(state) = patch_delivery {
                result["writeback"]["patch_delivery"] = json!(state);
            }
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
                    return Err(RunError::new(
                        RunErrorCode::InvalidRequest,
                        "source filter differs from the bound session",
                    )
                    .json());
                }
                request.source_session_id = Some(runtime.clone());
                Some(self.generation(runtime).await?)
            }
            None => None,
        };
        let manager = &self.app.entry.service.manager;
        if let (Some((runtime, _)), Some(generation)) = (&self.binding, generation) {
            manager.list_runs_scoped(request, |run| {
                Ok(self
                    .app
                    .store
                    .by_run(&run.run_id)?
                    .is_some_and(|job| &job.runtime_id == runtime && job.generation == generation))
            })
        } else {
            manager.list_runs(request)
        }
        .map_err(public_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slash_forwards_algorithm_shorthand_and_conflicts() {
        let config =
            serde_json::from_value(json!({"runs_dir":"runs","algorithms_dir":"algorithms"}))
                .unwrap();
        let (goal, hint) = algorithm_trigger("/mcts repair", |name| name == "mcts").unwrap();
        let request = |fields: Value| {
            Command::parse(&goal, true)?
                .with_fields(fields.as_object().unwrap().clone())?
                .request(&config, CommandSource::Session, hint.as_deref())
        };
        let (run, _) = request(json!({"algorithm_parameters":{"branching":1}})).unwrap();
        assert_eq!(run.config.algorithm.parameters["branching"], 1);
        assert!(request(json!({"algorithm":"alternate"})).is_err());
    }
}
