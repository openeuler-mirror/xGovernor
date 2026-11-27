//! Shared host-side admission and worker assembly.
mod assembly;
pub(crate) mod hosted;
mod workspace;

pub use assembly::reap;
pub use hosted::{
    resume_hosted, start_hosted, E2bSnapshotOrigin, HostedRootStatus, HostedSnapshot,
    HostedStartError,
};

use crate::{
    config::{configured_backend, validate_cost_budget, BackendRegistration, Configuration},
    service::Service,
    Result, RunManager, Usage,
};
use orchestration_contract::{
    execution::{CallContext, ExecutionBackend},
    run::*,
};
use serde_json::Value;
use std::{path::Path, sync::Arc};

/// Probe actual configured capabilities before accepting a run or offering upload consent.
pub async fn admitted_service(
    service: &Service,
    config: &Configuration,
    request: &StartRequest,
) -> Result<Service> {
    let algorithm = &request.config.algorithm.namespace;
    let entry = config
        .algorithm_entry(algorithm)
        .map_err(|error| RunError::new(RunErrorCode::InvalidRequest, error.to_string()))?;
    if !entry.is_file() {
        return Err(RunError::new(
            RunErrorCode::InvalidRequest,
            format!("algorithm {algorithm:?} is not installed"),
        )
        .into());
    }
    config.zsoft_directory_for(request)?;
    let descriptor = configured_backend(config, &request.config.backend)?;
    validate_cost_budget(request, descriptor.kind)?;
    let probe = tempfile::tempdir()?;
    let backend = assembly::assemble(
        descriptor,
        config,
        probe.path(),
        CallContext {
            plugin_id: "admission".into(),
            run_id: "admission".into(),
            timeout_ms: 1000,
        },
        request.config.network_policy,
        false,
        None,
        None,
    )
    .await?;
    let manager = RunManager::open(
        &config.runs_dir,
        vec![BackendRegistration {
            kind: descriptor.kind,
            capabilities: backend.capabilities(),
        }],
    )?;
    Ok(Service {
        manager,
        configuration: service.configuration.clone(),
        executable: service.executable.clone(),
    })
}

/// Where to obtain consent for uploading a local repository.
pub enum WorkspaceConsent<'a> {
    Preview,
    Binding(&'a str),
    Prompt(fn(&Value) -> Result<()>),
}

pub async fn start(
    service: &Service,
    config: &Configuration,
    mut request: StartRequest,
    consent: WorkspaceConsent<'_>,
) -> Result<Value> {
    let service = admitted_service(service, config, &request).await?;
    let CodeSource::LocalRepository { path } = &request.code_source else {
        if matches!(consent, WorkspaceConsent::Binding(_)) {
            return Err("--confirm-workspace requires a local repository".into());
        }
        return Ok(serde_json::to_value(service.start_run(request)?)?);
    };
    if request.config.budget != request.approval.budget {
        return Err(RunError::new(
            RunErrorCode::BudgetApprovalMismatch,
            "budget approval does not match requested limits",
        )
        .into());
    }
    let path = std::path::absolute(path)?;
    request.code_source = CodeSource::LocalRepository { path: path.clone() };
    let backend = service.manager.workspace_backend(&request)?;
    request.config.backend = BackendSelection::Explicit(backend);

    // An exact retry of an already accepted request does not authorize another
    // upload. The claimed worker still verifies the live target before starting.
    if let Some(existing) = service.manager.find_start(&request.start_key)? {
        let previous = service.manager.request(&existing.run_id)?;
        let approved = match consent {
            WorkspaceConsent::Binding(token) => {
                let approval = previous
                    .approval
                    .workspace
                    .as_ref()
                    .filter(|approval| approval.manifest_ref == token);
                if request.approval.workspace.is_none() {
                    request.approval.workspace = approval.cloned();
                }
                approval.is_some()
            }
            _ => request.approval.workspace.is_some(),
        };
        if approved && previous == request {
            return Ok(serde_json::to_value(service.spawn_accepted(existing)?)?);
        }
    }

    let approval = match workspace::admit(config, &request, &path, backend, consent)? {
        workspace::Admission::Preview(preview) => return Ok(preview),
        workspace::Admission::Confirmed(approval) => approval,
    };
    request.approval.workspace = Some(approval);
    Ok(serde_json::to_value(service.start_run(request)?)?)
}

/// Claim execution before opening the real backend or resolving credentials.
pub async fn run_worker(manager: &RunManager, config: &Configuration, run_id: &str) -> Result<()> {
    let selected = manager
        .result_run(ResultRequest {
            run_id: run_id.into(),
        })?
        .run
        .backend;
    let directory = manager.run_directory(run_id)?;
    let _lock = if selected == Some(BackendKind::E2b) {
        Some(lock_backend(&directory)?)
    } else {
        None
    };
    let Some(request) = manager.try_claim(run_id)? else {
        return Ok(());
    };
    if crate::worker::settle_zero_cost_budget(manager, run_id, &request)? {
        return Ok(());
    }
    let initialized = async {
        let upload = workspace::worker_upload(config, &request)?;
        let provider = open_run_backend(
            manager,
            config,
            run_id,
            selected,
            &request,
            true,
            upload.as_ref(),
        )
        .await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
            provider,
            upload.map(|upload| upload.root),
        ))
    }
    .await;
    let (provider, root) = match initialized {
        Ok(initialized) => initialized,
        Err(error) => {
            let code = if error
                .downcast_ref::<RunError>()
                .is_some_and(|error| error.code == RunErrorCode::WorkspaceApprovalMismatch)
            {
                "workspace_approval_mismatch"
            } else {
                "execution_failed"
            };
            let message = crate::worker::redact_diagnostic(error.to_string(), config);
            let message: String = message.chars().take(2048).collect();
            // Approval and assembly run before this worker opens any environment.
            manager.fail_initialization(
                run_id,
                code,
                format!("backend initialization failed: {message}"),
            )?;
            return Ok(());
        }
    };
    crate::worker::execute_claimed(manager, config, provider, run_id, request, root).await
}

/// Settle recorded usage under the run lock after its worker has disappeared.
pub async fn reconcile_usage(
    manager: &RunManager,
    config: &Configuration,
    run_id: &str,
) -> Result<Usage> {
    let summary = manager
        .result_run(ResultRequest {
            run_id: run_id.into(),
        })?
        .run;
    if summary.status != RunStatus::Interrupted {
        return Err("usage reconciliation requires an interrupted run".into());
    }
    let _lock = lock_backend(&manager.run_directory(run_id)?)?;
    let request = manager.request(run_id)?;
    let provider = open_run_backend(
        manager,
        config,
        run_id,
        summary.backend,
        &request,
        false,
        None,
    )
    .await?;
    crate::worker::reconcile_interrupted_usage(manager, config, provider, run_id).await
}

fn lock_backend(directory: &Path) -> Result<orchestration_backend_own::RunLock> {
    Ok(orchestration_backend_own::lock_run(directory)?
        .ok_or("run is locked by its worker or recovery process")?)
}

async fn open_run_backend(
    manager: &RunManager,
    config: &Configuration,
    run_id: &str,
    selected: Option<BackendKind>,
    request: &StartRequest,
    execute: bool,
    workspace_upload: Option<&workspace::Upload>,
) -> Result<Arc<dyn ExecutionBackend>> {
    let selected = selected.ok_or("run has no selected backend")?;
    let descriptor = config
        .backends
        .iter()
        .find(|backend| backend.kind == selected)
        .ok_or("recorded backend is no longer configured")?;
    let directory = manager.run_directory(run_id)?;
    let seed = if execute {
        manager
            .hosted_root(run_id)?
            .as_ref()
            .map(|handoff| handoff.borrow_seed(request, descriptor))
            .transpose()?
    } else {
        None
    };
    assembly::assemble(
        descriptor,
        config,
        &directory,
        CallContext {
            plugin_id: request.config.algorithm.namespace.clone(),
            run_id: run_id.into(),
            timeout_ms: 1000,
        },
        request.config.network_policy,
        execute,
        seed,
        workspace_upload,
    )
    .await
}
