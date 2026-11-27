//! Shared host-side admission and worker assembly.
mod assembly;
pub(crate) mod hosted;

pub use assembly::reap;
pub use hosted::{
    resume_hosted, start_hosted, E2bSnapshotOrigin, HostedRootStatus, HostedSnapshot,
    HostedStartError,
};

use crate::{
    config::{configured_backend, BackendRegistration, Configuration},
    service::Service,
    Result, RunManager, Usage,
};
use orchestration_contract::{
    execution::{CallContext, ExecutionBackend},
    run::*,
};
use serde_json::{json, Value};
use std::{fs::File, sync::Arc};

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
    let descriptor = configured_backend(config, &request.config.backend)?;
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
    let path = path.canonicalize()?;
    let backend = service.manager.workspace_backend(&request)?;
    let package = config.prepare_local_workspace(&path, backend, request.config.network_policy)?;
    let approval = WorkspaceApproval {
        digest: package.manifest().archive_sha256.clone(),
        manifest_ref: package.binding_sha256()?,
        backend,
    };
    let mismatch = || {
        RunError::new(
            RunErrorCode::WorkspaceApprovalMismatch,
            "workspace contents or upload target changed; review and confirm the new manifest",
        )
    };

    if let Some(prior) = &request.approval.workspace {
        if prior != &approval {
            return Err(mismatch().into());
        }
    }
    if let WorkspaceConsent::Binding(explicit) = consent {
        if explicit != approval.manifest_ref {
            return Err(mismatch().into());
        }
    }
    if request.approval.workspace.is_none() && !matches!(consent, WorkspaceConsent::Binding(_)) {
        let preview = json!({
            "status": "workspace_confirmation_required",
            "message": "The selected provider will receive all included files. Path exclusions do not scan file contents for secrets.",
            "manifest": package.manifest(),
            "workspace_approval": approval,
        });
        if let WorkspaceConsent::Prompt(prompt) = consent {
            prompt(&preview)?;
        } else {
            return Ok(preview);
        }
    }
    package
        .validated_bytes(
            &orchestration_workspace_pack::Confirmation {
                binding_sha256: approval.manifest_ref.clone(),
            },
            &package.manifest().target,
        )
        .map_err(|_| mismatch())?;
    drop(package);
    request.code_source = CodeSource::LocalRepository { path };
    request.config.backend = BackendSelection::Explicit(backend);
    request.approval.workspace = Some(approval);
    Ok(serde_json::to_value(service.start_run(request)?)?)
}

/// Assemble and run the recorded backend under its exclusive worker/recovery lock.
pub async fn run_worker(manager: &RunManager, config: &Configuration, run_id: &str) -> Result<()> {
    let (provider, _lock) =
        open_run_backend(manager, config, run_id, RunOperation::Execute).await?;
    crate::worker::execute(manager, config, provider, run_id).await
}

/// Settle recorded usage under the run lock after its worker has disappeared.
pub async fn reconcile_usage(
    manager: &RunManager,
    config: &Configuration,
    run_id: &str,
) -> Result<Usage> {
    let (provider, _lock) =
        open_run_backend(manager, config, run_id, RunOperation::ReconcileUsage).await?;
    crate::worker::reconcile_interrupted_usage(manager, config, provider, run_id).await
}

enum RunOperation {
    Execute,
    ReconcileUsage,
}

async fn open_run_backend(
    manager: &RunManager,
    config: &Configuration,
    run_id: &str,
    operation: RunOperation,
) -> Result<(Arc<dyn ExecutionBackend>, Option<File>)> {
    let summary = manager
        .result_run(ResultRequest {
            run_id: run_id.into(),
        })?
        .run;
    let execute = matches!(operation, RunOperation::Execute);
    if !execute && summary.status != RunStatus::Interrupted {
        return Err("usage reconciliation requires an interrupted run".into());
    }
    let selected = summary.backend.ok_or("run has no selected backend")?;
    let descriptor = config
        .backends
        .iter()
        .find(|backend| backend.kind == selected)
        .ok_or("recorded backend is no longer configured")?;
    let request = manager.request(run_id)?;
    let directory = manager.run_directory(run_id)?;
    let execution_lock = if selected == BackendKind::E2b || !execute {
        Some(
            orchestration_backend_own::lock_run(&directory)?
                .ok_or("run is locked by its worker or recovery process")?,
        )
    } else {
        None
    };
    let seed = if execute {
        manager
            .hosted_root(run_id)?
            .as_ref()
            .map(|handoff| handoff.borrow_seed(&request, descriptor))
            .transpose()?
    } else {
        None
    };
    let provider = assembly::assemble(
        descriptor,
        config,
        &directory,
        CallContext {
            plugin_id: request.config.algorithm.namespace,
            run_id: run_id.into(),
            timeout_ms: 1000,
        },
        request.config.network_policy,
        execute,
        seed,
    )
    .await?;
    Ok((provider, execution_lock))
}
