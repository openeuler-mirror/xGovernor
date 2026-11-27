use std::io::{self, IsTerminal, Write};

use async_trait::async_trait;
use orchestration_contract::{execution::CallContext, run::*};
use orchestration_mcp::RunClient;
use orchestration_run_manager::{
    config::{configured_backend, BackendRegistration, Configuration},
    service::Service,
    Result, RunManager,
};
use serde_json::{json, Value};

async fn admitted_service(
    service: &Service,
    config: &Configuration,
    request: &StartRequest,
) -> Result<Service> {
    let descriptor = configured_backend(config, &request.config.backend)?;
    let probe = tempfile::tempdir()?;
    let backend = crate::assembly::assemble(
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

async fn start(
    service: &Service,
    config: &Configuration,
    mut request: StartRequest,
    explicit: Option<String>,
    interactive: bool,
) -> Result<Value> {
    let service = admitted_service(service, config, &request).await?;
    let CodeSource::LocalRepository { path } = &request.code_source else {
        if explicit.is_some() {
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
    if let Some(explicit) = &explicit {
        if explicit != &approval.manifest_ref {
            return Err(mismatch().into());
        }
    }
    if request.approval.workspace.is_none() && explicit.is_none() {
        let preview = json!({
            "status": "workspace_confirmation_required",
            "message": "The selected provider will receive all included files. Path exclusions do not scan file contents for secrets.",
            "manifest": package.manifest(),
            "workspace_approval": approval,
        });
        if !interactive {
            return Ok(preview);
        }
        eprintln!("{}", serde_json::to_string_pretty(&preview)?);
        eprint!("Upload this workspace and start the run? Type yes to confirm: ");
        io::stderr().flush()?;
        let mut reply = String::new();
        io::stdin().read_line(&mut reply)?;
        if reply.trim() != "yes" {
            return Err("workspace upload declined".into());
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

pub async fn run(
    service: &Service,
    config: &Configuration,
    request: StartRequest,
    confirmation: Option<String>,
) -> Result<Value> {
    start(
        service,
        config,
        request,
        confirmation,
        io::stdin().is_terminal(),
    )
    .await
}

pub struct McpEntry {
    pub service: Service,
    pub config: Configuration,
}

#[async_trait]
impl RunClient for McpEntry {
    async fn start(&self, request: StartRequest) -> std::result::Result<StartResponse, String> {
        let service = admitted_service(&self.service, &self.config, &request)
            .await
            .map_err(render_error)?;
        service.start(request).await
    }

    async fn start_entry(&self, request: StartRequest) -> std::result::Result<Value, String> {
        start(&self.service, &self.config, request, None, false)
            .await
            .map_err(render_error)
    }

    async fn status(&self, request: StatusRequest) -> std::result::Result<StatusResponse, String> {
        self.service.status(request).await
    }

    async fn cancel(&self, request: CancelRequest) -> std::result::Result<CancelResponse, String> {
        self.service.cancel(request).await
    }

    async fn result(&self, request: ResultRequest) -> std::result::Result<ResultResponse, String> {
        self.service.result(request).await
    }

    async fn list(&self, request: ListRequest) -> std::result::Result<ListResponse, String> {
        self.service.list(request).await
    }
}

fn render_error(error: Box<dyn std::error::Error + Send + Sync>) -> String {
    error
        .downcast_ref::<RunError>()
        .map_or_else(|| error.to_string(), RunError::json)
}
