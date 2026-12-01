use std::io::{self, IsTerminal, Write};

use async_trait::async_trait;
use orchestration_contract::run::*;
use orchestration_mcp::RunClient;
use orchestration_run_manager::{
    config::Configuration,
    entry::{admitted_service, start, WorkspaceConsent},
    service::Service,
    Result,
};
use serde_json::Value;

fn confirm_workspace(preview: &Value) -> Result<()> {
    eprintln!("{}", serde_json::to_string_pretty(preview)?);
    eprint!("Upload this workspace and start the run? Type yes to confirm: ");
    io::stderr().flush()?;
    let mut reply = String::new();
    io::stdin().read_line(&mut reply)?;
    if reply.trim() != "yes" {
        return Err("workspace upload declined".into());
    }
    Ok(())
}

pub async fn run(
    service: &Service,
    config: &Configuration,
    request: StartRequest,
    confirmation: Option<String>,
) -> Result<Value> {
    let consent = if let Some(binding) = confirmation.as_deref() {
        WorkspaceConsent::Binding(binding)
    } else if io::stdin().is_terminal() {
        WorkspaceConsent::Prompt(confirm_workspace)
    } else {
        WorkspaceConsent::Preview
    };
    start(service, config, request, consent).await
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
        start(
            &self.service,
            &self.config,
            request,
            WorkspaceConsent::Preview,
        )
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
