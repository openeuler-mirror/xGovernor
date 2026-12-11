use std::io::{self, IsTerminal, Write};

use async_trait::async_trait;
use orchestration_contract::run::*;
use orchestration_mcp::RunClient;
use orchestration_run_manager::{
    config::Configuration,
    entry::{
        command::{start_command, Command, CommandSource},
        confirmation_view, public_error, start, WorkspaceConsent,
    },
    service::Service,
    Result,
};
use serde_json::Value;

pub async fn command(
    entry: &McpEntry,
    command: Command,
    hint: Option<&str>,
    prompt: bool,
    concise: bool,
) -> Result<Value> {
    if !command.verb.is_empty() {
        return command.query(entry, None).await;
    }
    let (request, token) = command.request(&entry.config, CommandSource::Local, hint)?;
    let response = start_command(
        &entry.service,
        &entry.config,
        request.clone(),
        token.as_deref(),
    )
    .await?;
    if prompt && io::stdin().is_terminal() && response["status"] == "confirmation_required" {
        let preview = confirmation_view(&response, &entry.config, &request.config.backend);
        if concise {
            confirm(&crate::output::preview(&preview))?;
        } else {
            confirm_workspace(&preview)?;
        }
        return start_command(
            &entry.service,
            &entry.config,
            request,
            response["confirm_token"].as_str(),
        )
        .await;
    }
    Ok(response)
}

fn confirm_workspace(preview: &Value) -> Result<()> {
    confirm(&serde_json::to_string_pretty(preview)?)
}

fn confirm(text: &str) -> Result<()> {
    eprintln!("{text}");
    eprint!("Start this run? Type yes to confirm: ");
    io::stderr().flush()?;
    let mut reply = String::new();
    io::stdin().read_line(&mut reply)?;
    if reply.trim() != "yes" {
        return Err("run confirmation declined".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestration_run_manager::entry::command::{confirmation, CommandSource};
    use serde_json::json;

    #[test]
    fn confirmation_redacts_secrets_and_omits_token() {
        let config = serde_json::from_value(json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms",
        }))
        .unwrap();
        let (request, _) = Command::parse("repair --task generic --ref fixture", false)
            .unwrap()
            .request(&config, CommandSource::Local, None)
            .unwrap();
        let mut preview = confirmation(&request, None);
        preview["goal"] = json!("repair db_password=fictional-preview");
        let text = serde_json::to_string_pretty(&confirmation_view(
            &preview,
            &config,
            &request.config.backend,
        ))
        .unwrap();
        assert!(!text.contains(preview["confirm_token"].as_str().unwrap()));
        assert!(!text.contains("fictional-preview"));
    }
}

pub async fn run(
    service: &Service,
    config: &Configuration,
    request: StartRequest,
    confirmation: Option<String>,
    concise: bool,
) -> Result<Value> {
    if concise
        && confirmation.is_none()
        && io::stdin().is_terminal()
        && matches!(request.code_source, CodeSource::LocalRepository { .. })
    {
        let mut preview =
            start(service, config, request.clone(), WorkspaceConsent::Preview).await?;
        if let Some(binding) = preview["confirm_token"]
            .as_str()
            .or_else(|| preview["workspace_approval"]["manifest_ref"].as_str())
        {
            let binding = binding.to_owned();
            preview["goal"] = request.goal.clone().into();
            preview["algorithm"] = request.config.algorithm.namespace.clone().into();
            preview["parameters"] = serde_json::to_value(&request.config.algorithm.parameters)?;
            let view = confirmation_view(&preview, config, &request.config.backend);
            confirm(&crate::output::preview(&view))?;
            return start(
                service,
                config,
                request,
                WorkspaceConsent::Binding(&binding),
            )
            .await;
        }
        return Ok(preview);
    }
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
    fn normalize_start(
        &self,
        request: serde_json::Value,
        algorithm: Option<&str>,
        parameters: Option<serde_json::Map<String, serde_json::Value>>,
    ) -> std::result::Result<StartRequest, RunError> {
        orchestration_run_manager::entry::normalize_start_request(
            request,
            algorithm,
            parameters,
            Some(&self.config),
        )
    }

    async fn start_entry(&self, request: StartRequest) -> std::result::Result<Value, String> {
        start(
            &self.service,
            &self.config,
            request,
            WorkspaceConsent::Preview,
        )
        .await
        .map_err(public_error)
    }

    async fn command(&self, text: &str) -> std::result::Result<Value, String> {
        command(
            self,
            Command::parse(text, false).map_err(public_error)?,
            None,
            false,
            false,
        )
        .await
        .map_err(public_error)
    }

    async fn status(&self, request: StatusRequest) -> std::result::Result<StatusResponse, String> {
        self.service
            .manager
            .status_run(request)
            .map_err(public_error)
    }

    async fn follow_checkpoint(
        &self,
        run: &str,
        after: u64,
        layout: &orchestration_mcp::display::Settings,
    ) -> std::result::Result<Option<orchestration_mcp::follow::Follow>, String> {
        self.service
            .manager
            .follow_checkpoint(run, after, layout)
            .map_err(public_error)
    }
    async fn cancel(&self, request: CancelRequest) -> std::result::Result<CancelResponse, String> {
        self.service
            .manager
            .cancel_with_config(request, &self.config)
            .map_err(public_error)
    }

    async fn result(&self, request: ResultRequest) -> std::result::Result<ResultResponse, String> {
        self.service
            .manager
            .result_run(request)
            .map_err(public_error)
    }

    async fn list(&self, request: ListRequest) -> std::result::Result<ListResponse, String> {
        self.service
            .manager
            .list_runs(request)
            .map_err(public_error)
    }
}
