use std::io::{self, IsTerminal, Write};

use async_trait::async_trait;
use orchestration_contract::run::*;
use orchestration_mcp::RunClient;
use orchestration_run_manager::{
    config::Configuration,
    entry::{
        command::{start_command, Command, CommandSource},
        public_error, start, WorkspaceConsent,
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
        confirm_workspace(&response)?;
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

fn confirmation_text(preview: &Value) -> Result<String> {
    let mut text = serde_json::to_string_pretty(preview)?;
    if let Some(budget) = preview.get("budget") {
        for (field, label) in [("max_tokens", "Token 上限"), ("max_time_ms", "时间上限")] {
            if budget[field].is_null() {
                text.push_str(&format!("\n{label} 不限"));
            }
        }
    }
    Ok(text)
}

fn confirm_workspace(preview: &Value) -> Result<()> {
    eprintln!("{}", confirmation_text(preview)?);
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
    fn confirmation_shows_unlimited_and_explicit_limits() {
        let config = serde_json::from_value(json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms", "models":{},
        }))
        .unwrap();
        let (request, _) = Command::parse("repair --task generic --ref fixture", false)
            .unwrap()
            .request(&config, CommandSource::Local, None)
            .unwrap();
        let preview = confirmation(&request, None);
        let text = confirmation_text(&preview).unwrap();
        assert!(text.contains("Token 上限 不限"));
        assert!(text.contains("时间上限 不限"));

        let (request, _) = Command::parse(
            "repair --task generic --ref fixture --max-tokens 1200 --max-minutes 2",
            false,
        )
        .unwrap()
        .request(&config, CommandSource::Local, None)
        .unwrap();
        let text = confirmation_text(&confirmation(&request, None)).unwrap();
        assert!(
            text.contains(r#""max_tokens": 1200"#) && text.contains(r#""max_time_ms": 120000"#)
        );
        assert!(!text.contains("不限"));
    }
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

    async fn cancel(&self, request: CancelRequest) -> std::result::Result<CancelResponse, String> {
        self.service
            .manager
            .cancel_run(request)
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
