use std::io::{self, IsTerminal, Write};

use async_trait::async_trait;
use orchestration_contract::run::*;
use orchestration_mcp::RunClient;
use orchestration_run_manager::{
    config::Configuration,
    entry::{command::Command, confirmation_view, public_error, start},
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
) -> Result<(Value, bool)> {
    if command.action.is_some() {
        return Ok((command.query(entry).await?, false));
    }
    let (request, token) = command.request(&entry.config, hint)?;
    let auto = orchestration_mcp::query::auto_follow(&request.config.algorithm.namespace);
    let mut response = start(
        &entry.service,
        &entry.config,
        request.clone(),
        token.as_deref(),
    )
    .await?;
    if prompt && io::stdin().is_terminal() && response["status"] == "confirmation_required" {
        let preview = confirmation_view(&response, &entry.config, &request.config.backend);
        if concise && preview.get("workspace").is_none() {
            confirm(&crate::output::preview(&preview))?;
        } else {
            confirm(&serde_json::to_string_pretty(&preview)?)?;
        }
        response = start(
            &entry.service,
            &entry.config,
            request,
            response["confirm_token"].as_str(),
        )
        .await?;
    }
    Ok((response, auto))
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
    use orchestration_run_manager::entry::command::confirmation;
    use serde_json::json;

    #[test]
    fn model_selection_is_part_of_the_confirmed_run_and_not_an_algorithm_parameter() {
        let config =
            serde_json::from_value(json!({"runs_dir":"runs","algorithms_dir":"algorithms"}))
                .unwrap();
        let model = json!({"providerID":"one","id":"family/alpha","variant":"high"});
        let request = |selection| {
            Command::parse("--algorithm mcts fix", false)
                .unwrap()
                .with_fields(
                    serde_json::from_value(json!({
                        "start_key":"same-key",
                        "config":{"opencode_model":selection}
                    }))
                    .unwrap(),
                )
                .unwrap()
                .request(&config, None)
        };
        let (run, _) = request(model.clone()).unwrap();
        let wire = json!(run);
        assert_eq!(wire["config"]["opencode_model"], model);
        assert!(wire["config"]["algorithm"]["parameters"]
            .get("opencode_model")
            .is_none());
        let restored: StartRequest = serde_json::from_value(wire).unwrap();
        assert_eq!(restored, run);
        let (other, _) = request(json!({"providerID":"two","id":"beta"})).unwrap();
        assert_ne!(
            confirmation(&run, None, None)["confirm_token"],
            confirmation(&other, None, None)["confirm_token"]
        );
        assert!(request(json!({"providerID":"--help","id":"beta"})).is_err());
        assert!(request(json!({"providerID":"*","id":"beta"})).is_err());
        assert!(serde_json::from_value::<OpenCodeModel>(
            json!({"providerID":"one","id":"alpha","apiKey":"secret"})
        )
        .is_err());
    }

    #[test]
    fn confirmation_redacts_secrets_and_omits_token() {
        let config = serde_json::from_value(json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms",
        }))
        .unwrap();
        let (request, _) = Command::parse("repair --task generic --ref fixture", false)
            .unwrap()
            .request(&config, None)
            .unwrap();
        let mut preview = confirmation(&request, None, None);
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

pub struct McpEntry {
    pub service: Service,
    pub config: Configuration,
}

#[async_trait]
impl RunClient for McpEntry {
    fn default_algorithm(&self) -> &str {
        self.config.default_algorithm()
    }
    fn installed_algorithms(&self) -> Vec<String> {
        orchestration_run_manager::config::installed_algorithms(&self.config).unwrap_or_default()
    }
    fn local_runs_dir(&self) -> Option<&std::path::Path> {
        Some(&self.config.runs_dir)
    }
    async fn command(
        &self,
        text: &str,
        fields: serde_json::Map<String, Value>,
    ) -> std::result::Result<Value, String> {
        command(
            self,
            Command::parse(text, false)
                .and_then(|cmd| cmd.with_fields(fields))
                .map_err(public_error)?,
            None,
            false,
            false,
        )
        .await
        .map(|(response, _)| response)
        .map_err(public_error)
    }

    async fn status(
        &self,
        request: StatusRequest,
    ) -> std::result::Result<orchestration_mcp::query::StatusPage, String> {
        self.service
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

#[tokio::test]
async fn tools_list_reflects_the_deployment_and_discovered_capabilities() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let config = serde_json::from_value(serde_json::json!({
        "runs_dir": root.join("runs"), "algorithms_dir": root, "algorithm":"bon"
    }))?;
    for name in ["bon", "mcts"] {
        std::fs::create_dir(root.join(name))?;
        std::fs::write(root.join(name).join("__main__.py"), "")?;
    }
    let service = Service {
        manager: orchestration_run_manager::RunManager::open(&root.join("runs"), vec![])?,
        configuration: root.join("config.json"),
        executable: root.join("xg-go"),
    };
    let result = orchestration_mcp::McpServer::new(McpEntry { service, config })
        .handle(serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        .await
        .unwrap();
    let tool = result["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "xg_go_command")
        .unwrap();
    let description = tool["description"].as_str().unwrap();
    assert!(description.contains("Default algorithm: bon"));
    assert!(description.contains("preset=false") && description.contains("preset=true"));
    assert!(tool["inputSchema"]["properties"].get("algorithm").is_none());
    Ok(())
}
