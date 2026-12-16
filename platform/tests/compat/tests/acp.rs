#![cfg(target_os = "linux")]

use platform_agent_acp::{AcpAgent, AcpRuntime};
use platform_contracts_agent::*;
use platform_execution::{submit_turn, TurnGate};
use platform_sandbox::local::local_backend;
use serde_json::json;
use std::{fs, path::Path, process::Stdio};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

struct NativeAgent<'a> {
    executable: &'a str,
    home: &'a Path,
    endpoint: String,
    xiaoo: bool,
}

impl AcpAgent for NativeAgent<'_> {
    fn kind(&self) -> &str {
        if self.xiaoo {
            "xiaoo"
        } else {
            "opencode"
        }
    }

    fn command(&self, cwd: &Path, _: &str) -> Result<Command, RuntimeError> {
        let mut command = Command::new(self.executable);
        command.current_dir(cwd).env("HOME", self.home);
        if self.xiaoo {
            let config = self.home.join("acp.toml");
            fs::write(
                &config,
                format!(
                    r#"default_model = "fixture"
[models.fixture]
provider = "openai"
model = "fixture-model"
api_base = "{}/chat/completions"
api_key_env = "FIXTURE_KEY"
[delegation]
permission = "ask"
exclusive_writer = true
"#,
                    self.endpoint
                ),
            )
            .unwrap();
            command
                .env("FIXTURE_KEY", "fixture-key")
                .arg("acp")
                .arg("--config")
                .arg(config);
        } else {
            let config = self.home.join("opencode.json");
            fs::write(&config, json!({"update":"disable","model":"fixture/fixture-model",
                "providers":{"fixture":{"name":"Fixture","package":"aisdk:@ai-sdk/openai-compatible",
                    "settings":{"apiKey":"fixture-key","baseURL":self.endpoint},
                    "models":{"fixture-model":{"name":"Fixture","capabilities":{"tools":true,
                        "input":["text"],"output":["text"]},"limit":{"context":100000,"output":10000}}}}}
            }).to_string()).unwrap();
            command
                .env("OPENCODE_CONFIG", config)
                .env("OPENCODE_FLAGS", "-all");
        }
        Ok(command)
    }
}

#[tokio::test]
#[ignore = "requires OpenCode ACP shell, xiaoO and Python 3"]
async fn native_agents_delegate_workspace_tools() {
    let mut model = Command::new("python3")
        .args(["-c", include_str!("fixtures/acp_model.py")])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let port = BufReader::new(model.stdout.take().unwrap())
        .lines()
        .next_line()
        .await
        .unwrap()
        .unwrap();
    for (variable, xiaoo) in [("COMPAT_OPENCODE_ACP", false), ("COMPAT_XIAOO_ACP", true)] {
        let executable = std::env::var(variable).unwrap();
        let home = tempfile::tempdir().unwrap();
        let workspace = home.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        fs::write(workspace.join("alpha.txt"), "source marker").unwrap();
        let runtime = AcpRuntime::new(NativeAgent {
            executable: &executable,
            home: home.path(),
            endpoint: format!("http://127.0.0.1:{port}/v1"),
            xiaoo,
        });
        let start = serde_json::from_value(json!({
            "runtime_id":"branch","conversation_id":"branch","sender_id":"fixture",
            "workspace":{"workspace_id":"branch","root":workspace,"access":"read_write"}
        }))
        .unwrap();
        let backend = local_backend(workspace.clone(), None, None, None).unwrap();
        runtime
            .start(
                start,
                RuntimeExecutionContext {
                    operation_backend: backend,
                    network_policy: AgentNetworkPolicy::Offline,
                },
            )
            .await
            .unwrap();
        let gate = TurnGate::default();
        let mut events = submit_turn(
            &gate,
            &runtime,
            serde_json::from_value(json!({
                "runtime_id":"branch","turn_id":"turn","text":"Exercise workspace tools"
            }))
            .unwrap(),
        )
        .await
        .ok()
        .unwrap();
        let outcome = loop {
            match events.recv().await.unwrap() {
                RuntimeEvent::Completed { outcome, .. } => break outcome,
                terminal if terminal.is_terminal() => panic!("{variable}: {terminal:?}"),
                _ => {}
            }
        };
        runtime.stop("branch").await.unwrap();
        assert_eq!(outcome, RuntimeTurnOutcome::Complete);
        assert_eq!(fs::read(workspace.join("alpha.txt")).unwrap(), b"written");
        assert_eq!(fs::read(workspace.join("shell.txt")).unwrap(), b"written");
    }
}
