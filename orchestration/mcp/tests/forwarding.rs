use async_trait::async_trait;
use orchestration_contract::{
    execution::{Isolation, NetworkPolicy},
    run::*,
};
use orchestration_mcp::{McpServer, RunAction, RunClient};
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::Mutex;
use tokio::io::BufReader;

struct LocalClient {
    calls: Mutex<Vec<(RunAction, Value)>>,
    response: Result<Reply, String>,
    request_fixture: Option<(Value, [Value; 2])>,
}

#[derive(Clone, Serialize)]
#[serde(untagged)]
enum Reply {
    Start(StartResponse),
    Status(StatusResponse),
    Cancel(CancelResponse),
    Result(ResultResponse),
    List(ListResponse),
}

#[async_trait]
impl RunClient for &LocalClient {
    fn normalize_start(
        &self,
        request: Value,
        algorithm: Option<&str>,
        parameters: Option<serde_json::Map<String, Value>>,
    ) -> Result<StartRequest, RunError> {
        assert!(algorithm.is_none() && parameters.is_none());
        let (normalized, accepted) = self.request_fixture.as_ref().unwrap();
        if !accepted.contains(&request) {
            let mut rejected = normalized.clone();
            rejected["algorithm"] = json!("other");
            assert_eq!(request, rejected);
            return Err(RunError::new(
                RunErrorCode::InvalidRequest,
                "algorithm conflicts with config.algorithm.namespace",
            ));
        }
        serde_json::from_value(normalized.clone())
            .map_err(|_| RunError::new(RunErrorCode::InvalidRequest, "bad fixture"))
    }

    async fn start_entry(&self, request: StartRequest) -> Result<Value, String> {
        self.calls
            .lock()
            .unwrap()
            .push((RunAction::Start, json!(request)));
        match self.response.clone()? {
            Reply::Start(response) => Ok(json!(response)),
            _ => panic!("unexpected action"),
        }
    }
    async fn status(&self, request: StatusRequest) -> Result<StatusResponse, String> {
        self.calls
            .lock()
            .unwrap()
            .push((RunAction::Status, json!(request)));
        match self.response.clone()? {
            Reply::Status(response) => Ok(response),
            _ => panic!("unexpected action"),
        }
    }
    async fn cancel(&self, request: CancelRequest) -> Result<CancelResponse, String> {
        self.calls
            .lock()
            .unwrap()
            .push((RunAction::Cancel, json!(request)));
        match self.response.clone()? {
            Reply::Cancel(response) => Ok(response),
            _ => panic!("unexpected action"),
        }
    }
    async fn result(&self, request: ResultRequest) -> Result<ResultResponse, String> {
        self.calls
            .lock()
            .unwrap()
            .push((RunAction::Result, json!(request)));
        match self.response.clone()? {
            Reply::Result(response) => Ok(response),
            _ => panic!("unexpected action"),
        }
    }
    async fn list(&self, request: ListRequest) -> Result<ListResponse, String> {
        self.calls
            .lock()
            .unwrap()
            .push((RunAction::List, json!(request)));
        match self.response.clone()? {
            Reply::List(response) => Ok(response),
            _ => panic!("unexpected action"),
        }
    }
}

async fn forward(action: RunAction, name: &str, arguments: impl Serialize, reply: Reply) {
    let arguments = json!(arguments);
    let mut wire = arguments.clone();
    if action == RunAction::Start {
        wire["config"].as_object_mut().unwrap().remove("algorithm");
        wire["algorithm"] = json!("mcts");
        wire["algorithm_parameters"] = json!({"branching": 1});
    }
    let mut default_wire = wire.clone();
    let fields = default_wire.as_object_mut().unwrap();
    fields.remove("algorithm");
    fields.remove("algorithm_parameters");
    let expected_reply = json!(reply);
    let client = LocalClient {
        calls: Mutex::new(Vec::new()),
        response: Ok(reply),
        request_fixture: Some((arguments.clone(), [wire.clone(), default_wire.clone()])),
    };
    let server = McpServer::new(&client);
    let mut messages = vec![json!({"jsonrpc":"2.0", "id":7, "method":"tools/call",
        "params":{"name":name, "arguments":wire}})];
    if action == RunAction::Start {
        messages.insert(
            0,
            json!({"jsonrpc":"2.0", "id":1, "method":"initialize",
            "params":{"protocolVersion":"2024-11-05", "capabilities":{},
            "clientInfo":{"name":"entry", "version":"1"}}}),
        );
        messages.insert(
            1,
            json!({"jsonrpc":"2.0", "method":"notifications/initialized"}),
        );
        messages.insert(2, json!({"jsonrpc":"2.0", "id":2, "method":"tools/list"}));
    }
    let input = messages
        .iter()
        .map(|v| format!("{v}\n"))
        .collect::<String>();
    let mut output = Vec::new();
    server
        .serve(BufReader::new(input.as_bytes()), &mut output)
        .await
        .unwrap();
    let responses: Vec<Value> = String::from_utf8(output)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    if action == RunAction::Start {
        assert_eq!(responses.len(), 3);
        assert_eq!(responses[0]["result"]["protocolVersion"], "2024-11-05");
        assert_eq!(responses[0]["result"]["serverInfo"]["name"], "xg-go");
        let names: Vec<_> = responses[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "run_start",
                "xg_go_command",
                "run_status",
                "run_cancel",
                "run_result",
                "run_list"
            ]
        );
        let mut conflicting = arguments.clone();
        conflicting["algorithm"] = json!("other");
        let rejection = server
            .handle(json!({"jsonrpc":"2.0", "id":3, "method":"tools/call",
                "params":{"name":name, "arguments":conflicting}}))
            .await
            .unwrap();
        assert_eq!(
            rejection["error"]["message"],
            "algorithm conflicts with config.algorithm.namespace"
        );
    }
    let response = responses.last().unwrap();
    assert_eq!(response["id"], 7);
    assert_eq!(
        response["result"]["structuredContent"]["result"],
        expected_reply
    );
    assert_eq!(response["result"]["isError"], false);
    assert_eq!(*client.calls.lock().unwrap(), vec![(action, arguments)]);

    if action == RunAction::Start {
        let response = server
            .handle(json!({"jsonrpc":"2.0", "id":8, "method":"tools/call",
                "params":{"name":name, "arguments":default_wire}}))
            .await
            .unwrap();
        assert_eq!(
            response["result"]["structuredContent"]["result"],
            expected_reply
        );
        assert_eq!(
            client.calls.lock().unwrap()[1].1["config"]["algorithm"]["namespace"],
            "mcts"
        );
    }
}

fn summary(status: RunStatus) -> RunSummary {
    RunSummary {
        run_id: "run-1".into(),
        status,
        summary: "Selected candidate".into(),
        backend: Some(BackendKind::E2b),
        cleanup: CleanupStatus::Pending,
        source_session: None,
    }
}

#[tokio::test]
async fn start_forwards_acceptance_without_running_the_task() {
    let budget = BudgetLimits {
        max_tokens: Some(20000),
        max_time_ms: Some(60000),
        max_cost_microunits: None,
    };
    forward(
        RunAction::Start,
        "run_start",
        StartRequest {
            start_key: "stable-key".into(),
            goal: "Fix the task".into(),
            content: "Task description".into(),
            code_source: CodeSource::Task {
                task: "swe_bench".into(),
                reference: "example".into(),
            },
            config: RunConfig {
                budget: budget.clone(),
                network_policy: NetworkPolicy::Offline,
                backend: BackendSelection::Explicit(BackendKind::E2b),
                requirements: ExecutionRequirements {
                    can_reset_history: false,
                    capabilities: Default::default(),
                    isolation: Isolation::Sandbox,
                    joint_snapshots: true,
                    independent_branches: true,
                },
                algorithm: AlgorithmConfig {
                    namespace: "mcts".into(),
                    version: "1".into(),
                    schema: "urn:xgovernor:mcts:run-config:1".into(),
                    parameters: [
                        ("max_iters".into(), json!(1)),
                        ("branching".into(), json!(1)),
                        ("max_concurrent".into(), json!(1)),
                        (
                            "task".into(),
                            json!({"mode":"sweverified","arguments":{"instance_id":"example"}}),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                },
            },
            approval: StartApproval {
                budget: budget.clone(),
                workspace: None,
            },
            source_session: None,
        },
        Reply::Start(StartResponse {
            budget,
            run_id: "run-1".into(),
            status: RunStatus::Accepted,
        }),
    )
    .await;
}

#[tokio::test]
async fn status_forwards_cursor_and_application_failure() {
    forward(
        RunAction::Status,
        "run_status",
        StatusRequest {
            run_id: "run-1".into(),
            after_sequence: 4,
            limit: 10,
        },
        Reply::Status(StatusResponse {
            patch_view: PatchView::Unregistered,
            run: summary(RunStatus::Running),
            events: vec![],
            next_sequence: 4,
            has_more: false,
        }),
    )
    .await;
    let client = LocalClient {
        calls: Mutex::new(Vec::new()),
        request_fixture: None,
        response: Err("Run not found".into()),
    };
    let server = McpServer::new(&client);
    let response = server
        .handle(json!({"jsonrpc":"2.0", "id":1, "method":"tools/call",
        "params":{"name":"run_status", "arguments":StatusRequest {
            run_id: "missing".into(), after_sequence: 0, limit: 10
        }}}))
        .await
        .unwrap();
    assert_eq!(response["result"]["isError"], true);
    assert_eq!(response["result"]["content"][0]["text"], "Run not found");
}

#[tokio::test]
async fn cancel_preserves_pending_confirmation() {
    forward(
        RunAction::Cancel,
        "run_cancel",
        CancelRequest {
            run_id: "run-1".into(),
            reason: "User requested stop".into(),
        },
        Reply::Cancel(CancelResponse {
            run_id: "run-1".into(),
            status: RunStatus::Cancelling,
            effective: false,
            cleanup: CleanupStatus::Pending,
        }),
    )
    .await;
}

#[tokio::test]
async fn result_preserves_summary_and_artifact_references() {
    forward(
        RunAction::Result,
        "run_result",
        ResultRequest {
            run_id: "run-1".into(),
        },
        Reply::Result(ResultResponse {
            patch_view: PatchView::Unregistered,
            run: summary(RunStatus::Completed),
            failure: None,
            result: Some(RunResult {
                summary: "Selected candidate".into(),
                answer: "Patch ready".into(),
                stop_reason: "completed".into(),
                selected_candidate_id: Some("candidate-1".into()),
                artifacts: vec![ArtifactRef {
                    artifact_id: "patch".into(),
                    kind: "patch".into(),
                    media_type: "text/x-diff".into(),
                    expires_at: None,
                }],
                continuation: None,
                limitations: vec![],
            }),
        }),
    )
    .await;
}

#[tokio::test]
async fn list_preserves_filters_and_pagination() {
    forward(
        RunAction::List,
        "run_list",
        ListRequest {
            source_session_id: Some("session-1".into()),
            cursor: Some("page-2".into()),
            limit: 10,
        },
        Reply::List(ListResponse {
            runs: vec![summary(RunStatus::Running)],
            next_cursor: Some("page-3".into()),
        }),
    )
    .await;
}
