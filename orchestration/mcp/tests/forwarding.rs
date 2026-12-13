use async_trait::async_trait;
use orchestration_contract::{
    execution::{Isolation, NetworkPolicy},
    run::*,
};
use orchestration_mcp::{McpServer, RunClient};
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::BufReader;

struct LocalClient {
    polls: AtomicUsize,
    response: Result<Reply, String>,
    request_fixture: Option<Value>,
}

#[derive(Clone, Serialize)]
#[serde(untagged)]
enum Reply {
    Start(StartResponse),
    StatusAfterPolls(StatusResponse),
    FailedStatus(StatusResponse),
    Result(ResultResponse),
}

#[async_trait]
impl RunClient for &LocalClient {
    fn normalize_start(
        &self,
        _request: Value,
        _algorithm: Option<&str>,
        _parameters: Option<serde_json::Map<String, Value>>,
    ) -> Result<StartRequest, RunError> {
        serde_json::from_value(self.request_fixture.clone().unwrap())
            .map_err(|_| RunError::new(RunErrorCode::InvalidRequest, "bad fixture"))
    }

    async fn start_entry(&self, _request: StartRequest) -> Result<Value, String> {
        match self.response.clone()? {
            Reply::Start(response) => Ok(json!(response)),
            _ => panic!("unexpected action"),
        }
    }
    async fn status(&self, request: StatusRequest) -> Result<StatusResponse, String> {
        let polls = self.polls.fetch_add(1, Ordering::Relaxed) + 1;
        match self.response.clone()? {
            Reply::StatusAfterPolls(mut response) if polls <= 2 => {
                response.run.status = RunStatus::Running;
                response.events.retain(|row| {
                    row.sequence > request.after_sequence && row.sequence < response.next_sequence
                });
                response.next_sequence = response
                    .events
                    .last()
                    .map_or(request.after_sequence, |event| event.sequence);
                Ok(response)
            }
            Reply::StatusAfterPolls(mut response) | Reply::FailedStatus(mut response) => {
                if !response.events.is_empty() {
                    response
                        .events
                        .retain(|row| row.sequence > request.after_sequence);
                    response.has_more = response.events.len() > request.limit as usize;
                    response.events.truncate(request.limit as usize);
                    response.next_sequence = response
                        .events
                        .last()
                        .map_or(request.after_sequence, |row| row.sequence);
                }
                Ok(response)
            }
            _ => panic!("unexpected action"),
        }
    }
    async fn cancel(&self, _request: CancelRequest) -> Result<CancelResponse, String> {
        panic!("unexpected cancellation")
    }
    async fn result(&self, _request: ResultRequest) -> Result<ResultResponse, String> {
        match self.response.clone()? {
            Reply::Result(response) => Ok(response),
            Reply::FailedStatus(response) => Ok(ResultResponse {
                run: response.run,
                patch_view: response.patch_view,
                result: None,
                failure: Some(orchestration_contract::execution::Failure {
                    code: "execution_failed".into(),
                    message: "OpenCode has no default model configured".into(),
                }),
            }),
            _ => panic!("unexpected action"),
        }
    }
    async fn list(&self, _request: ListRequest) -> Result<ListResponse, String> {
        panic!("unexpected list")
    }
}

async fn call(
    name: &str,
    arguments: impl Serialize,
    request_fixture: Option<Value>,
    reply: Reply,
) -> Value {
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        request_fixture,
        response: Ok(reply),
    };
    let answer = McpServer::new(&client)
        .handle(json!({"jsonrpc":"2.0", "id":7, "method":"tools/call",
            "params":{"name":name, "arguments":arguments}}))
        .await
        .unwrap();
    assert_eq!(answer["result"]["isError"], false);
    answer["result"]["structuredContent"]["result"].clone()
}

fn summary(status: RunStatus) -> RunSummary {
    RunSummary {
        patch_application: None,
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
    let request = StartRequest {
        start_key: "stable-key".into(),
        goal: "Fix the task".into(),
        content: "Task description".into(),
        code_source: CodeSource::Task {
            task: "generic".into(),
            reference: "example".into(),
        },
        config: RunConfig {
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
                        json!({"mode":"generic","arguments":{"task_id":"example"}}),
                    ),
                ]
                .into_iter()
                .collect(),
            },
        },
        approval: StartApproval { workspace: None },
        source_session: None,
    };
    let mut wire = json!(request);
    wire["config"].as_object_mut().unwrap().remove("algorithm");
    wire["algorithm"] = json!("mcts");
    wire["algorithm_parameters"] = json!({"branching": 1});
    let result = call(
        "run_start",
        wire,
        Some(json!(request)),
        Reply::Start(StartResponse {
            run_id: "run-1".into(),
            status: RunStatus::Accepted,
        }),
    )
    .await;
    assert_eq!(result["run_id"], "run-1");
    assert_eq!(result["status"], "accepted");
}

#[tokio::test]
async fn result_preserves_summary_and_artifact_references() {
    let result = call(
        "run_result",
        ResultRequest {
            run_id: "run-1".into(),
        },
        None,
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
    assert_eq!(result["result"]["summary"], "Selected candidate");
    assert_eq!(result["result"]["artifacts"][0]["artifact_id"], "patch");
}

#[tokio::test]
async fn follow_rebuilds_state_and_only_prints_events_after_the_observer_cursor() {
    let events: Vec<orchestration_contract::event::RunEvent> =
        serde_json::from_str(include_str!("../../viewer/tests/follow-events.json")).unwrap();
    let page_end = events.last().unwrap().sequence;
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        request_fixture: None,
        response: Ok(Reply::FailedStatus(StatusResponse {
            patch_view: PatchView::Unregistered,
            run: summary(RunStatus::Failed),
            events,
            next_sequence: page_end,
            has_more: false,
        })),
    };
    let page = McpServer::new(&client)
        .handle(json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"run_follow","arguments":{"run_id":"run","after_sequence":2}}}))
        .await
        .unwrap();
    let result = &page["result"]["structuredContent"]["result"];
    let text = result["text"].as_str().unwrap();
    assert!(!text.contains("forked from root"));
    assert!(text.contains("Selected a"));
    assert_eq!(result["next_sequence"], page_end);
    assert_eq!(result["terminal"], true);
}

#[tokio::test]
async fn stdio_follows_past_two_idle_reads_after_a_large_malformed_request() {
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        request_fixture: None,
        response: Ok(Reply::StatusAfterPolls(StatusResponse {
            run: summary(RunStatus::Completed),
            patch_view: PatchView::Unregistered,
            next_sequence: 8,
            has_more: false,
            events: ["running", "completed"]
                .into_iter()
                .enumerate()
                .map(|(index, status)| {
                    let sequence = 7 + index;
                    serde_json::from_value(json!({
                    "run_id":"run","sequence":sequence,"timestamp":"2026-01-01T00:00:00Z",
                    "source":{"source":"run-manager","source_sequence":sequence},"type":"lifecycle",
                    "payload":{"status":status,"summary":status,"cleanup":"unknown"}
                })).unwrap()
                })
                .collect(),
        })),
    };
    let request = json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{
        "name":"run_follow", "arguments":{"run_id":"run","after_sequence":7}
    }});
    let input = format!(
        "{}\n{request}\n",
        "x".repeat(2 * orchestration_mcp::MAX_MESSAGE_BYTES)
    );
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let (entry, caller) = tokio::io::duplex(4096);
    let (server_input, output) = tokio::io::split(entry);
    let (caller_input, mut caller_output) = tokio::io::split(caller);
    let server = McpServer::new(&client);
    let (served, ()) = tokio::join!(server.serve(BufReader::new(server_input), output), async {
        caller_output.write_all(input.as_bytes()).await.unwrap();
        caller_output
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        let mut lines = BufReader::new(caller_input).lines();
        let mut response = async || -> Value {
            let line = tokio::time::timeout(std::time::Duration::from_secs(12), lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            serde_json::from_str(&line).unwrap()
        };
        assert_eq!(response().await["error"]["code"], -32700);
        assert_eq!(response().await["id"], 9);
        let page = response().await;
        let result = &page["result"]["structuredContent"]["result"];
        assert_eq!(result["next_sequence"], 8);
        assert_eq!(result["terminal"], true);
        caller_output.shutdown().await.unwrap();
    },);
    served.unwrap();
}
