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
    StatusAfterPolls(StatusResponse),
    FailedStatus(StatusResponse),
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
        let polls = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((RunAction::Status, json!(request)));
            calls.len()
        };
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
            Reply::Status(mut response)
            | Reply::StatusAfterPolls(mut response)
            | Reply::FailedStatus(mut response) => {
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
        let tools = responses[1]["result"]["tools"].as_array().unwrap();
        let names: Vec<_> = tools.iter().map(|v| v["name"].as_str().unwrap()).collect();
        assert_eq!(
            names,
            [
                "run_start",
                "xg_go_command",
                "run_status",
                "run_cancel",
                "run_result",
                "run_list",
                "run_follow"
            ]
        );
        for name in ["run_start", "xg_go_command"] {
            let tool = tools.iter().find(|tool| tool["name"] == name).unwrap();
            let description = tool["description"].as_str().unwrap();
            assert!(description.contains("a goal that clearly needs no code changes"));
            assert!(description
                .contains("explain in one line why search is unnecessary and answer directly"));
            assert!(description.contains("only if the user explicitly asks again in a later turn"));
            assert!(description
                .contains("Runs usually take several minutes and start multiple Agent sessions."));
        }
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
    let mut expected_calls = vec![(action, arguments)];
    if action == RunAction::Status {
        expected_calls.push((
            action,
            json!({"run_id":"run-1","after_sequence":0,"limit":4}),
        ));
        assert!(response["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Phase Running"));
    }
    assert_eq!(*client.calls.lock().unwrap(), expected_calls);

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
            approval: StartApproval { workspace: None },
            source_session: None,
        },
        Reply::Start(StartResponse {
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

#[tokio::test]
async fn follow_rebuilds_state_and_only_prints_events_after_the_observer_cursor() {
    let event = |sequence, kind, payload: Value| {
        let timestamp = match sequence {
            4 => "2026-01-01T00:00:12Z",
            5 => "2026-01-01T00:00:13Z",
            6 => "2026-01-01T00:59:59Z",
            7 => "2026-01-01T01:00:00Z",
            _ => "2026-01-01T00:00:00Z",
        };
        serde_json::from_value(json!({
            "run_id":"run", "sequence":sequence, "timestamp":timestamp,
            "source":{"source":"worker","source_sequence":sequence},"type":kind,"payload":payload
        }))
        .unwrap()
    };
    let client = LocalClient {
        calls: Mutex::new(Vec::new()),
        request_fixture: None,
        response: Ok(Reply::Status(StatusResponse {
            patch_view: PatchView::Delivered { bytes: 17 },
            run: summary(RunStatus::Completed),
            events: vec![
                event(
                    1,
                    "lifecycle",
                    json!({"status":"accepted","summary":"accepted; awaiting worker","cleanup":"pending"}),
                ),
                event(
                    2,
                    "score",
                    json!({"node_id":"left","metrics":{"score":0.75},"evaluation_version":"oracle-v1"}),
                ),
                event(
                    3,
                    "selection",
                    json!({"candidate_ids":["left"],"reason":"highest score"}),
                ),
                event(
                    4,
                    "extension",
                    json!({
                        "namespace":"mcts","version":"1","schema":"events","name":"branch_message",
                        "data":{"node_id":"left","job_id":"internal","query":"private prompt",
                                "summary":"Thinking.\n<solution>Done.\nSecond line.</solution>"}
                    }),
                ),
                event(
                    5,
                    "extension",
                    json!({
                        "namespace":"mcts","version":"1","schema":"events","name":"plugin.progress",
                        "data":{"summary":"submission selector candidates=2 min_score=1.0"}
                    }),
                ),
                event(
                    6,
                    "extension",
                    json!({
                        "namespace":"mcts","version":"1","schema":"events","name":"evaluation",
                        "data":{"node_id":"left","score":0.75,"revision":1,"purpose":"challenge_retest"}
                    }),
                ),
                event(
                    7,
                    "extension",
                    json!({
                        "namespace":"mcts","version":"1","schema":"events","name":"search_stopped",
                        "data":{"reason":"node_budget"}
                    }),
                ),
            ],
            next_sequence: 7,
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
    assert!(!text.contains("awaiting worker") && !text.contains("left scored"));
    assert!(text.contains("0:00 Selected left") && text.contains("Best 0.75 left"));
    assert!(text.contains("Active none") && text.contains("17 bytes"));
    assert!(text.lines().any(|line| line == "0:12 left replied: Done."));
    assert!(!text.contains("candidates="));
    assert!(text.contains("59:59 left evaluated 0.75 (v1) · challenge retest"));
    assert!(text.contains("1:00:00 Search stopped: node limit"));
    assert_eq!(result["next_sequence"], 7);
    assert_eq!(result["terminal"], true);
    assert!(client
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(action, _)| *action == RunAction::Status));
}

#[tokio::test]
async fn paging_stops_at_the_failed_lifecycle_and_preserves_business_cursor() {
    let events =
        serde_json::from_str(include_str!("../../viewer/tests/follow-events.json")).unwrap();
    let client = LocalClient {
        calls: Mutex::new(Vec::new()),
        request_fixture: None,
        response: Ok(Reply::FailedStatus(StatusResponse {
            run: RunSummary {
                cleanup: CleanupStatus::Complete,
                ..summary(RunStatus::Failed)
            },
            events,
            next_sequence: 5,
            has_more: false,
            patch_view: PatchView::Delivered { bytes: 0 },
        })),
    };
    let page = |cursor| {
        let client = &client;
        async move {
            let mut follow = orchestration_mcp::follow::Follow::default();
            follow
                .read_page(&client, "run", Some(cursor), 2)
                .await
                .unwrap()
        }
    };
    let first = page(0).await;
    assert_eq!(first.next_sequence, 2);
    assert!(first.has_more && !first.terminal && !first.text.contains("Selected a"));
    let status = orchestration_mcp::follow::status(
        &&client,
        StatusRequest {
            run_id: "run".into(),
            after_sequence: 0,
            limit: 2,
        },
    )
    .await
    .unwrap();
    let display = status["display"].as_str().unwrap();
    assert!(
        display.contains("next_sequence=2")
            && display.contains("#2")
            && !display.contains("Failed")
    );
    let next = page(first.next_sequence).await;
    assert!(next.text.contains("0:00 Selected a") && !next.text.contains("forked from root"));
    assert_eq!(next.next_sequence, 4);
    let end = page(next.next_sequence).await;
    let reason = "OpenCode has no default model configured";
    assert!(end.terminal && end.text.contains("0:00 a scored —"));
    assert!(end.text.contains(&format!("0:00 Failed: {reason}")));
    let finished = format!("Finished · Failed · {reason} · Cleanup Complete");
    assert!(end.text.ends_with(&finished));
    let latest = orchestration_mcp::follow::Follow::default()
        .read(&&client, "run", None)
        .await
        .unwrap();
    assert!(latest.text.starts_with("Phase Failed"));
    assert!(latest.text.contains(&format!("0:00 Failed: {reason}")));
    assert!(latest.text.ends_with(&finished));
}

#[tokio::test]
async fn stdio_follows_past_two_idle_reads_after_a_large_malformed_request() {
    let client = LocalClient {
        calls: Mutex::new(Vec::new()),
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
        let text = page["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with("next_sequence=8 terminal=true\n"));
        assert!(text.contains("Finished"));
        caller_output.shutdown().await.unwrap();
    },);
    served.unwrap();
}
