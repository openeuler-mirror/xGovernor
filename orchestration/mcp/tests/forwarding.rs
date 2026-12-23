use async_trait::async_trait;
use orchestration_contract::execution::Failure;
use orchestration_contract::run::*;
use orchestration_mcp::{query::StatusPage, McpServer, RunClient};
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::BufReader;

struct LocalClient {
    polls: AtomicUsize,
    response: Result<Reply, String>,
}

#[derive(Clone, Serialize)]
#[serde(untagged)]
enum Reply {
    StatusAfterPolls(StatusResponse),
    FailedStatus(StatusResponse),
    Result(ResultResponse),
}

fn failure() -> Failure {
    Failure {
        code: "NoCandidates".into(),
        message: "OpenCode has no default model configured".into(),
    }
}

#[async_trait]
impl RunClient for &LocalClient {
    async fn command(
        &self,
        _: &str,
        fields: serde_json::Map<String, Value>,
    ) -> Result<Value, String> {
        Ok(Value::Object(fields))
    }

    fn local_runs_dir(&self) -> Option<&std::path::Path> {
        Some(std::path::Path::new("runs"))
    }

    async fn status(&self, request: StatusRequest) -> Result<StatusPage, String> {
        let status = |mut page: StatusResponse| {
            if page.run.status == RunStatus::Failed {
                page.run = orchestration_mcp::query::summary(&page.run, Some(&failure()));
            }
            Ok(StatusPage {
                page,
                algorithm: "mcts".into(),
                agent: None,
            })
        };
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
                status(response)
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
                status(response)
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
            Reply::StatusAfterPolls(r) | Reply::FailedStatus(r) => Ok(ResultResponse {
                usage: Default::default(),
                goal: "fix greeting".into(),
                next_sequence: r.next_sequence,
                verification: None,
                patch_view: r.patch_view,
                result: Some(RunResult {
                    answer: long_answer(),
                    summary: "done".into(),
                    stop_reason: "completed".into(),
                    selected_candidate_id: Some("node".into()),
                    artifacts: vec![],
                    changed_files: None,
                    continuation: None,
                    limitations: vec![],
                }),
                failure: (r.run.status == RunStatus::Failed).then(failure),
                run: r.run,
            }),
        }
    }
    async fn list(&self, _request: ListRequest) -> Result<ListResponse, String> {
        panic!("unexpected list")
    }
}

async fn call(name: &str, arguments: impl Serialize, reply: Reply) -> Value {
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        response: Ok(reply),
    };
    let answer = McpServer::new(&client)
        .handle(json!({"jsonrpc":"2.0", "id":7, "method":"tools/call",
            "params":{"name":name, "arguments":arguments}}))
        .await
        .unwrap();
    assert_eq!(answer["result"]["isError"], false);
    answer["result"].clone()
}

#[tokio::test]
async fn stdio_advertises_local_and_task_sources_with_optional_provenance() {
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        response: Err("unexpected query".into()),
    };
    let reply = McpServer::new(&client)
        .handle(json!({"jsonrpc":"2.0", "id":1, "method":"tools/list"}))
        .await
        .unwrap();
    let command = reply["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "xg_go_command")
        .unwrap();
    let schema = &command["inputSchema"];
    assert_eq!(schema["required"], json!(["command"]));
    let fields = &schema["properties"];
    assert!(fields.get("source_session").is_some());
    let mut kinds: Vec<_> = fields["code_source"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .map(|variant| variant["properties"]["kind"]["enum"][0].as_str().unwrap())
        .collect();
    kinds.sort_unstable();
    assert_eq!(kinds, ["local_repository", "task"]);
}

#[tokio::test]
async fn command_forwards_opencode_model_in_run_config() {
    let model = json!({"providerID":"one","id":"family/alpha","variant":"high"});
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        response: Err("unexpected query".into()),
    };
    let answer = McpServer::new(&client)
        .handle(json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"xg_go_command","arguments":{
            "command":"--algorithm mcts fix","config":{"opencode_model":model}
        }}}))
        .await
        .unwrap();
    assert_eq!(
        answer["result"]["structuredContent"]["result"]["config"]["opencode_model"],
        model
    );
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
async fn result_preserves_summary_and_artifact_references() {
    let result = call(
        "run_result",
        ResultRequest {
            run_id: "run-1".into(),
        },
        Reply::Result(ResultResponse {
            usage: Default::default(),
            goal: "test".into(),
            next_sequence: 1,
            verification: None,
            patch_view: PatchView::Unregistered,
            run: summary(RunStatus::Completed),
            failure: None,
            result: Some(RunResult {
                summary: "Selected candidate".into(),
                answer: "Patch ready".into(),
                changed_files: None,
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
    let result = &result["structuredContent"]["result"];
    assert_eq!(result["result"]["summary"], "Selected candidate");
    assert_eq!(result["result"]["artifacts"][0]["artifact_id"], "patch");
}

#[tokio::test]
async fn failed_run_reports_the_reason_and_preserves_the_saved_patch_location() {
    let mut run = summary(RunStatus::Failed);
    run.patch_application = Some(PatchApplication::NotAttempted);
    let reply = Reply::FailedStatus(StatusResponse {
        usage: Default::default(),
        run,
        patch_view: PatchView::Delivered { bytes: 42 },
        events: vec![],
        next_sequence: 0,
        has_more: false,
    });
    for args in [
        json!({"run_id":"run-1"}),
        json!({"run_id":"run-1","after_sequence":0}),
    ] {
        let page = call("run_status", args, reply.clone()).await;
        let text = page["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("OpenCode has no default model configured"));
    }
    let result = call("run_result", json!({"run_id":"run-1"}), reply).await;
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("runs/run-1/selected.patch"));
    assert!(!text.contains("applied to"));
}

#[tokio::test]
async fn explicit_zero_cursor_requests_the_first_hundred_events() {
    let fixture: Vec<orchestration_contract::event::RunEvent> =
        serde_json::from_str(include_str!("../../viewer/tests/follow-events.json")).unwrap();
    let mut events = vec![fixture[0].clone(); 101];
    for (index, event) in events.iter_mut().enumerate() {
        event.sequence = index as u64 + 1;
    }
    let reply = Reply::FailedStatus(StatusResponse {
        usage: Default::default(),
        patch_view: PatchView::Unregistered,
        run: summary(RunStatus::Failed),
        events,
        next_sequence: 101,
        has_more: false,
    });
    let args = json!({"run_id":"run","after_sequence":0});
    let page = call("run_status", args, reply).await;
    let page = &page["structuredContent"]["result"];
    assert_eq!(page["next_sequence"], 100);
    assert_eq!(page["has_more"], true);
}

fn follow_client() -> (LocalClient, u64) {
    let events: Vec<orchestration_contract::event::RunEvent> =
        serde_json::from_str(include_str!("../../viewer/tests/follow-events.json")).unwrap();
    let page_end = events.last().unwrap().sequence;
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        response: Ok(Reply::FailedStatus(StatusResponse {
            usage: Default::default(),
            patch_view: PatchView::Unregistered,
            run: summary(RunStatus::Failed),
            events,
            next_sequence: page_end,
            has_more: false,
        })),
    };
    (client, page_end)
}

#[tokio::test]
async fn follow_rebuilds_state_and_only_prints_events_after_the_observer_cursor() {
    let (client, page_end) = follow_client();
    let page = McpServer::new(&client)
        .handle(json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"run_follow","arguments":{"run_id":"run","after_sequence":2}}}))
        .await
        .unwrap();
    let result = &page["result"]["structuredContent"]["result"];
    let text = result["text"].as_str().unwrap();
    assert!(!text.contains("forked from root"));
    assert!(text.contains("Selected a"));
    let body = page["result"]["content"][0]["text"].as_str().unwrap();
    let finished = result["finished"].as_str().unwrap();
    assert!(body.contains("Selected a"));
    assert!(!text.contains(finished));
    assert_eq!(body.matches(finished).count(), 1);
    assert!(finished.ends_with(&long_answer()));
    assert!(body.contains("OpenCode has no default model configured"));
    assert!(!body.contains("NoCandidates"));
    assert!(body.ends_with(finished));
    assert_eq!(result["next_sequence"], page_end);
    assert_eq!(result["terminal"], true);
}

fn long_answer() -> String {
    format!("{}\n\n```\n    sample\n```\n\tTAIL", "答".repeat(400_000))
}

#[tokio::test]
async fn stdio_follows_past_two_idle_reads_after_a_large_malformed_request() {
    let client = LocalClient {
        polls: AtomicUsize::new(0),
        response: Ok(Reply::StatusAfterPolls(StatusResponse {
            usage: Default::default(),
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
        assert!(page["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with(&long_answer()));
        caller_output.shutdown().await.unwrap();
    },);
    served.unwrap();
}

#[tokio::test]
async fn stdio_sends_the_whole_tree_before_the_unchanged_follow_reply() {
    let (client, _) = follow_client();
    let server = McpServer::new(&client);
    let init = json!({"jsonrpc":"2.0","id":0,"method":"initialize",
        "params":{"protocolVersion":orchestration_mcp::PROTOCOL}});
    let mut call = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":"run_follow","arguments":{"run_id":"run","after_sequence":5}
    }});
    let plain = call.to_string();
    call["params"]["_meta"] = json!({"progressToken":"watch"});
    let input = format!("{init}\n{plain}\n{call}\n");
    let mut output = Vec::new();
    server.serve(input.as_bytes(), &mut output).await.unwrap();
    let messages: Vec<Value> = serde_json::Deserializer::from_slice(&output)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    let [_, reply, frame, last] = messages.as_slice() else {
        panic!("expected one notification across two calls")
    };
    assert_eq!(reply["id"], 1);
    assert_eq!(frame["method"], "notifications/progress");
    let params = &frame["params"];
    assert_eq!(params["progressToken"], "watch");
    let tree = params["message"].as_str().unwrap();
    let rows: Vec<_> = tree.lines().skip(1).collect();
    let [root, a, b] = rows[..] else {
        panic!("expected the full tree");
    };
    assert!(root.starts_with("root") && root.contains('◇'));
    assert!(a.starts_with("├─ a") && a.contains("完成") && a.contains("0.9 v2"));
    assert!(a.contains("↖ b") && a.contains('◆'));
    assert!(b.starts_with("└─ b") && b.contains('◇'));
    assert_eq!(reply, last);
}
