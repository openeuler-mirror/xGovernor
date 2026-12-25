use async_trait::async_trait;
use platform_agent_acp::{schema::*, Client, Limits, Operation, Operations, Permissions};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{process::Command, sync::Notify};
use tokio_util::sync::CancellationToken;

struct Callbacks {
    resume: Arc<Notify>,
    writing: Notify,
}

#[async_trait]
impl Operations for Callbacks {
    async fn operate(
        &self,
        operation: Operation,
    ) -> Result<Value, platform_agent_acp::schema::Error> {
        if let Operation::WriteFile(_) = operation {
            self.writing.notify_one();
            self.resume.notified().await;
            return Ok(json!({}));
        }
        let Operation::ReadFile(request) = operation else {
            panic!("unexpected operation")
        };
        if request.path.to_str() == Some("/first") {
            self.resume.notified().await;
        } else if request.path.to_str() == Some("/started") {
            self.writing.notified().await;
        } else {
            assert_eq!(request.session_id.0.as_ref(), "other-session");
        }
        Ok(json!({"content": request.path}))
    }
}

#[async_trait]
impl Permissions for Callbacks {
    async fn decide(
        &self,
        _: RequestPermissionRequest,
    ) -> Result<RequestPermissionResponse, platform_agent_acp::schema::Error> {
        std::future::pending().await
    }
}

async fn fixture(scenario: &str) -> (Client, SessionId, Arc<Notify>) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut command = Command::new("python3");
    command
        .arg(root.join("tests/fixtures/agent.py"))
        .arg(scenario);
    let limits = Limits {
        request_timeout: Some(Duration::from_secs(10)),
        ..Limits::default()
    };
    let order = Arc::new(Notify::new());
    let callbacks = Arc::new(Callbacks {
        resume: order.clone(),
        writing: Notify::new(),
    });
    let mut client =
        Client::spawn(&mut command, limits, &[], callbacks.clone(), callbacks).unwrap();
    client
        .initialize(
            ClientCapabilities::new().fs(FileSystemCapabilities::new()
                .read_text_file(true)
                .write_text_file(true)),
        )
        .await
        .unwrap();
    let session = client
        .new_session(NewSessionRequest::new(root))
        .await
        .unwrap();
    (client, session.session_id, order)
}

fn prompt(session: &SessionId) -> PromptRequest {
    PromptRequest::new(session.clone(), vec![ContentBlock::from("hello")])
}

#[tokio::test]
async fn streams_updates_until_end_turn() {
    let (mut client, session, order) = fixture("stream").await;
    let mut chunks = Vec::new();
    let reply = client
        .prompt(prompt(&session), &CancellationToken::new(), |notice| {
            order.notify_one();
            if let SessionUpdate::AgentMessageChunk(chunk) = notice.update {
                if let ContentBlock::Text(text) = chunk.content {
                    chunks.push(text.text);
                }
            }
        })
        .await
        .unwrap();
    assert_eq!(chunks, ["hello", " world"]);
    assert_eq!(reply.stop_reason, StopReason::EndTurn);
}

#[tokio::test]
async fn withdrawing_a_dispatched_write_returns_its_receipt() {
    let (mut client, session, resume) = fixture("withdraw_write").await;
    let reply = client
        .prompt(prompt(&session), &CancellationToken::new(), |_| {
            resume.notify_one()
        })
        .await
        .unwrap();
    assert_eq!(reply.stop_reason, StopReason::EndTurn);
}

#[tokio::test]
async fn cancelled_turn_leaves_the_session_reusable() {
    let (mut client, session, _) = fixture("cancel").await;
    let cancel = CancellationToken::new();
    let reply = client
        .prompt(prompt(&session), &cancel, |_| cancel.cancel())
        .await
        .unwrap();
    assert_eq!(reply.stop_reason, StopReason::Cancelled);

    let reply = client
        .prompt(prompt(&session), &CancellationToken::new(), |_| {})
        .await
        .unwrap();
    assert_eq!(reply.stop_reason, StopReason::EndTurn);
}

#[tokio::test]
async fn a_non_prompt_request_delivers_interleaved_session_updates() {
    let (mut client, _, _) = fixture("notifications").await;
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    client.on_notification(move |session, _, _| send.send(session.to_owned()).unwrap());
    client.extension("_fixture", json!({})).await.unwrap();
    assert_eq!(seen.try_recv().unwrap(), "other-session");
}
