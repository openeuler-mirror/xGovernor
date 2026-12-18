//! Restart the Pi runtime with its exported state and existing native history.
#[allow(dead_code)]
mod support;

use platform_agent_pi::PiRuntime;
use platform_contracts_agent::{
    AgentRuntime, RuntimeEvent, RuntimeStartRequest, RuntimeTurnOutcome, RuntimeTurnRequest,
    RuntimeUsage,
};
use std::path::Path;
use tempfile::TempDir;

fn seed_valid_session_file(session_dir: &str, file_name: &str) -> String {
    let path = Path::new(session_dir).join(file_name);
    std::fs::write(
        &path,
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n\
         {\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":\"ok\",\"stopReason\":\"end_turn\",\"usage\":{\"input\":100000,\"output\":2000,\"totalTokens\":102000}}}\n",
    )
    .expect("seed a valid session jsonl file");
    path.to_string_lossy().into_owned()
}

/// Same shape as [`seed_valid_session_file`] plus a trailing `compaction`
/// bookkeeping record — what a real `pi` leaves behind once context
/// compaction runs after a completed turn. Restoration (and checkpoint)
/// validation must anchor on the last `message` record, not the physical
/// last line.
fn seed_compacted_session_file(session_dir: &str, file_name: &str) -> String {
    let path = Path::new(session_dir).join(file_name);
    std::fs::write(
        &path,
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n\
         {\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":\"ok\",\"stopReason\":\"end_turn\",\"usage\":{\"input\":100000,\"output\":2000,\"totalTokens\":102000}}}\n\
         {\"type\":\"compaction\",\"id\":\"compaction-1\",\"parentId\":\"leaf\",\"timestamp\":\"2026-10-19T00:00:00.000Z\",\"summary\":\"compacted earlier history\",\"firstKeptEntryId\":\"kept-1\",\"tokensBefore\":12345,\"usage\":{\"input\":10,\"output\":20}}\n",
    )
    .expect("seed a compacted session jsonl file");
    path.to_string_lossy().into_owned()
}

fn seed_torn_session_file(session_dir: &str, file_name: &str) -> String {
    let path = Path::new(session_dir).join(file_name);
    std::fs::write(
        &path,
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"first\"}}\n\
         {\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":\"done\",\"stopReason\":\"end_turn\",\"usage\":{\"input\":100000,\"output\":2000,\"totalTokens\":102000}}}\n\
         {\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"interrupted\"}}\n\
         {\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":\"half-writ",
    )
    .expect("seed a torn session jsonl file");
    path.to_string_lossy().into_owned()
}

async fn resume(seed: fn(&str, &str) -> String) -> String {
    let workspace = TempDir::new().unwrap();
    let root = workspace.path().to_str().unwrap();
    let sessions = TempDir::new().unwrap();
    let runtime = || {
        PiRuntime::new_with_worker(sessions.path().into(), support::pi_worker_path())
            .unwrap()
            .with_pi_installation(support::fake_pi_path(), support::extension_dir())
    };
    let backend = support::runtime_context(root).await;
    let mut request = RuntimeStartRequest {
        runtime_id: "runtime-1".into(),
        conversation_id: "conversation-1".into(),
        sender_id: "sender-1".into(),
        workspace: support::workspace_facts(root),
        state: None,
        model: None,
        binding: Default::default(),
        ext: support::pi_runtime_ext(),
    };
    let state = {
        let original = runtime();
        original
            .start(request.clone(), backend.clone())
            .await
            .unwrap();
        original.export_state("runtime-1").await.unwrap()
    };
    let session_dir = state.state["pi_session_dir"].as_str().unwrap().to_owned();
    let seeded_file = seed(&session_dir, "session.jsonl");
    request.state = Some(state);
    let resumed = runtime();
    resumed.start(request, backend).await.unwrap();
    let mut events = resumed
        .submit_turn(RuntimeTurnRequest {
            runtime_id: "runtime-1".into(),
            turn_id: "after-restart".into(),
            text: "hello-after-restart".into(),
            entry: Default::default(),
            model: None,
            binding: Default::default(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .unwrap();
    let mut saw_output = false;
    let mut saw_completed = false;
    while let Some(event) = events.recv().await {
        match event {
            RuntimeEvent::OutputDelta { delta, .. } => {
                if delta.contains("hello-after-restart") {
                    saw_output = true;
                }
            }
            RuntimeEvent::Completed { outcome, usage, .. } => {
                assert_eq!(
                    usage,
                    RuntimeUsage {
                        input_tokens: 1,
                        output_tokens: 1,
                        total_tokens: 2,
                    },
                    "restored history must not be charged again"
                );
                assert_eq!(outcome, RuntimeTurnOutcome::Complete);
                saw_completed = true;
                break;
            }
            RuntimeEvent::Failed { error, .. } => panic!("resumed turn failed: {error:?}"),
            _ => {}
        }
    }
    assert!(
        saw_output,
        "the resumed pi process must still process turns normally"
    );
    assert!(saw_completed);

    resumed.stop("runtime-1").await.unwrap();
    let launch_args_path = Path::new(&session_dir).join("fake_pi_launch_args.json");
    let launch_args: Vec<String> =
        serde_json::from_slice(&std::fs::read(launch_args_path).unwrap()).unwrap();
    let session_flag = launch_args
        .iter()
        .position(|arg| arg == "--session")
        .unwrap();
    assert_eq!(launch_args.get(session_flag + 1), Some(&seeded_file));
    std::fs::read_to_string(seeded_file).unwrap()
}

#[tokio::test]
async fn restart_resumes_history_without_charging_for_previous_turns() {
    resume(seed_valid_session_file).await;
}

#[tokio::test]
async fn restart_with_trailing_compaction_record_still_restores_the_session() {
    resume(seed_compacted_session_file).await;
}

#[tokio::test]
async fn restart_with_a_torn_trailing_turn_truncates_the_tail_and_resumes() {
    let repaired = resume(seed_torn_session_file).await;
    assert!(
        !repaired.contains("half-writ"),
        "the half-written line must be truncated: {repaired:?}"
    );
    assert!(
        !repaired.contains("interrupted"),
        "the interrupted turn's user message must be truncated: {repaired:?}"
    );
    assert!(
        repaired.contains("\"stopReason\":\"end_turn\""),
        "completed history must be preserved: {repaired:?}"
    );
}
