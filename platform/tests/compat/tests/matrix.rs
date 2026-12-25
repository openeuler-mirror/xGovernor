#![cfg(target_os = "linux")]

mod common;

use platform_contracts_agent::*;
use platform_execution::{start_instance, submit_turn, StartInstanceError, TurnGate};
use serde_json::json;
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

#[tokio::test]
async fn model_authentication_is_distinct_from_missing_models_and_other_failures() {
    let home = tempfile::tempdir().unwrap();
    let peer = peer(home.path());
    for runtime in common::solvers(&peer, &peer, &peer) {
        let (manager, acquired, _, _) = common::start(&*runtime, home.path()).await;
        let gate = TurnGate::default();
        for (status, expected) in [
            ("401", "llm_auth"),
            ("403", "llm_auth"),
            ("404", "llm_model"),
            ("429", "acp_prompt_failed"),
            ("502", "llm_gateway"),
        ] {
            let turn = serde_json::from_value(
                json!({"runtime_id":"source","turn_id":status,"text":status}),
            )
            .unwrap();
            let mut events = submit_turn(&gate, &*runtime, turn).await.ok().unwrap();
            let failure = loop {
                match events.recv().await.unwrap() {
                    RuntimeEvent::Failed { error, .. } => break error,
                    RuntimeEvent::Extension { .. } => (),
                    other => panic!("unexpected event {other:?}"),
                }
            };
            assert_eq!(
                failure.code,
                expected,
                "{} {status}",
                runtime.runtime_kind()
            );
            assert_eq!(failure.details["request_id"], "req-42");
            assert!(failure.message.contains("req-42"));
            assert!(!failure.retryable);
            assert_eq!(
                failure.details["request_retryable"],
                matches!(status, "429" | "502")
            );
            let diagnostic = format!("{}{}", failure.message, failure.details);
            assert!(!diagnostic.contains("fixture-key") && !diagnostic.contains("private"));
            assert!(events.recv().await.is_none());
            gate.release("source", status);
        }
        runtime.stop("source").await.unwrap();
        manager.stop_acquired(&acquired).await.unwrap();
    }
}

#[tokio::test]
async fn failed_session_start_releases_only_its_own_worktree() {
    let home = tempfile::tempdir().unwrap();
    let peer = peer(home.path());
    let (manager, target) = common::worktree(&home.path().join("repo"));
    let existing = manager
        .start_acquired_instance(
            "existing".into(),
            target.backend.clone(),
            "fixture".into(),
            target.options.clone(),
        )
        .await
        .unwrap();
    let [xiaoo, _] = common::solvers(&peer, &peer, &peer);
    let result = start_instance(
        &*xiaoo,
        &manager,
        "fixture".into(),
        common::runtime_start("failed", Path::new("/workspace")),
        target,
        async || fs::write(home.path().join("fail-start"), b""),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(StartInstanceError::Runtime { released: true, .. })
    ));
    assert!(manager.backend_for("failed").is_err());
    assert!(manager.backend_for("existing").is_ok());
    manager.stop_acquired(&existing).await.unwrap();
}

fn peer(home: &Path) -> PathBuf {
    let peer = home.join("peer");
    fs::write(&peer, include_bytes!("fixtures/native.py")).unwrap();
    fs::set_permissions(&peer, fs::Permissions::from_mode(0o700)).unwrap();
    peer
}
