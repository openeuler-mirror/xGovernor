use std::{
    fs,
    os::unix::fs::{symlink, PermissionsExt},
    process::Command,
};

use orchestration_contract::run::{
    BackendKind, CleanupStatus, PatchView, ResultRequest, ResultResponse, RunStatus, StatusRequest,
};
use orchestration_run_manager::{config::BackendRegistration, RunManager, Usage};
use serde_json::{json, Value};

fn start(runs: &std::path::Path) -> orchestration_run_manager::Result<(RunManager, String)> {
    let manager = RunManager::open(
        runs,
        vec![BackendRegistration {
            kind: BackendKind::Worktree,
            capabilities: serde_json::from_value(json!({
                "capabilities": [], "network_policies": ["offline"], "isolation": "none",
                "joint_snapshots": false, "independent_branches": false, "can_reset_history": false,
            }))?,
        }],
    )?;
    let request = json!({
        "start_key": "export-test", "goal": "repair", "content": "",
        "code_source": {"kind": "snapshot", "state_id": "root"},
        "config": {
            "backend": {"selection": "auto"}, "network_policy": "offline",
            "requirements": {
                "capabilities": [], "isolation": "none", "joint_snapshots": false,
                "independent_branches": false,
            },
            "algorithm": {"namespace": "test", "version": "1", "schema": "v1", "parameters": {}},
        },
        "approval":{},
    });
    let run_id = manager.start_run(serde_json::from_value(request)?)?.run_id;
    manager.claim(&run_id)?;
    Ok((manager, run_id))
}

#[test]
fn truncated_patch_is_damaged() -> orchestration_run_manager::Result<()> {
    let root = tempfile::tempdir()?;
    let (manager, id) = start(root.path())?;
    let patch = manager.run_directory(&id)?.join("selected.patch");
    fs::write(&patch, "+a\n")?;
    manager.finish(
        &id,
        RunStatus::Completed,
        CleanupStatus::Complete,
        Some(serde_json::from_value(json!({
            "summary": "done", "answer": "", "stop_reason": "completed",
            "artifacts": [{"artifact_id":"selected.patch","kind":"patch","media_type":"text/x-diff"}],
            "limitations": [],
        }))?),
    )?;
    fs::write(patch, "+a")?;
    let output = root.path().join("record.json");
    manager.export_run(&id, &output, 2)?;
    let record: Value = serde_json::from_slice(&fs::read(output)?)?;
    assert_eq!(record["patch_view"], json!(PatchView::Damaged));
    assert_eq!(record["omitted"][0]["reason"], "damaged");
    assert!(record["patch"].is_null());
    Ok(())
}

#[test]
fn exports_committed_records_without_mutating_projections() -> orchestration_run_manager::Result<()>
{
    let patch = "\u{feff}\u{feff}+change\n";
    let patch_bytes = patch.len() as u64;
    let root = tempfile::tempdir()?;
    let runs = root.path().join("runs");
    let (manager, run_id) = start(&runs)?;
    manager.account_usage(
        &run_id,
        Usage {
            tokens: 7,
            cost_microunits: 3,
            ..Usage::default()
        },
    )?;
    let directory = manager.run_directory(&run_id)?;
    let projection = |name| -> orchestration_run_manager::Result<Value> {
        Ok(serde_json::from_slice(&fs::read(directory.join(name))?)?)
    };
    assert_eq!(projection("failure.json")?, Value::Null);

    let config = root.path().join("config.json");
    let mut settings = json!({
        "runs_dir": "runs", "algorithms_dir": "unused", "export_max_bytes": patch_bytes,
    });
    fs::write(&config, serde_json::to_vec(&settings)?)?;
    let export = |name: &str| -> std::io::Result<_> {
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .args(["export", &run_id, "--output"])
            .arg(root.path().join(name))
            .output()
    };
    let read_export = |name: &str| -> orchestration_run_manager::Result<Value> {
        let output = export(name)?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(serde_json::from_slice(&fs::read(root.path().join(name))?)?)
    };
    let active = read_export("active.json")?;
    assert_eq!(active["run"]["status"], "running");
    for field in ["result", "selection", "patch", "cleanup"] {
        assert_eq!(active[field], Value::Null);
    }
    assert_eq!(active["omitted"], json!([]));
    assert_eq!(active.get("failure"), Some(&Value::Null));

    manager.fail(&run_id, "selected-result delivery failed".into())?;
    for (name, bytes) in [
        (
            "selection.json",
            &b"{\"selected_candidate_id\":\"root/c0\"}"[..],
        ),
        (
            "cleanup.json",
            b"{\"status\":\"complete\",\"remaining\":[]}",
        ),
        ("selected.patch", patch.as_bytes()),
        ("workspace.tar", b"archive"),
        ("execution.json", b"private journal"),
        ("execution-recording.raw.jsonl", b"private recording"),
    ] {
        fs::write(directory.join(name), bytes)?;
    }
    manager.finish(
        &run_id,
        RunStatus::Failed,
        CleanupStatus::Complete,
        Some(serde_json::from_value(json!({
            "summary": "selected result", "answer": "repair", "stop_reason": "completed",
            "selected_candidate_id": "root/c0",
            "artifacts": [{"artifact_id":"selected.patch","kind":"patch","media_type":"text/x-diff"}],
            "limitations": [],
        }))?),
    )?;
    let mut state = projection("state.json")?;
    state.as_object_mut().unwrap().remove("record");
    let patch_view = state.as_object_mut().unwrap().remove("patch_view").unwrap();
    let status = manager.status_run(StatusRequest {
        run_id: run_id.clone(),
        after_sequence: 0,
        limit: 1,
    })?;
    let (run_result, result_patch) = manager.result_with_patch(
        ResultRequest {
            run_id: run_id.clone(),
        },
        patch_bytes,
    )?;
    assert_eq!(
        status.patch_view,
        PatchView::Delivered { bytes: patch_bytes }
    );
    assert_eq!(run_result.patch_view, status.patch_view);
    assert_eq!(patch_view, json!(status.patch_view));
    assert_eq!(result_patch.as_deref(), Some("\u{feff}+change\n"));
    let result = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .arg("--config")
        .arg(&config)
        .args(["result", &run_id])
        .output()?;
    assert!(result.status.success());
    let mut result: Value = serde_json::from_slice(&result.stdout)?;
    let failure = projection("failure.json")?;
    assert!(failure.is_object());
    assert_eq!(failure, result["failure"]);
    assert_eq!(result["patch_view"], patch_view);
    result.as_object_mut().unwrap().remove("patch_view");
    assert!(serde_json::from_value::<ResultResponse>(result).is_err());
    let events: Vec<Value> = fs::read_to_string(directory.join("events.jsonl"))?
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<_>>()?;
    fs::remove_file(directory.join("state.json"))?;
    fs::remove_file(directory.join("events.jsonl"))?;

    let mut exported = read_export("export.json")?;
    let timestamp = exported
        .as_object_mut()
        .unwrap()
        .remove("exported_at")
        .unwrap();
    let timestamp = timestamp.as_str().unwrap();
    let db = rusqlite::Connection::open(runs.join("runs.sqlite"))?;
    let parsed: String = db.query_row(
        "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', ?1)",
        [timestamp],
        |row| row.get(0),
    )?;
    assert_eq!(timestamp, parsed);
    assert!(!directory.join("state.json").exists());
    assert!(!directory.join("events.jsonl").exists());
    assert_eq!(
        exported,
        json!({
            "format": "urn:xgovernor:run-record:1",
            "run": state, "request": projection("config.json")?, "usage": projection("usage.json")?,
            "result": projection("result.json")?, "failure": failure, "events": events,
            "selection": projection("selection.json")?, "patch": result_patch, "patch_view": patch_view,
            "cleanup": projection("cleanup.json")?,
            "omitted": [{"artifact_id":"workspace.tar","bytes":7,"reason":"binary"}],
        })
    );
    let output_path = root.path().join("export.json");
    assert_eq!(
        fs::metadata(&output_path)?.permissions().mode() & 0o777,
        0o600
    );
    let saved = fs::read(&output_path)?;
    assert!(!export("export.json")?.status.success());
    assert_eq!(fs::read(output_path)?, saved);

    settings["export_max_bytes"] = json!(patch_bytes - 1);
    fs::write(&config, serde_json::to_vec(&settings)?)?;
    let limited = read_export("limited.json")?;
    assert_eq!(limited["patch"], Value::Null);
    assert_eq!(
        limited["omitted"],
        json!([
            {"artifact_id":"selected.patch","bytes":patch_bytes,"reason":"size_limit"},
            {"artifact_id":"workspace.tar","bytes":7,"reason":"binary"},
        ])
    );
    for artifact in [
        "selection.json",
        "cleanup.json",
        "selected.patch",
        "workspace.tar",
    ] {
        let link = directory.join(artifact);
        let target = root.path().join(artifact);
        fs::rename(&link, &target)?;
        symlink(target, link)?;
    }
    settings["export_max_bytes"] = json!(patch_bytes);
    fs::write(&config, serde_json::to_vec(&settings)?)?;
    let linked = read_export("linked.json")?;
    for field in ["selection", "cleanup", "patch"] {
        assert_eq!(linked[field], Value::Null);
    }
    assert_eq!(linked["patch_view"]["status"], "damaged");
    assert_eq!(
        linked["omitted"],
        json!([{"artifact_id":"selected.patch","bytes":0,"reason":"damaged"}])
    );
    fs::write(directory.join("config.json"), b"{broken")?;
    let refused = export("invalid.json")?;
    assert!(!refused.status.success());
    let unsupported = format!("Unsupported run record ({run_id})");
    assert!(String::from_utf8_lossy(&refused.stderr).contains(&unsupported));
    Ok(())
}

#[test]
fn explicit_pending_export_checks_registration_integrity_and_destination(
) -> orchestration_run_manager::Result<()> {
    use orchestration_contract::event::EventSource;
    let root = tempfile::tempdir()?;
    let runs = root.path().join("runs");
    let (manager, id) = start(&runs)?;
    let db = rusqlite::Connection::open(runs.join("runs.sqlite"))?;
    let event = serde_json::from_value(json!({"type":"extension","payload":{
        "namespace":"mcts","version":"1","schema":"urn:xgovernor:mcts:events:1","name":"node_stage",
        "data":{"node_id":"a","state_ref":"s","stage":"pending_score"}
    }}))?;
    let source = EventSource {
        source: "algorithm".into(),
        source_sequence: 1,
    };
    manager.record_event(&id, source, event)?;
    db.execute(
        "UPDATE events SET event=json_set(event,'$.candidate',json(?1)) WHERE run_id=?2 AND source='algorithm'",
        rusqlite::params![
            json!({"candidate_id":"a","state_ref":"s","status":"pending"}).to_string(),
            id
        ],
    )?;
    let patch = "--- a/a\n+++ b/a\n@@ -1 +1 @@\n-old\n+candidate\n";
    let bytes = patch.len() as u64;
    let hash = "b3c57cf4dc1c9e936ea1ebf286b0a14005159d7a8e6fea0a45f6a07d9c7da011";
    let sequence: u64 = db.query_row(
        "SELECT sequence FROM events WHERE source='algorithm'",
        [],
        |r| r.get(0),
    )?;
    manager.record_event(&id, EventSource {source:"candidate_artifact".into(),source_sequence:1},
        orchestration_contract::event::EventPayload::observation("run-manager","candidate_artifact",
            json!({"pending_sequence":sequence,"pending_source_sequence":1,"node_id":"a","state_ref":"s","sha256":hash,
                   "bytes":bytes,"complete":true})))?;
    db.execute(
        "INSERT INTO pending_candidates VALUES(?1,'a','s',1,?2,?3,?4,NULL)",
        rusqlite::params![id, bytes, hash, patch.as_bytes()],
    )?;
    let config = root.path().join("config.json");
    let out = root.path().join("candidate.json");
    let export = |max, secret: &str| -> std::io::Result<bool> {
        let settings = json!({"runs_dir":"runs","algorithms_dir":"unused","export_max_bytes":max});
        fs::write(&config, settings.to_string())?;
        Ok(Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .env("MCTS_OWN_E2B_KEY", secret)
            .arg("--config")
            .arg(&config)
            .args(["export", &id, "--pending", "a", "--output"])
            .arg(&out)
            .output()?
            .status
            .success())
    };
    let conflict = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .args([
            "export",
            &id,
            "--pending",
            "a",
            "--candidate",
            "b",
            "--output",
            "unused",
        ])
        .output()?;
    assert_eq!(conflict.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("--candidate"));
    assert!(!export(bytes, "")?);
    manager.finish(&id, RunStatus::Failed, CleanupStatus::Complete, None)?;
    assert!(!export(bytes - 1, "")?);
    assert!(!export(bytes, "candidate")?);
    assert!(manager.export_pending(&id, "missing", &out, None).is_err());
    let mut other = manager.request(&id)?;
    other.start_key = "other".into();
    let other = manager.start_run(other)?.run_id;
    manager.claim(&other)?;
    manager.finish(&other, RunStatus::Failed, CleanupStatus::Complete, None)?;
    assert!(manager.export_pending(&other, "a", &out, None).is_err());
    assert!(!out.exists());
    let record = root.path().join("record.json");
    manager.export_run(&id, &record, None)?;
    assert!(!fs::read_to_string(&record)?.contains("+candidate"));
    symlink(&record, &out)?;
    assert!(!export(bytes, "")?);
    fs::remove_file(&out)?;
    assert!(export(bytes, "")?);
    assert_eq!(fs::metadata(&out)?.permissions().mode() & 0o777, 0o600);
    let saved: Value = serde_json::from_slice(&fs::read(&out)?)?;
    assert_eq!(
        saved,
        json!({"run_id":id,"node_id":"a","status":"unscored","selected":false,
        "bytes":bytes,"sha256":hash,"patch":patch})
    );
    assert!(!export(bytes, "")?);
    fs::remove_file(&out)?;
    db.execute("UPDATE pending_candidates SET state_ref='other'", [])?;
    assert!(!export(bytes, "")?);
    db.execute("UPDATE pending_candidates SET state_ref='s'", [])?;
    db.execute("UPDATE pending_candidates SET sha256='wrong'", [])?;
    assert!(!export(bytes, "")?);
    assert!(!out.exists());
    Ok(())
}

#[test]
fn damaged_selection_preserves_the_same_partial_result_in_exports(
) -> orchestration_run_manager::Result<()> {
    let root = tempfile::tempdir()?;
    let (manager, id) = start(root.path())?;
    let selection = manager.run_directory(&id)?.join("selection.json");
    fs::write(&selection, r#"{"answer":"verified","limitations":[]}"#)?;
    manager.finish(
        &id, RunStatus::Completed, CleanupStatus::Complete,
        Some(serde_json::from_value(json!({
            "summary":"checked", "answer":"verified", "stop_reason":"completed",
            "artifacts":[{"artifact_id":"selection.json","kind":"selection","media_type":"application/json"}],
            "limitations":[],
        }))?),
    )?;
    fs::write(selection, b"{broken")?;
    let view = manager.result_run(ResultRequest { run_id: id.clone() })?;
    let output = root.path().join("record.json");
    manager.export_run(&id, &output, None)?;
    let exported: Value = serde_json::from_slice(&fs::read(output)?)?;
    assert_eq!(exported["failure"]["code"], "artifact_damaged");
    assert_eq!(exported["failure"], json!(view.failure));
    assert_eq!(exported["result"], json!(view.result));
    assert_eq!(exported["result"]["summary"], "checked");
    assert!(exported["selection"].is_null());
    Ok(())
}

#[test]
fn terminal_queries_and_follow_agree_over_cli_and_stdio() -> orchestration_run_manager::Result<()> {
    use std::io::{BufRead, BufReader, Write};
    use std::process::Stdio;

    let root = tempfile::tempdir()?;
    let (manager, id) = start(&root.path().join("runs"))?;
    let selection = manager.run_directory(&id)?.join("selection.json");
    fs::write(
        &selection,
        json!({"answer":"verified answer","limitations":[]}).to_string(),
    )?;
    manager.account_usage(
        &id,
        Usage {
            tokens: 17,
            token_usage_incomplete: true,
            ..Usage::default()
        },
    )?;
    manager.finish(
        &id,
        RunStatus::Completed,
        CleanupStatus::Complete,
        Some(serde_json::from_value(json!({
            "summary":"checked", "answer":"verified answer", "stop_reason":"completed",
            "artifacts":[{"artifact_id":"selection.json","kind":"selection","media_type":"application/json"}], "limitations":[],
        }))?),
    )?;
    let config = root.path().join("config.json");
    fs::write(
        &config,
        json!({"runs_dir":"runs","algorithms_dir":"unused"}).to_string(),
    )?;
    let command = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_xg-go"));
        cmd.arg("--config").arg(&config).env_remove("XG_GO_MCP_URL");
        cmd
    };
    let mut server = command()
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut replies = BufReader::new(server.stdout.take().unwrap()).lines();
    let mut cursor = Value::Null;
    let mut report = Value::Null;
    for (index, verb) in ["status", "result", "follow", "result", "follow"]
        .into_iter()
        .enumerate()
    {
        if index == 3 {
            fs::remove_file(&selection)?;
        }
        writeln!(
            server.stdin.as_mut().unwrap(),
            "{}",
            json!({
                "jsonrpc":"2.0", "id":index, "method":"tools/call",
                "params":{"name":format!("run_{verb}"),"arguments":{"run_id":id}}
            })
        )?;
        let response: Value = serde_json::from_str(&replies.next().unwrap()?)?;
        let reply = &response["result"];
        assert_eq!(reply["isError"], false, "{reply}");
        let value = &reply["structuredContent"]["result"];
        if verb == "follow" {
            assert_eq!(value["terminal"], true);
            assert_eq!(value["next_sequence"], cursor);
            assert_eq!(value["finished"], report);
        } else {
            let output = command().args([verb, &id, "--json"]).output()?;
            assert!(output.status.success(), "{:?}", output.stderr);
            assert_eq!(&serde_json::from_slice::<Value>(&output.stdout)?, value);
            if verb == "status" {
                cursor = value["next_sequence"].clone();
            } else {
                report = reply["content"][0]["text"].clone();
                let text = report.as_str().unwrap();
                assert!(text.to_ascii_lowercase().contains("partial"));
                if selection.exists() {
                    assert!(text.contains("verified answer"));
                } else {
                    assert_eq!(value["failure"]["code"], "artifact_missing");
                    assert_eq!(value["run"]["status"], "completed");
                    assert_eq!(value["usage"]["tokens"], 17);
                    assert_eq!(value["result"]["summary"], "checked");
                    assert!(text.contains("selection.json"));
                }
            }
        }
    }
    assert!(server.wait()?.success());
    Ok(())
}
