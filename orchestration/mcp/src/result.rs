use crate::follow::{patch_line, patch_message};
use crate::RunClient;
use orchestration_contract::run::*;
use serde_json::Value;

fn retrieval(client: &impl RunClient, id: &str) -> String {
    match client.local_runs_dir() {
        Some(_) => format!("xg-go result {id}"),
        _ => format!("run_result {}", serde_json::json!({"run_id":id})),
    }
}

pub(crate) fn unavailable(
    client: &impl RunClient,
    id: &str,
    status: RunStatus,
    error: &str,
) -> String {
    format!(
        "{status:?} · Run {id}\nResult unavailable: {error}\nRetry: {}",
        retrieval(client, id)
    )
}

pub async fn query(client: &impl RunClient, request: ResultRequest) -> Result<Value, String> {
    let mut entry = client.result_entry(request).await?;
    let mut reply: ResultResponse =
        serde::Deserialize::deserialize(&entry).map_err(|e: serde_json::Error| e.to_string())?;
    reply.run = crate::query::summary(&reply.run, reply.failure.as_ref());
    entry["run"]["summary"] = reply.run.summary.clone().into();
    entry["display"] = handoff(&reply, client, &entry["writeback"]).into();
    Ok(entry)
}

fn handoff(reply: &ResultResponse, client: &impl RunClient, writeback: &Value) -> String {
    let run = &reply.run;
    let id = &run.run_id;
    let status = run.status;
    let reason = &run.summary;
    let directory = client.local_runs_dir().map(|dir| dir.join(id));
    let mut patch = patch_line(run, &reply.patch_view, directory.as_deref());
    match (&run.patch_application, &reply.patch_view) {
        (Some(fact), PatchView::Damaged) => {
            let recorded = match fact {
                PatchApplication::Applied { .. } => patch_message(fact, None),
                PatchApplication::Failed { reason, .. } => format!("Patch not applied: {reason}"),
                PatchApplication::NotAttempted => "Application not attempted".into(),
            };
            patch = format!("{recorded}. Patch unavailable.");
        }
        (
            Some(PatchApplication::NotAttempted),
            PatchView::Delivered { bytes: 1.. } | PatchView::Omitted { .. },
        ) if status != RunStatus::Failed => patch
            .push_str(". Only local Git sources with the worktree backend apply automatically."),
        _ => {}
    }
    let cursor = reply.next_sequence;
    let mut lines = vec![match status {
        RunStatus::Completed => format!("Finished · Completed · {patch}"),
        RunStatus::Interrupted if run.patch_application.is_some() => {
            format!("Interrupted: {reason}\n{patch}")
        }
        // Worktree admission requires a local Git checkout.
        RunStatus::Interrupted if run.backend == Some(BackendKind::Worktree) => {
            format!("Interrupted: {reason}\nApplication unknown. Check the source workspace.")
        }
        RunStatus::Failed | RunStatus::Cancelled | RunStatus::Interrupted => {
            format!("{status:?}: {reason}\nThis run applied no changes to the source repository.")
        }
        _ => return format!("{status:?} · Run {id} · next_sequence={cursor}"),
    }];
    let saved = matches!(
        reply.patch_view,
        PatchView::Delivered { bytes: 1.. } | PatchView::Omitted { bytes: 1.. }
    );
    if directory.is_none() && saved {
        lines.push("Server artifact: selected.patch (open in the authorized run viewer).".into());
    } else if saved
        && status == RunStatus::Failed
        && matches!(run.patch_application, Some(PatchApplication::NotAttempted))
    {
        lines.push(patch);
    }
    if !writeback.is_null() {
        let delivery = &writeback["delivery"];
        let waiting = writeback["waiting"].as_str().unwrap_or("in progress");
        let reason = delivery["reason"].as_str().unwrap_or("unknown reason");
        let state = match delivery["status"].as_str() {
            Some("delivered") => "delivered".into(),
            Some("undelivered") => format!("failed ({reason})"),
            _ => format!("waiting ({waiting})"),
        };
        let copy = if saved && writeback["patch_delivery"]["status"] == "delivered" {
            format!(". Patch copy: .xg-go/runs/{id}/selected.patch (delivery only)")
        } else {
            String::new()
        };
        lines.push(format!("Session feedback: {state}{copy}"));
    }
    lines.push(format!("Cleanup: {:?}", run.cleanup));
    let result = reply.result.as_ref();
    fn recorded(text: Option<&str>) -> &str {
        text.filter(|s| !s.is_empty()).unwrap_or("not recorded")
    }
    if status == RunStatus::Completed {
        lines.push(format!("Goal: {}", reply.goal));
        match result.and_then(|r| r.changed_files.as_deref()) {
            Some([]) => lines.push("Changed files: none".into()),
            Some(files) => {
                lines.push("Changed files:".into());
                for file in files {
                    let counts = match (file.added, file.deleted) {
                        (Some(a), Some(d)) => format!("+{a} / -{d}"),
                        _ => "binary, line counts unavailable".into(),
                    };
                    lines.push(format!("  {:?} ({counts})", file.path));
                }
            }
            None => lines.push("Changed files: not recorded".into()),
        }
        let selected = result
            .and_then(|r| r.selected_candidate_id.as_deref())
            .unwrap_or("none");
        lines.push(format!("Selected: {selected}"));
        match &reply.verification {
            Some(v) => lines.push(format!(
                "Selected branch verification (score {}, {}):\n{}",
                v.score,
                v.evaluation_version,
                recorded(v.test_report.as_deref())
            )),
            None => lines.push("Selected branch verification: not recorded".into()),
        }
    }
    lines.push(format!(
        "Run: {id}\nGet the result: {}",
        retrieval(client, id)
    ));
    let answer = result.map(|r| r.answer.as_str());
    if status == RunStatus::Completed || answer.is_some_and(|s| !s.is_empty()) {
        let answer = recorded(answer);
        lines.push(format!("\nSelected agent's final answer:\n{answer}"));
    }
    lines.join("\n")
}
