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
    reply.run = crate::summary(&reply.run, reply.failure.as_ref());
    entry["run"]["summary"] = reply.run.summary.clone().into();
    entry["display"] = handoff(&reply, client).into();
    Ok(entry)
}

fn handoff(reply: &ResultResponse, client: &impl RunClient) -> String {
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
        (Some(PatchApplication::NotAttempted), PatchView::Unregistered) => {
            patch = "Application not attempted.".into();
        }
        _ => {}
    }
    let cursor = reply.next_sequence;
    let mut lines = vec![match status {
        RunStatus::Completed => match &reply.failure {
            Some(error) => {
                let mut detail = format!("Task completed · Result incomplete\n{}", error.message);
                if !matches!(reply.patch_view, PatchView::Unregistered) {
                    detail.push_str(&format!("\n{patch}"));
                }
                detail
            }
            None => format!("Finished · Completed · {patch}"),
        },
        RunStatus::Interrupted if run.patch_application.is_some() => {
            format!("Interrupted: {reason}\n{patch}")
        }
        RunStatus::Interrupted => {
            format!("Interrupted: {reason}\nApplication unknown. Check the source workspace.")
        }
        RunStatus::Failed | RunStatus::Cancelled => {
            format!("{status:?}: {reason}\nThis run applied no changes to the source repository.")
        }
        _ => return format!("{status:?} · Run {id} · next_sequence={cursor}"),
    }];
    let saved = matches!(
        reply.patch_view,
        PatchView::Delivered { bytes: 1.. } | PatchView::Omitted { bytes: 1.. }
    );
    if saved
        && status == RunStatus::Failed
        && matches!(run.patch_application, Some(PatchApplication::NotAttempted))
    {
        lines.push(patch);
    }
    lines.push(format!("Cleanup: {:?}", run.cleanup));
    if reply.usage.token_usage_incomplete {
        lines.push(format!(
            "Partial token usage: at least {}",
            reply.usage.tokens
        ));
    }
    let result = reply.result.as_ref();
    fn recorded(text: Option<&str>) -> &str {
        text.filter(|s| !s.is_empty()).unwrap_or("not recorded")
    }
    if status == RunStatus::Completed {
        if let Some(extra) = result
            .and_then(|r| reason.strip_prefix(&r.summary))
            .and_then(|s| s.strip_prefix('\n'))
        {
            lines.push(extra.into());
        }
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
    if (status == RunStatus::Completed && reply.failure.is_none())
        || answer.is_some_and(|s| !s.is_empty())
    {
        let answer = recorded(answer);
        lines.push(format!("\nSelected agent's final answer:\n{answer}"));
    }
    lines.join("\n")
}
