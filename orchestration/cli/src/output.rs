use orchestration_contract::run::{ListResponse, PatchView, ResultResponse, RunSummary};
use orchestration_mcp::follow::{failure_reason, failure_summary, solution, Follow};
use orchestration_run_manager::{Result, Usage};
use serde_json::Value;

pub use orchestration_mcp::follow::first_line;

pub fn preview(value: &Value) -> String {
    let workspace = value.get("workspace").unwrap_or(value);
    let manifest = &workspace["manifest"];
    let parameters = value["parameters"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut lines = vec![
        format!(
            "Goal: {}",
            first_line(value["goal"].as_str().unwrap_or("—"))
        ),
        format!("Algorithm: {}", value["algorithm"].as_str().unwrap_or("—")),
        format!(
            "Parameters: {}",
            if parameters.is_empty() {
                "defaults"
            } else {
                &parameters
            }
        ),
        format!(
            "Backend: {}",
            workspace["workspace_approval"]["backend"]
                .as_str()
                .or_else(|| value["backend"].as_str())
                .unwrap_or("auto")
        ),
    ];
    if let Some(files) = manifest["files"].as_array() {
        const VISIBLE_FILES: usize = 12;
        lines.push(format!(
            "Upload: {} files, {} bytes",
            files.len(),
            manifest["content_bytes"]
        ));
        lines.extend(files.iter().take(VISIBLE_FILES).filter_map(|file| {
            file["path"]
                .as_str()
                .map(|path| format!("  {}", first_line(path)))
        }));
        if files.len() > VISIBLE_FILES {
            lines.push(format!("  … {} more files", files.len() - VISIBLE_FILES));
        }
    }
    if let Some(paths) = workspace["uninitialized_submodules"]
        .as_array()
        .or_else(|| manifest["uninitialized_submodules"].as_array())
    {
        lines.push("Uninitialized submodules:".into());
        lines.extend(
            paths
                .iter()
                .filter_map(Value::as_str)
                .map(|path| format!("  {}", first_line(path))),
        );
        if let Some(hint) = workspace["submodule_hint"].as_str() {
            lines.push(hint.into());
        }
    }
    lines.join("\n")
}

pub fn run(value: &Value) {
    if let Some(id) = value["run_id"].as_str() {
        println!("Run {id} accepted");
    } else {
        println!("{}", preview(value));
        println!(
            "Confirmation required. Rerun interactively or use --json for the confirmation details."
        );
    }
}

fn summary(run: &RunSummary, detail: &str) -> String {
    let status = format!("{:?}", run.status);
    let detail = first_line(detail);
    if detail.is_empty() || detail.eq_ignore_ascii_case(&status) {
        format!("{} · {status}", run.run_id)
    } else {
        format!("{} · {status} · {detail}", run.run_id)
    }
}

fn solution_summary(answer: &str) -> String {
    const MAX_LINES: usize = 3;
    let mut lines = Vec::new();
    let mut fence: Option<(u8, usize)> = None;
    let mut truncated = false;
    for line in solution(answer).lines().map(str::trim) {
        if let Some((marker, length)) = fence {
            let count = line.bytes().take_while(|&b| b == marker).count();
            if count >= length && line[count..].is_empty() {
                fence = None;
            }
            continue;
        }
        if line.starts_with("```") || line.starts_with("~~~") {
            let marker = line.as_bytes()[0];
            let length = line.bytes().take_while(|&b| b == marker).count();
            fence = Some((marker, length));
            truncated = true;
        } else if !line.is_empty() {
            if lines.len() == MAX_LINES {
                truncated = true;
                break;
            }
            lines.push(line.replace('`', ""));
        }
    }
    let mut summary = first_line(&lines.join(" "));
    if truncated && !summary.ends_with('…') {
        if !summary.is_empty() {
            summary.push(' ');
        }
        summary.push('…');
    }
    if summary.is_empty() {
        summary.push('—');
    }
    summary
}

pub async fn list(client: &impl orchestration_mcp::RunClient, value: Value) -> Result<()> {
    let page: ListResponse = serde_json::from_value(value)?;
    for run in page.runs {
        let reason = failure_reason(client, &run).await;
        println!(
            "{}",
            summary(&run, reason.as_deref().unwrap_or(&run.summary))
        );
    }
    if let Some(cursor) = page.next_cursor {
        println!("Next page: --cursor {cursor}");
    }
    Ok(())
}

pub async fn result(
    client: &crate::start::McpEntry,
    response: ResultResponse,
    elapsed: Option<String>,
) -> Result<()> {
    let run = &response.run;
    let Some(result) = response.result.filter(|_| response.failure.is_none()) else {
        let detail = response
            .failure
            .as_ref()
            .map_or(&run.summary, |failure| &failure.message);
        println!("{}", summary(run, &failure_summary(detail)));
        return Ok(());
    };
    println!("{}", summary(run, &result.summary));
    println!(
        "Selected: {}",
        result.selected_candidate_id.as_deref().unwrap_or("none")
    );
    println!("Solution: {}", solution_summary(&result.answer));
    let elapsed = match elapsed {
        Some(elapsed) => elapsed,
        None => {
            let mut follow = Follow::default();
            let page = follow.read(client, &run.run_id, None).await?;
            follow.elapsed(page.terminal)
        }
    };
    println!("Elapsed: {elapsed}");
    let directory = client.config.runs_dir.join(&run.run_id);
    let tokens = std::fs::read(directory.join("usage.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Usage>(&bytes).ok());
    match tokens {
        Some(usage) if usage.token_usage_incomplete => {
            println!("Tokens: {} (partial)", usage.tokens)
        }
        Some(usage) => println!("Tokens: {}", usage.tokens),
        None => println!("Tokens: —"),
    }
    match response.patch_view {
        PatchView::Delivered { bytes: 0 } => println!("Patch: no changes"),
        PatchView::Delivered { .. } | PatchView::Omitted { .. } => {
            println!(
                "Patch: {} (saved for manual application)",
                directory.join("selected.patch").display()
            );
        }
        PatchView::Unregistered => println!("Patch: none"),
        PatchView::Damaged => println!("Patch: damaged"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::solution_summary;

    #[test]
    fn solution_preview_skips_fenced_code_and_joins_prose() {
        let answer = concat!(
            "Details outside the solution.\n<solution>Fixed `greet`.\n",
            "```python\ndef greet():\n    pass\n```\n",
            "Tests pass.\n~~~python\nassert greet()\n~~~\n</solution>",
        );
        assert_eq!(solution_summary(answer), "Fixed greet. Tests pass. …");
        assert_eq!(solution_summary("One\nTwo\nThree\nFour"), "One Two Three …");
        assert_eq!(solution_summary("```python\npass"), "…");
        assert_eq!(solution_summary(&"界".repeat(161)), "界".repeat(160) + "…");
    }
}
