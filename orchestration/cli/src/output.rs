use orchestration_contract::run::{ListResponse, PatchView, ResultResponse, RunSummary};
use orchestration_mcp::follow::{failure_reason, solution, Follow};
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
    lines.join("\n")
}

pub fn run(value: &Value) {
    if let Some(id) = value["run_id"].as_str() {
        println!("Run {id} accepted");
    } else {
        println!("{}", preview(value));
        println!("Confirmation required. Rerun interactively or use --json for the confirmation details.");
    }
}

fn summary(run: &RunSummary, detail: &str) -> String {
    format!("{} · {:?} · {}", run.run_id, run.status, first_line(detail))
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
        println!("{}", summary(run, detail));
        return Ok(());
    };
    println!("{}", summary(run, &result.summary));
    println!(
        "Selected: {}",
        result.selected_candidate_id.as_deref().unwrap_or("none")
    );
    for (index, line) in solution(&result.answer)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .take(3)
        .enumerate()
    {
        let label = if index == 0 { "Solution: " } else { "  " };
        println!("{label}{}", first_line(line));
    }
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
