use orchestration_contract::run::{ListResponse, RunSummary};
use orchestration_mcp::follow::{failure_reason, Follow};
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
            workspace["backend"]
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

pub async fn result(client: &crate::start::McpEntry, value: Value) -> Result<()> {
    println!("{}", value["display"].as_str().unwrap());
    if let Some(run) = value["run"]["run_id"]
        .as_str()
        .filter(|_| !value["result"].is_null())
    {
        let mut follow = Follow::default();
        let page = follow
            .progress(client, run, None, orchestration_mcp::MAX_PAGE_SIZE, None)
            .await?;
        usage(client, run, &follow.elapsed(page.terminal));
    }
    Ok(())
}

pub fn usage(client: &crate::start::McpEntry, run: &str, elapsed: &str) {
    println!("Elapsed: {elapsed}");
    let directory = client.config.runs_dir.join(run);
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
}
