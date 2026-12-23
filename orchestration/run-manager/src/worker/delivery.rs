//! Product patch filtering, artifact publication and final result delivery.
use super::*;

fn redact_result_text(result: &mut Value, secrets: &[String]) {
    fn scrub(value: Option<&mut Value>, secrets: &[String]) {
        if let Some(Value::String(text)) = value {
            *text = redact_text(std::mem::take(text), secrets);
        }
    }
    for key in ["answer", "summary"] {
        scrub(result.get_mut(key), secrets);
    }
    for (list, field) in [("candidates", "summary"), ("evidence", "content")] {
        if let Some(Value::Array(items)) = result.get_mut(list) {
            for item in items {
                scrub(item.get_mut(field), secrets);
            }
        }
    }
    if let Some(Value::Array(items)) = result.get_mut("limitations") {
        for item in items {
            scrub(Some(item), secrets);
        }
    }
}

impl Worker<'_> {
    pub(super) async fn deliver(&mut self, mut value: Value) -> Result<ExecutionOutcome> {
        redact_result_text(&mut value, &self.manager.secrets);
        let mut result = RunResult {
            changed_files: None,
            summary: value["summary"]
                .as_str()
                .unwrap_or("algorithm completed")
                .into(),
            answer: value["answer"].as_str().unwrap_or("").into(),
            stop_reason: value["stop_reason"].as_str().unwrap_or("completed").into(),
            selected_candidate_id: value["selected_candidate_id"].as_str().map(Into::into),
            artifacts: vec![
                artifact("selection.json", "selection", "application/json"),
                artifact("events.jsonl", "record", "application/x-ndjson"),
            ],
            continuation: None,
            limitations: serde_json::from_value(value["limitations"].clone()).unwrap_or_default(),
        };
        let failure = self
            .deliver_artifacts(&value, &mut result)
            .await
            .err()
            .map(|error| {
                let message = redact_text(
                    format!("selected-result delivery failed: {error}"),
                    &self.manager.secrets,
                );
                result.limitations.push(message.clone());
                message
            });
        value["limitations"] = serde_json::to_value(&result.limitations)?;
        self.write_json("selection.json", value).await?;
        for reference in result.artifacts.clone() {
            self.event(EventPayload::Artifact { reference }).await?;
        }
        Ok(match failure {
            Some(message) => ExecutionOutcome::Failed {
                message,
                result: Some(result),
            },
            None => ExecutionOutcome::Completed(result),
        })
    }

    async fn deliver_artifacts(&mut self, value: &Value, result: &mut RunResult) -> Result<()> {
        let branch = value["branch_id"]
            .as_str()
            .or_else(|| value["apply_plan"]["source_branch_id"].as_str());
        let state = value["state_id"]
            .as_str()
            .or_else(|| value["apply_plan"]["state_id"].as_str());
        let selected = if let Some(branch) = branch {
            if !self.resources.branches.contains(branch) {
                return Err("selected branch is not owned by run".into());
            }
            Some(branch.to_owned())
        } else if let Some(state) = state {
            if !self.resources.states.contains(state) {
                return Err("selected snapshot is not owned by run".into());
            }
            let context = self.mutation("selected");
            let request = self
                .request
                .config
                .fork_request(context.clone(), state.into(), true);
            let backend = self.backend.clone();
            let branch: Branch = serde_json::from_value(
                self.mutation_call("host.fork", &context, &backend, backend.fork(request))
                    .await?,
            )?;
            Some(branch.branch_id)
        } else {
            None
        };
        if let Some(branch_id) = selected {
            let patch = self
                .product_patch(self.backend.as_ref(), &branch_id, &self.root, None)
                .await?;
            if let Some(node) = result.selected_candidate_id.as_ref() {
                use sha2::{Digest, Sha256};
                let digest = format!("{:x}", Sha256::digest(&patch));
                let comparable = self.candidates.get(node).is_some_and(|c| {
                    Some(c.state.as_str()) == state && c.digest.as_ref() == Some(&digest)
                });
                self.event(EventPayload::observation(
                    "run-manager",
                    "selected_artifact",
                    json!({"node_id":node, "base_state_id": self.root, "sha256": digest,
                           "state_ref":state, "comparable":comparable}),
                ))
                .await?;
            }
            let path = self.directory.join("selected.patch");
            let (changed_files, patch_complete) = self
                .blocking(move || {
                    let text = std::str::from_utf8(&patch)?;
                    atomic_write(&path, &patch)?;
                    let files = crate::application::statistics(&path);
                    // Git numstat can silently skip a standalone Own Backend binary
                    // summary in a mixed diff. Hunk content always has a prefix.
                    let complete = text.is_empty()
                        || (files.as_ref().is_some_and(|files| !files.is_empty())
                            && !text.lines().any(|line| line.starts_with("Binary files ")));
                    Ok((files, complete))
                })
                .await?;
            result.changed_files = changed_files;
            result
                .artifacts
                .push(artifact("selected.patch", "patch", "text/x-diff"));
            let source = WorkspaceRef::Branch(branch_id);
            let request = ExportWorkspaceRequest {
                context: self.mutation("export"),
                source,
                run_directory: self.directory.to_string_lossy().into(),
                path: "workspace.tar".into(),
                max_bytes: self.config.export_max_bytes,
                include_vcs_metadata: false,
            };
            let backend = self.backend.clone();
            let exported = self
                .mutation_call(
                    "host.export_workspace",
                    &request.context.clone(),
                    &backend,
                    backend.export_workspace(request),
                )
                .await;
            match exported {
                Ok(summary) => {
                    self.write_json("workspace-summary.json", summary).await?;
                    result.artifacts.push(artifact(
                        "workspace.tar",
                        "workspace",
                        "application/x-tar",
                    ));
                }
                Err(error) if export_too_large(error.as_ref()) => {
                    if !patch_complete {
                        return Err("workspace archive exceeds export_max_bytes and selected.patch cannot be verified as complete (binary summary or unparseable patch)".into());
                    }
                    result
                        .limitations
                        .push("workspace archive omitted: it exceeds export_max_bytes".into());
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub(super) async fn product_patch(
        &self,
        backend: &dyn ExecutionBackend,
        branch_id: &str,
        base: &str,
        timeout_ms: Option<u64>,
    ) -> Result<Vec<u8>> {
        let patch = backend
            .diff(DiffRequest {
                context: CallContext {
                    timeout_ms,
                    ..self.context()
                },
                branch_id: branch_id.into(),
                base_state_id: base.into(),
            })
            .await?;
        self.filter_selected_patch(&patch.content).await
    }

    pub(super) async fn filter_selected_patch(&self, patch: &str) -> Result<Vec<u8>> {
        let algorithm = &self.request.config.algorithm;
        let mode = algorithm
            .parameters
            .get("task")
            .and_then(|task| task.get("mode"))
            .and_then(Value::as_str)
            .or(match &self.request.code_source {
                CodeSource::Task { task, .. } => Some(task.as_str()),
                _ => None,
            })
            .unwrap_or("generic");
        let mut command = Command::new(&self.config.python_executable);
        command
            .args(["-I", "-B", "-m", "xgovernor_tasks.common.patch_export"])
            .arg(mode)
            .current_dir(&self.directory)
            .env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn()?;
        let mut input = child.stdin.take().ok_or("patch filter stdin unavailable")?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or("patch filter stderr unavailable")?;
        let (write, output, stderr) = tokio::join!(
            async move { input.write_all(patch.as_bytes()).await },
            child.wait_with_output(),
            async move {
                let mut tail = StderrTail::default();
                let mut chunk = [0; 4096];
                loop {
                    let size = stderr.read(&mut chunk).await?;
                    if size == 0 {
                        return Ok::<_, std::io::Error>(tail);
                    }
                    tail.push(&chunk[..size]);
                }
            },
        );
        let output = output?;
        let stderr = stderr?;
        if !output.status.success() {
            let (tail, truncated) = stderr.diagnostic(&self.manager.secrets);
            if let Some(detail) = dependency_error(&tail, &self.config.python_executable) {
                return Err(std::io::Error::other(detail).into());
            }
            let mut detail = format!("task patch filter exited with {}", output.status);
            if truncated {
                detail.push_str(" (stderr truncated)");
            }
            if !tail.is_empty() {
                detail.push_str("\n");
                detail.push_str(&tail);
            }
            return Err(std::io::Error::other(detail).into());
        }
        write?;
        Ok(output.stdout)
    }
}

fn artifact(id: &str, kind: &str, media_type: &str) -> ArtifactRef {
    ArtifactRef {
        artifact_id: id.into(),
        kind: kind.into(),
        media_type: media_type.into(),
        expires_at: None,
    }
}
fn export_too_large(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    matches!(
        error.downcast_ref::<BackendError>(),
        Some(BackendError::Rejected {
            code: ErrorCode::ExportTooLarge,
            ..
        })
    )
}
