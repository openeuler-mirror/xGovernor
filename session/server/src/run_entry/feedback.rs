use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_contract::run::{PatchView, ResultRequest, RunStatus};
use orchestration_run_manager::Result;
use session_contract::{
    SessionEvent, SessionExecRequest, SessionLeaseClaim, SessionTurnOutcome, SessionTurnRequest,
};
use session_core::{SecurityContext, SessionDomainError, SessionSubmission};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::{
    application::SessionRunApplication,
    preparation_store::{Feedback, Preparation},
};

pub(super) const PATCH_LIMIT: u64 = 256 * 1024;
const MAX_SUMMARY_BYTES: usize = 16 * 1024;

// The sandbox's own workspace may contain symlinks. Perform writes relative
// to held directory descriptors and atomically replace regular files.
const WRITE_FEEDBACK: &str = r#"
import base64, os, stat, sys, uuid

root = os.open('.', os.O_DIRECTORY | os.O_RDONLY)
for part in ('.xg-go', 'runs', sys.argv[1]):
    try:
        os.mkdir(part, 0o700, dir_fd=root)
    except FileExistsError:
        pass
    child = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY, dir_fd=root)
    os.close(root)
    root = child

def store(name, data):
    try:
        current = os.stat(name, dir_fd=root, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        if not stat.S_ISREG(current.st_mode):
            raise ValueError('feedback destination is not a regular file')
    temporary = '.write-' + uuid.uuid4().hex
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=root)
    try:
        with os.fdopen(fd, 'wb') as output:
            output.write(data)
        os.replace(temporary, name, src_dir_fd=root, dst_dir_fd=root)
    finally:
        try:
            os.unlink(temporary, dir_fd=root)
        except FileNotFoundError:
            pass

if len(sys.argv) > 3:
    store('selected.patch', base64.b64decode(''.join(sys.argv[3:]), validate=True))
store('summary.txt', base64.b64decode(sys.argv[2], validate=True))
"#;

fn workspace_feedback_command(
    run_id: &str,
    mut summary: String,
    patch_view: PatchView,
    patch: Option<String>,
) -> Vec<String> {
    match patch_view {
        PatchView::Omitted { bytes } => summary.push_str(&format!(
            "Selected patch omitted from feedback ({bytes} bytes exceeds the size limit).\n"
        )),
        PatchView::Damaged => summary.push_str("The registered selected patch is unavailable.\n"),
        _ => {}
    }
    let mut command = vec![
        "/usr/bin/python3".into(),
        "-I".into(),
        "-c".into(),
        WRITE_FEEDBACK.into(),
        run_id.into(),
        STANDARD.encode(summary),
    ];
    if let Some(patch) = patch {
        // Stay below the per-argument Unix limit and provider transport limits.
        let encoded = STANDARD.encode(patch);
        if encoded.is_empty() {
            command.push(String::new());
        } else {
            command.extend(encoded.as_bytes().chunks(24 * 1024).map(|chunk| {
                std::str::from_utf8(chunk)
                    .expect("base64 is ASCII")
                    .to_owned()
            }));
        }
    }
    command
}

impl SessionRunApplication {
    pub(super) async fn deliver(
        self: &Arc<Self>,
        job: &mut Preparation,
        ctx: &SecurityContext,
        lease: &SessionLeaseClaim,
    ) -> Result<()> {
        let Some(receipt) = &job.receipt else {
            return Ok(());
        };
        let run_id = receipt.run_id.clone();
        let (result, patch) = self.entry.service.manager.result_with_patch(
            ResultRequest {
                run_id: run_id.clone(),
            },
            PATCH_LIMIT,
        )?;
        let status = match result.run.status {
            RunStatus::Completed => "completed",
            RunStatus::Cancelled => "cancelled",
            RunStatus::Failed => "failed",
            RunStatus::Interrupted => "interrupted",
            _ => return Ok(()),
        };
        if !self.check_delivery_source(job, ctx, lease).await? {
            return Ok(());
        }
        if Uuid::parse_str(&run_id).is_err() {
            return Err("invalid run identity for feedback".into());
        }
        let details = result
            .result
            .as_ref()
            .map_or(&result.run.summary, |value| &value.summary);
        let mut summary = format!(
            "xg-go run {run_id} {status}.\n\n{}\n",
            crate::httpserver::mcts_context::utf8_prefix(details, MAX_SUMMARY_BYTES)
        );
        if let Some(result) = &result.result {
            for artifact in result.artifacts.iter().filter(|artifact| {
                artifact.kind == "workspace" && artifact.artifact_id == "workspace.tar"
            }) {
                summary.push_str(&format!(
                    "Workspace archive in run storage: {}\n",
                    artifact.artifact_id
                ));
            }
        }
        let command = workspace_feedback_command(&run_id, summary, result.patch_view, patch);
        let write = self
            .sessions
            .exec_hosted_run_feedback(
                ctx,
                SessionExecRequest {
                    runtime_id: job.runtime_id.clone(),
                    command,
                    cwd: None,
                    env: Default::default(),
                    timeout_ms: Some(30_000),
                    lease: lease.clone(),
                },
                job.generation,
            )
            .await?;
        if write.exit_code != Some(0) || write.timed_out {
            job.waiting = Some("could not write feedback in the source workspace".into());
            return Ok(());
        }
        if !self.check_delivery_source(job, ctx, lease).await? {
            return Ok(());
        }
        job.feedback = Feedback::Submitting;
        self.store.save(job)?;
        let outcome = self
            .sessions
            .submit_hosted_run_feedback(
                ctx,
                SessionTurnRequest {
                    runtime_id: job.runtime_id.clone(),
                    text: format!(
                "xg-go run {run_id} {status}. Its summary is in .xg-go/runs/{run_id}/summary.txt. \
                 Tell the user the status briefly. Leave all workspace files as they are."
            ),
                    entry: Default::default(),
                    llm: None,
                    reasoning_effort: None,
                    client_request_id: Some(format!("mcts-result:{run_id}")),
                    ext: Default::default(),
                    lease: lease.clone(),
                },
                job.generation,
            )
            .await;
        if let Ok(submission) = outcome {
            let app = Arc::clone(self);
            let mut job = job.clone();
            tokio::spawn(async move {
                record_summary_submission(&mut job, Ok(submission)).await;
                if let Err(error) = app.store.save(&job) {
                    tracing::error!(preparation = %job.id, %error, "could not store summary turn outcome");
                }
            });
        } else {
            record_summary_submission(job, outcome).await;
        }
        Ok(())
    }

    async fn check_delivery_source(
        &self,
        job: &mut Preparation,
        ctx: &SecurityContext,
        lease: &SessionLeaseClaim,
    ) -> Result<bool> {
        match self
            .sessions
            .authorize_hosted_run(ctx, &job.runtime_id, job.generation, lease)
            .await
        {
            Ok(()) => Ok(true),
            Err(SessionDomainError::NotFound { .. }) => {
                job.feedback = Feedback::Undelivered {
                    reason: "source session closed or changed generation".into(),
                };
                Ok(false)
            }
            Err(
                SessionDomainError::LeaseConflict { .. } | SessionDomainError::LeaseRequired { .. },
            ) => {
                job.waiting = Some("waiting for the session writer lease".into());
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }
}

async fn record_summary_submission(
    job: &mut Preparation,
    outcome: std::result::Result<SessionSubmission, SessionDomainError>,
) {
    match outcome {
        Ok(submission) => {
            job.feedback = summary_turn_feedback(submission.events).await;
            job.waiting = None;
        }
        Err(error) => {
            let waiting = match error {
                SessionDomainError::Conflict { .. }
                | SessionDomainError::LeaseConflict { .. }
                | SessionDomainError::LeaseRequired { .. } => {
                    "waiting for an idle session with an authorized writer"
                }
                SessionDomainError::Unavailable { .. } | SessionDomainError::Timeout { .. } => {
                    "waiting for the source session to become reachable"
                }
                _ => "waiting to submit the summary to the source session",
            };
            tracing::debug!(preparation = %job.id, %error, "hosted feedback submission deferred");
            // A returned rejection can be retried. The next delivery attempt
            // revalidates the source generation and writer before submitting.
            job.feedback = Feedback::Pending;
            job.waiting = Some(waiting.into());
        }
    }
}

async fn summary_turn_feedback(events: Option<mpsc::Receiver<SessionEvent>>) -> Feedback {
    let mut reason = "summary turn has no observed terminal event".to_owned();
    if let Some(mut events) = events {
        while let Some(event) = events.recv().await {
            reason = match event {
                SessionEvent::TurnCompleted {
                    outcome: SessionTurnOutcome::Complete,
                    turn_id,
                    ..
                } => return Feedback::Delivered { turn_id },
                SessionEvent::TurnCompleted { outcome, .. } => {
                    format!("summary turn ended with {outcome:?}")
                }
                SessionEvent::TurnFailed { error, .. } => {
                    format!("{}: {}", error.code, error.message)
                }
                _ => continue,
            };
            break;
        }
    }
    Feedback::Undelivered { reason }
}

#[cfg(test)]
mod tests {
    #[test]
    fn oversized_patch_keeps_the_summary_in_the_workspace_write() {
        let workspace = tempfile::tempdir().unwrap();
        let command = workspace_feedback_command(
            "run",
            "interrupted".into(),
            PatchView::Omitted {
                bytes: PATCH_LIMIT + 1,
            },
            None,
        );
        let status = std::process::Command::new(&command[0])
            .args(&command[1..])
            .current_dir(workspace.path())
            .status()
            .unwrap();
        assert!(status.success());
        let feedback = workspace.path().join(".xg-go/runs/run");
        let summary = std::fs::read_to_string(feedback.join("summary.txt")).unwrap();
        assert!(summary.starts_with("interrupted"));
        assert!(summary.contains("Selected patch omitted"));
        assert!(!feedback.join("selected.patch").exists());
    }

    #[tokio::test]
    async fn summary_delivery_requires_a_successful_terminal() {
        let workspace = tempfile::tempdir().unwrap();
        let command = workspace_feedback_command(
            "run",
            "interrupted".into(),
            PatchView::Omitted {
                bytes: PATCH_LIMIT + 1,
            },
            None,
        );
        let status = std::process::Command::new(&command[0])
            .args(&command[1..])
            .current_dir(workspace.path())
            .status()
            .unwrap();
        assert!(status.success());
        let feedback = workspace.path().join(".xg-go/runs/run");
        let summary = std::fs::read_to_string(feedback.join("summary.txt")).unwrap();
        assert!(summary.starts_with("interrupted"));
        assert!(summary.contains("Selected patch omitted"));
        assert!(!feedback.join("selected.patch").exists());
        let completed = json!({"kind":"turn_completed","outcome":"complete",
            "runtime_id":"session","turn_id":"summary-turn"});
        let failed = json!({"kind":"turn_failed","error":{"code":"test","message":"failed"},
            "runtime_id":"session","turn_id":"summary-turn"});
        for (event, success) in [(completed, true), (failed, false)] {
            let (tx, rx) = mpsc::channel(1);
            let delivery = summary_turn_feedback(Some(rx));
            tokio::pin!(delivery);
            assert!(futures_util::poll!(&mut delivery).is_pending());
            tx.try_send(serde_json::from_value(event).unwrap()).unwrap();
            match delivery.await {
                Feedback::Delivered { turn_id } if success => assert_eq!(turn_id, "summary-turn"),
                Feedback::Undelivered { reason } if !success => assert_eq!(reason, "test: failed"),
                _ => panic!("unexpected summary delivery outcome"),
            }
        }
    }

    use super::*;
    use crate::run_entry::preparation_store::PreparationStore;
    use orchestration_contract::run::StartResponse;
    use serde_json::json;
    use session_contract::{SessionAcceptedInputKind, SessionSubmitReceipt};

    #[tokio::test]
    async fn unavailable_summary_submission_remains_scheduled_for_retry() {
        let directory = tempfile::tempdir().unwrap();
        let store = PreparationStore::open(&directory.path().join("sessions.sqlite")).unwrap();
        let budget = json!({"max_tokens": 1000, "max_time_ms": 30000});
        let request = serde_json::from_value(json!({
            "start_key": "review", "goal": "check feedback", "content": "",
            "code_source": {"kind": "snapshot", "state_id": "session_workspace"},
            "config": {
                "budget": budget, "network_policy": "offline",
                "backend": {"selection": "auto"},
                "requirements": {"capabilities": [], "isolation": "sandbox",
                                 "joint_snapshots": true, "independent_branches": true},
                "algorithm": {"namespace": "mcts", "version": "1", "schema": "1", "parameters": {}}
            },
            "approval": {"budget": budget}
        }))
        .unwrap();
        let mut job = store
            .admit(
                Preparation {
                    id: "preparation".into(),
                    runtime_id: "session".into(),
                    generation: 1,
                    request,
                    goal: None,
                    receipt: Some(StartResponse {
                        budget: serde_json::from_value(budget.clone()).unwrap(),
                        run_id: "run".into(),
                        status: RunStatus::Accepted,
                    }),
                    rejection: None,
                    checkpoint_retired: true,
                    feedback: Feedback::Pending,
                    waiting: None,
                },
                "writer",
                |_| Ok(()),
            )
            .unwrap()
            .unwrap();

        let db = rusqlite::Connection::open(directory.path().join("sessions.sqlite")).unwrap();
        db.execute(
            "INSERT INTO hosted_run_preparations VALUES('bad','writer','bad-run',1,0,'{')",
            [],
        )
        .unwrap();
        job.feedback = Feedback::Submitting;
        store.save(&job).unwrap();
        store.reconcile_uncertain_feedback().unwrap();
        assert!(matches!(
            store.by_run("run").unwrap().unwrap().feedback,
            Feedback::Undelivered { .. }
        ));
        assert!(store.by_run("bad-run").is_err());
        for error in [
            SessionDomainError::Unavailable {
                message: "runtime unreachable".into(),
            },
            SessionDomainError::Timeout {
                operation: "submit turn".into(),
                timeout_ms: 100,
            },
        ] {
            job.feedback = Feedback::Submitting;
            store.save(&job).unwrap();
            let diagnostic = error.to_string();
            record_summary_submission(&mut job, Err(error)).await;
            store.save(&job).unwrap();
            let mut pending = store.pending().unwrap();
            assert_eq!(
                pending.len(),
                1,
                "{diagnostic} must leave feedback eligible for retry"
            );
            let (retry, writer) = pending.pop().unwrap();
            assert!(matches!(retry.feedback, Feedback::Pending));
            assert_eq!(writer, "writer");
            job = retry;
        }

        let runtime_id = job.runtime_id.clone();
        record_summary_submission(
            &mut job,
            Ok(SessionSubmission {
                receipt: SessionSubmitReceipt {
                    runtime_id,
                    turn_id: "summary-turn".into(),
                    accepted_kind: SessionAcceptedInputKind::Turn,
                },
                events: None,
            }),
        )
        .await;
        store.save(&job).unwrap();
        assert!(store.pending().unwrap().is_empty());
        let recorded = store.by_run("run").unwrap().unwrap();
        assert!(matches!(recorded.feedback, Feedback::Undelivered { .. }));
    }
}
