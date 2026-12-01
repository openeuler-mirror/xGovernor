use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_contract::run::{ResultRequest, RunStatus};
use orchestration_run_manager::Result;
use session_contract::{SessionExecRequest, SessionLeaseClaim, SessionTurnRequest};
use session_core::{SecurityContext, SessionDomainError, SessionSubmission};
use uuid::Uuid;

use super::{
    application::SessionRunApplication,
    preparation_store::{Feedback, Preparation},
};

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

impl SessionRunApplication {
    pub(super) async fn deliver(
        &self,
        job: &mut Preparation,
        ctx: &SecurityContext,
        lease: &SessionLeaseClaim,
    ) -> Result<()> {
        let Some(receipt) = &job.receipt else {
            return Ok(());
        };
        let run_id = receipt.run_id.clone();
        let result = self.entry.service.manager.result_run(ResultRequest {
            run_id: run_id.clone(),
        })?;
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
        let mut command = vec![
            "/usr/bin/python3".into(),
            "-I".into(),
            "-c".into(),
            WRITE_FEEDBACK.into(),
            run_id.clone(),
            STANDARD.encode(summary),
        ];
        let patch = match self.entry.service.manager.hosted_selected_patch(&result) {
            Ok(patch) => patch,
            Err(error) => {
                tracing::warn!(preparation = %job.id, %error, "hosted patch could not be verified");
                job.feedback = Feedback::Undelivered {
                    reason: "registered patch was unavailable or outside the feedback limits"
                        .into(),
                };
                return Ok(());
            }
        };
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
        record_summary_submission(job, outcome);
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

fn record_summary_submission(
    job: &mut Preparation,
    outcome: std::result::Result<SessionSubmission, SessionDomainError>,
) {
    match outcome {
        Ok(submission) => {
            job.feedback = Feedback::Delivered {
                turn_id: submission.receipt.turn_id,
            };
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_entry::preparation_store::PreparationStore;
    use orchestration_contract::run::StartResponse;
    use serde_json::json;
    use session_contract::{SessionAcceptedInputKind, SessionSubmitReceipt};

    #[test]
    fn unavailable_summary_submission_remains_scheduled_for_retry() {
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
                        run_id: "run".into(),
                        status: RunStatus::Accepted,
                    }),
                    rejection: None,
                    checkpoint_retired: true,
                    feedback: Feedback::Pending,
                    waiting: None,
                },
                "writer",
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
            record_summary_submission(&mut job, Err(error));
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
        );
        store.save(&job).unwrap();
        assert!(store.pending().unwrap().is_empty());
        let recorded = store.by_run("run").unwrap().unwrap();
        assert!(
            matches!(recorded.feedback, Feedback::Delivered { turn_id } if turn_id == "summary-turn")
        );
    }
}
