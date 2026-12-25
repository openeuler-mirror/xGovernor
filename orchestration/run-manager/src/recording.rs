//! Private execution tape for a single run.
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use orchestration_contract::event::{EventPayload, EventSource, RunEvent};
use orchestration_contract::execution::*;
use orchestration_contract::run::RunStatus;
use serde::Serialize;
use serde_json::{json, Value};

pub(crate) struct RecordingBackend {
    inner: Arc<dyn ExecutionBackend>,
    run_id: String,
    secrets: Arc<Vec<String>>,
    order: AtomicU64,
    writer: Mutex<TapeWriter>,
    max_bytes: Option<u64>,
}

struct TapeWriter {
    file: File,
    clock: rusqlite::Connection,
    sequence: u64,
    bytes: u64,
    error: Option<&'static str>,
    sealed: bool,
}

#[derive(Serialize)]
pub(crate) struct RecordingReport {
    pub complete: bool,
    pub last_sequence: u64,
    pub reason: Option<&'static str>,
}

impl RecordingBackend {
    pub(crate) fn open(
        inner: Arc<dyn ExecutionBackend>,
        run_id: &str,
        directory: &Path,
        max_bytes: Option<u64>,
        secrets: Arc<Vec<String>>,
    ) -> crate::Result<Self> {
        let clock = rusqlite::Connection::open_in_memory()?;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join("execution-recording.raw.jsonl"))?;
        let recording = Self {
            inner,
            secrets,
            run_id: run_id.into(),
            order: AtomicU64::new(0),
            max_bytes,
            writer: Mutex::new(TapeWriter {
                file,
                clock,
                sequence: 0,
                bytes: 0,
                error: None,
                sealed: false,
            }),
        };
        recording.write(
            "opened",
            json!({"capabilities": recording.inner.capabilities()}),
        );
        Ok(recording)
    }

    pub(crate) fn finish(&self, status: RunStatus) -> RecordingReport {
        self.write("sealed", json!({"status": status}));
        let mut writer = self.writer.lock().unwrap();
        if writer.file.sync_data().is_err() {
            writer.error.get_or_insert("sync_failed");
        }
        RecordingReport {
            complete: writer.error.is_none(),
            last_sequence: writer.sequence,
            reason: writer.error,
        }
    }

    fn write(&self, name: &str, mut data: Value) {
        crate::redaction::value(&mut data, &self.secrets);
        let mut writer = self.writer.lock().unwrap();
        if writer.error.is_some() || writer.sealed {
            return;
        }
        let write = (|| -> crate::Result<()> {
            let timestamp = writer.clock.query_row(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
                [],
                |row| row.get(0),
            )?;
            let sequence = writer.sequence + 1;
            let line = RunEvent {
                run_id: self.run_id.clone(),
                sequence,
                source: EventSource {
                    source: "execution-recorder".into(),
                    source_sequence: sequence,
                },
                timestamp,
                event: EventPayload::Extension {
                    namespace: "run-manager".into(),
                    version: "1".into(),
                    schema: "urn:xgovernor:execution-recording:1".into(),
                    name: name.into(),
                    data,
                },
            };
            let mut bytes = serde_json::to_vec(&line)?;
            bytes.push(b'\n');
            let size = writer.bytes.saturating_add(bytes.len() as u64);
            if self.max_bytes.is_some_and(|limit| size > limit) {
                writer.error = Some("size_limit");
                return Ok(());
            }
            writer.file.write_all(&bytes)?;
            writer.sequence = sequence;
            writer.bytes = size;
            writer.sealed = name == "sealed";
            Ok(())
        })();
        if write.is_err() {
            writer.error = Some("write_failed");
        }
    }

    fn call(&self, method: &'static str, request: impl Serialize) -> Call<'_> {
        let mut request = json!(request);
        if method == "prepare_root" && request["root"]["workspace"]["kind"] == "package" {
            // The manifest carries the digest; the archive may contain local source.
            request["root"]["workspace"]
                .as_object_mut()
                .unwrap()
                .remove("content_base64");
        }
        Call {
            recorder: self,
            order: self.order.fetch_add(1, Ordering::Relaxed) + 1,
            started: Instant::now(),
            method,
            request,
            finished: false,
        }
    }
}

struct Call<'a> {
    recorder: &'a RecordingBackend,
    order: u64,
    started: Instant,
    method: &'static str,
    request: Value,
    finished: bool,
}

impl Call<'_> {
    fn complete(mut self, response: &impl Serialize) {
        let response = json!(response);
        let usage = match response["Ok"]["status"].as_str() {
            Some("completed" | "failed") => response["Ok"]["usage"].clone(),
            _ => Value::Null,
        };
        self.record(response, usage);
        self.finished = true;
    }

    fn record(&mut self, response: Value, usage: Value) {
        self.recorder.write(
            "call",
            json!({
                "order": self.order,
                "method": self.method,
                "request": self.request.take(),
                "response": response,
                "elapsed_us": self.started.elapsed().as_micros(),
                "usage": usage,
            }),
        );
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.record(json!({"abandoned": true}), Value::Null);
        }
    }
}

macro_rules! record_calls {
    ($($method:ident($request:ty) -> $output:ty),+ $(,)?) => {
        #[async_trait::async_trait]
        impl ExecutionBackend for RecordingBackend {
            fn capabilities(&self) -> BackendCapabilities {
                let call = self.call("capabilities", json!({}));
                let capabilities = self.inner.capabilities();
                call.complete(&Ok::<_, BackendError>(&capabilities));
                capabilities
            }

            $(
                async fn $method(&self, request: $request) -> BackendResult<$output> {
                    let call = self.call(stringify!($method), &request);
                    let result = self.inner.$method(request).await;
                    call.complete(&result);
                    result
                }
            )+

            fn take_turn_activity(&self, job_id: &str) -> Option<TurnActivity> {
                self.inner.take_turn_activity(job_id)
            }

            async fn wait_job(&self, context: CallContext, job_id: &str) -> BackendResult<JobState> {
                let call = self.call("wait_job", json!({"context": context, "job_id": job_id}));
                let result = self.inner.wait_job(context, job_id).await;
                call.complete(&result);
                result
            }

            async fn reconcile(&self, context: CallContext, operation: OperationIdentity) -> BackendResult<OperationResolution> {
                let call = self.call("reconcile", json!({"context": context, "operation": operation}));
                let result = self.inner.reconcile(context, operation).await;
                call.complete(&result);
                result
            }
        }
    };
}

record_calls! {
    prepare_root(PrepareRootRequest) -> Snapshot,
    renew_run_lease(RenewRunLeaseRequest) -> RunLease,
    reclaim_run(ReclaimRunRequest) -> RunReclaimed,
    export_workspace(ExportWorkspaceRequest) -> WorkspaceExported,
    snapshot(SnapshotRequest) -> Snapshot,
    fork(ForkRequest) -> Branch,
    agent_turn(AgentTurnRequest) -> JobReceipt,
    cancel_job(CancelJobRequest) -> CancelJobResponse,
    inspect(InspectRequest) -> Content,
    exec(ExecRequest) -> JobReceipt,
    file_read(FileReadRequest) -> FileContent,
    file_write(FileWriteRequest) -> FileWritten,
    diff(DiffRequest) -> Content,
    release(ReleaseRequest) -> Released,
}
