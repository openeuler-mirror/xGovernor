//! Offline execution backend for recorded test scenarios.
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_contract::{
    event::{EventPayload, RunEvent},
    execution::*,
    run::*,
};
use orchestration_run_manager::{
    config::{BackendRegistration, Configuration},
    worker, RunManager,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Deserialize)]
struct Tape {
    capabilities: BackendCapabilities,
    calls: Vec<Step>,
    workspace_tar_base64: Option<String>,
    status: RunStatus,
}

#[derive(Deserialize)]
struct Step {
    order: usize,
    method: String,
    request: Value,
    response: Value,
}

#[derive(Default)]
struct Cursor {
    next: usize,
    jobs: BTreeSet<String>,
    mismatch: Option<String>,
}

struct Replay {
    tape: Tape,
    run_id: String,
    directory: PathBuf,
    cursor: Mutex<Cursor>,
}

fn internal(message: String) -> BackendError {
    BackendError::Rejected {
        code: ErrorCode::Internal,
        message,
    }
}

fn first_difference(expected: &Value, actual: &Value, path: &str) -> Option<String> {
    if expected == actual {
        return None;
    }
    match (expected, actual) {
        (Value::Object(left), Value::Object(right)) => {
            for key in left.keys().chain(right.keys()).collect::<BTreeSet<_>>() {
                let key_path = format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"));
                match (left.get(key), right.get(key)) {
                    (Some(left), Some(right)) => {
                        if let Some(difference) = first_difference(left, right, &key_path) {
                            return Some(difference);
                        }
                    }
                    (Some(left), None) => {
                        return Some(format!("{key_path}: expected {left}, missing"))
                    }
                    (None, Some(right)) => return Some(format!("{key_path}: unexpected {right}")),
                    (None, None) => unreachable!(),
                }
            }
        }
        (Value::Array(left), Value::Array(right)) if left.len() == right.len() => {
            for (index, (left, right)) in left.iter().zip(right).enumerate() {
                if let Some(difference) = first_difference(left, right, &format!("{path}/{index}"))
                {
                    return Some(difference);
                }
            }
        }
        _ => {}
    }
    Some(format!("{path}: expected {expected}, received {actual}"))
}

impl Replay {
    fn normalize(&self, method: &str, mut request: Value) -> Value {
        fn walk(value: &mut Value, run_id: &str, directory: &Path) {
            match value {
                Value::Object(fields) => {
                    for (key, child) in fields {
                        match key.as_str() {
                            "run_id" if child.as_str() == Some(run_id) => *child = json!("run"),
                            "run_directory"
                                if child.as_str().is_some_and(|p| Path::new(p) == directory) =>
                            {
                                *child = json!("$RUN_DIRECTORY");
                            }
                            "idempotency_key" => {
                                if let Some((prefix, number)) =
                                    child.as_str().and_then(|key| key.rsplit_once('-'))
                                {
                                    if matches!(
                                        prefix,
                                        "manager-lease"
                                            | "manager-root"
                                            | "manager-selected"
                                            | "manager-export"
                                            | "manager-reclaim"
                                    ) && number.parse::<u64>().is_ok_and(|n| n > 0)
                                    {
                                        *child = json!(prefix);
                                    }
                                }
                            }
                            _ => walk(child, run_id, directory),
                        }
                    }
                }
                Value::Array(values) => {
                    for child in values {
                        walk(child, run_id, directory);
                    }
                }
                _ => {}
            }
        }
        walk(&mut request, &self.run_id, &self.directory);
        if matches!(method, "diff" | "export_workspace")
            && request["timeout_ms"].as_u64().is_some_and(|n| n > 0)
        {
            request["timeout_ms"] = json!(1);
        }
        if method == "prepare_root" && request["root"]["workspace"]["kind"] == "package" {
            let package = request["root"]["workspace"].as_object_mut().unwrap();
            let archive_digest = package
                .remove("content_base64")
                .and_then(|value| STANDARD.decode(value.as_str()?).ok())
                .map(|bytes| orchestration_workspace_pack::digest(&bytes));
            if archive_digest
                .as_deref()
                .is_none_or(|digest| package["manifest"]["archive_sha256"].as_str() != Some(digest))
            {
                package.insert("content_base64".into(), json!("archive digest mismatch"));
            }
        }
        request
    }

    fn next<T: DeserializeOwned>(&self, method: &str, request: impl Serialize) -> BackendResult<T> {
        let actual = self.normalize(method, json!(request));
        let mut cursor = self.cursor.lock().unwrap();
        if let Some(error) = &cursor.mismatch {
            return Err(internal(error.clone()));
        }
        let expected = self.tape.calls.get(cursor.next);
        if expected.is_none_or(|row| row.method != method) {
            // Poll scheduling and redundant lease renewals depend on real network time.
            if method == "wait_job"
                && actual["job_id"]
                    .as_str()
                    .is_some_and(|id| cursor.jobs.contains(id))
                && self.tape.calls[cursor.next..]
                    .iter()
                    .any(|row| row.method == "wait_job" && row.request == actual)
            {
                return serde_json::from_value(json!({"status": "running"}))
                    .map_err(|error| internal(error.to_string()));
            }
            if method == "renew_run_lease" {
                if let Some(lease) = self.tape.calls[..cursor.next]
                    .iter()
                    .find(|row| row.method == "renew_run_lease" && row.request == actual)
                {
                    return decode(lease.response.clone());
                }
            }
        }
        let error = match expected {
            None => Some(format!("extra {method} after last call")),
            Some(expected) if expected.method != method => Some(format!(
                "call {} /method: expected {}, received {method}",
                expected.order, expected.method,
            )),
            Some(expected) => first_difference(&expected.request, &actual, "")
                .map(|difference| format!("call {} {method} {difference}", expected.order)),
        };
        if let Some(error) = error {
            cursor.mismatch = Some(error.clone());
            return Err(internal(error));
        }
        let row = expected.unwrap();
        cursor.next += 1;
        if matches!(method, "agent_turn" | "exec") {
            if let Some(job) = row.response["Ok"]["job_id"].as_str() {
                cursor.jobs.insert(job.into());
            }
        }
        decode(row.response.clone())
    }

    fn verify_complete(&self) -> Result<(), String> {
        let cursor = self.cursor.lock().unwrap();
        if let Some(error) = &cursor.mismatch {
            return Err(error.clone());
        }
        if let Some(row) = self.tape.calls.get(cursor.next) {
            return Err(format!(
                "call {} {} was not consumed",
                row.order, row.method
            ));
        }
        Ok(())
    }
}

fn decode<T: DeserializeOwned>(value: Value) -> BackendResult<T> {
    serde_json::from_value::<BackendResult<T>>(value)
        .map_err(|error| internal(format!("invalid recorded result: {error}")))?
}

macro_rules! replay_calls {
    ($($method:ident($request:ty) -> $output:ty),+ $(,)?) => {
        #[async_trait::async_trait]
        impl ExecutionBackend for Replay {
            fn capabilities(&self) -> BackendCapabilities {
                self.tape.capabilities.clone()
            }

            $(
                async fn $method(&self, request: $request) -> BackendResult<$output> {
                    self.next(stringify!($method), request)
                }
            )+

            async fn wait_job(&self, context: CallContext, job_id: &str) -> BackendResult<JobState> {
                self.next("wait_job", json!({"context": context, "job_id": job_id}))
            }

            async fn reconcile(&self, context: CallContext, operation: OperationIdentity) -> BackendResult<OperationResolution> {
                self.next("reconcile", json!({"context": context, "operation": operation}))
            }

            async fn export_workspace(&self, request: ExportWorkspaceRequest) -> BackendResult<WorkspaceExported> {
                let result = self.next("export_workspace", &request)?;
                if Path::new(&request.run_directory) != self.directory || request.path != "workspace.tar" {
                    return Err(internal("export destination is outside the replay fixture".into()));
                }
                let archive = self.tape.workspace_tar_base64.as_ref()
                    .ok_or_else(|| internal("fixture does not contain an export".into()))?;
                let bytes = STANDARD.decode(archive).map_err(|e| internal(e.to_string()))?;
                OpenOptions::new().write(true).create_new(true).open(self.directory.join("workspace.tar"))
                    .and_then(|mut file| file.write_all(&bytes)).map_err(|e| internal(e.to_string()))?;
                Ok(result)
            }
        }
    };
}

replay_calls! {
    prepare_root(PrepareRootRequest) -> Snapshot,
    renew_run_lease(RenewRunLeaseRequest) -> RunLease,
    reclaim_run(ReclaimRunRequest) -> RunReclaimed,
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

async fn execute_sample(scenario: &str, changed: bool) -> (Arc<Replay>, ResultResponse) {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../tests/replay");
    let fixture = here.join("data").join(format!("{scenario}.json"));
    assert!(Command::new("python3")
        .arg(here.join("clean.py"))
        .arg("--check")
        .arg(&fixture)
        .status()
        .unwrap()
        .success());
    let mut tape: Tape = serde_json::from_slice(&fs::read(fixture).unwrap()).unwrap();
    if scenario == "normal" {
        // A capable backend still receives the recorded turn without a reservation.
        tape.capabilities
            .capabilities
            .insert(Capability::AgentTurnTokenBudget);
    }
    let scratch = tempfile::tempdir().unwrap();
    let repo = scratch.path().join("repo");
    let runs = scratch.path().join("runs");
    fs::create_dir(&repo).unwrap();
    fs::write(repo.join("answer.txt"), "0\n").unwrap();
    for args in [["init", "-q"], ["add", "answer.txt"]] {
        assert!(Command::new("git")
            .current_dir(&repo)
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    let algorithms = if changed {
        let algorithms = scratch.path().join("algorithms");
        let sample = algorithms.join("replay-sample");
        fs::create_dir_all(&sample).unwrap();
        let script = include_str!("algorithms/replay-sample/__main__.py").replace(
            "input=run[\"goal\"]",
            "input=run[\"goal\"].replace(\"exactly READY\", \"exactly WAIT\")",
        );
        fs::write(sample.join("__main__.py"), script).unwrap();
        algorithms
    } else {
        here.join("algorithms")
    };
    let venv = scratch.path().join("venv");
    assert!(Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&venv)
        .status()
        .unwrap()
        .success());
    let python = venv.join("bin/python3");
    let site = Command::new(&python)
        .args([
            "-I",
            "-c",
            "import sysconfig; print(sysconfig.get_path('purelib'))",
        ])
        .output()
        .unwrap();
    assert!(site.status.success());
    let site = PathBuf::from(std::str::from_utf8(&site.stdout).unwrap().trim());
    let orchestration = here.join("../..").canonicalize().unwrap();
    for (source, package) in [("tasks", "xgovernor_tasks"), ("sdk", "xgovernor_sdk")] {
        symlink(orchestration.join(source), site.join(package)).unwrap();
    }
    let configuration: Configuration = serde_json::from_value(json!({
        "runs_dir": runs, "algorithms_dir": algorithms, "models": {}, "python_executable": python,
        "record_execution": scenario == "normal" && !changed, "job_timeout_ms": 200000,
        "limits":{"host_operation_timeout_ms":120000}, "export_max_bytes":268435456,
        "backends":[{"kind":"e2b","driver":"own","e2b":{"api_url":"https://invalid.invalid",
            "domain":"invalid.invalid","envd_scheme":"https","credential_ref":"env:unused","timeout_secs":600}}]
    })).unwrap();
    let mut request: StartRequest = serde_json::from_str(include_str!("scenario.json")).unwrap();
    request.content = scenario.into();
    if scenario != "normal" {
        request.config.budget.max_tokens = Some(if scenario == "budget" { 1 } else { 20_000 });
        request.config.budget.max_time_ms = Some(360_000);
        request.approval.budget = request.config.budget.clone();
    }
    let package = configuration
        .prepare_local_workspace(&repo, BackendKind::E2b, request.config.network_policy)
        .unwrap();
    let binding = package.binding_sha256().unwrap();
    for step in tape
        .calls
        .iter_mut()
        .filter(|step| step.method == "prepare_root")
    {
        let workspace = &mut step.request["root"]["workspace"];
        workspace["confirmation"] = json!(binding);
        workspace["manifest"]["target"]["configuration_fingerprint"] =
            json!(package.manifest().target.configuration_fingerprint);
    }
    request.code_source = CodeSource::LocalRepository { path: repo };
    request.approval.workspace = Some(WorkspaceApproval {
        digest: package.manifest().archive_sha256.clone(),
        manifest_ref: binding,
        backend: BackendKind::E2b,
    });
    let manager = RunManager::open(
        &runs,
        vec![BackendRegistration {
            kind: BackendKind::E2b,
            capabilities: tape.capabilities.clone(),
        }],
    )
    .unwrap();
    let receipt = manager.start_run(request).unwrap();
    if scenario == "normal" {
        assert_eq!(receipt.budget, Default::default());
    }
    let id = receipt.run_id;
    let replay = Arc::new(Replay {
        tape,
        run_id: id.clone(),
        directory: manager.run_directory(&id).unwrap(),
        cursor: Mutex::default(),
    });
    let execute = worker::execute(&manager, &configuration, replay.clone(), &id);
    let cancel = async {
        if scenario == "cancelled" {
            cancel_after_fork(&manager, &id).await;
        }
    };
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(execute, cancel)
    })
    .await
    .expect("replay exceeded test deadline");
    outcome.unwrap();
    let response = manager.result_run(ResultRequest { run_id: id }).unwrap();
    if !changed {
        replay.verify_complete().unwrap();
        assert_eq!(response.run.status, replay.tape.status);
        assert_eq!(response.run.cleanup, CleanupStatus::Complete);
    }
    if !changed && matches!(scenario, "normal" | "budget") {
        assert!(replay.directory.join("workspace.tar").is_file());
        assert!(fs::read_to_string(replay.directory.join("selected.patch"))
            .unwrap()
            .contains("+42"));
    } else {
        assert!(!replay.directory.join("workspace.tar").exists());
    }
    if scenario == "normal" && !changed {
        verify_recording(&replay.directory);
    } else {
        assert!(!replay
            .directory
            .join("execution-recording.raw.jsonl")
            .exists());
    }
    (replay, response)
}

async fn cancel_after_fork(manager: &RunManager, id: &str) {
    let mut next_sequence = 0;
    loop {
        let history = manager
            .status_run(StatusRequest {
                run_id: id.into(),
                after_sequence: next_sequence,
                limit: 100,
            })
            .unwrap();
        if history.events.iter().any(|event| {
            matches!(&event.event, EventPayload::Extension { name, data, .. }
                if name == "plugin.progress" && data["summary"] == "Waiting for cancellation")
        }) {
            let receipt = manager
                .cancel_run(CancelRequest {
                    run_id: id.into(),
                    reason: "user requested cancellation".into(),
                })
                .unwrap();
            assert_eq!(receipt.status, RunStatus::Cancelling);
            return;
        }
        assert!(matches!(
            history.run.status,
            RunStatus::Accepted | RunStatus::Running
        ));
        next_sequence = history.next_sequence;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn verify_recording(directory: &Path) {
    let path = directory.join("execution-recording.raw.jsonl");
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let recording = fs::read_to_string(path).unwrap();
    let events: Vec<_> = recording
        .lines()
        .map(|line| serde_json::from_str::<RunEvent>(line).unwrap().event)
        .collect();
    assert!(matches!(&events[0], EventPayload::Extension { name, .. } if name == "opened"));
    assert!(
        matches!(events.last(), Some(EventPayload::Extension { name, data, .. })
        if name == "sealed" && data["status"] == "completed")
    );
    assert!(events.iter().any(
        |event| matches!(event, EventPayload::Extension { name, data, .. }
        if name == "call" && data["method"] == "wait_job"
            && data["response"]["Ok"]["status"] == "completed"
            && data["usage"].as_object().is_some_and(|usage| !usage.is_empty())
            && data["elapsed_us"].is_u64())
    ));
}

#[tokio::test]
async fn recorded_workspace_finishes_offline() {
    let (_, response) = execute_sample("normal", false).await;
    assert_eq!(response.run.status, RunStatus::Completed);
    assert_eq!(
        response.result.unwrap().selected_candidate_id.as_deref(),
        Some("solution")
    );
}

#[tokio::test]
async fn changed_algorithm_request_reports_field_difference() {
    let (replay, response) = execute_sample("normal", true).await;
    let error = replay.verify_complete().unwrap_err();
    assert!(error.contains("agent_turn /input"), "{error}");
    eprintln!("{error}");
    assert_eq!(response.run.status, RunStatus::Failed);
}

#[tokio::test]
async fn failed_agent_turn_is_reported_offline() {
    let (_, response) = execute_sample("turn_failure", false).await;
    assert_eq!(response.run.status, RunStatus::Failed);
    assert!(response
        .failure
        .unwrap()
        .message
        .contains("opencode_turn_failed"));
}

#[tokio::test]
async fn exhausted_token_budget_still_delivers_selection() {
    let (_, response) = execute_sample("budget", false).await;
    assert_eq!(response.run.status, RunStatus::Completed);
    let selection = response.result.unwrap();
    assert_eq!(selection.stop_reason, "budget_exhausted");
    assert_eq!(selection.selected_candidate_id.as_deref(), Some("solution"));
}

#[tokio::test]
async fn run_completes_without_a_candidate() {
    let (_, response) = execute_sample("no_candidate", false).await;
    assert_eq!(response.run.status, RunStatus::Completed);
    let selection = response.result.unwrap();
    assert_eq!(selection.stop_reason, "no_candidate");
    assert!(selection.selected_candidate_id.is_none());
}

#[tokio::test]
async fn cancellation_reclaims_the_fork() {
    let (_, response) = execute_sample("cancelled", false).await;
    assert_eq!(response.run.status, RunStatus::Cancelled);
    assert_eq!(response.result.unwrap().stop_reason, "user_cancelled");
}
