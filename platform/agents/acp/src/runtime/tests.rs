use super::*;
use platform_agent_support::process_group::process_group_exists;
use platform_contracts_operation::{
    capability::{exec::*, filesystem::*, path::ResolvePathRequest, *},
    *,
};
use platform_execution::{cancel_turn, verify_restore_request};
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use RuntimeToolActivityPhase::{Begin, End};

const WAIT: Duration = Duration::from_secs(5);
const GRACE: Duration = Duration::from_millis(500);

struct Agent(&'static str);

#[async_trait]
impl AcpAgent for Agent {
    fn kind(&self) -> &str {
        "fixture"
    }
    fn state_transfer(&self) -> Option<AcpStateTransfer> {
        (self.0 != "unsupported").then_some(AcpStateTransfer::Standalone)
    }
    async fn prepare(&self, _: &Path, _: &str, _: &str) -> Result<AcpCommand, RuntimeError> {
        let scenario = self.0;
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/agent.py");
        Ok(Box::new(move || {
            let mut command = Command::new("python3");
            command.arg(&script).arg(scenario);
            command
        }))
    }
}

struct Backend {
    root: BackendPath,
    reject_block: bool,
    started: CancellationToken,
    stopped: CancellationToken,
    exit: CancellationToken,
}

impl Backend {
    fn new(reject_block: bool) -> Self {
        Self {
            root: BackendPath("/".into()),
            reject_block,
            started: CancellationToken::new(),
            stopped: CancellationToken::new(),
            exit: CancellationToken::new(),
        }
    }
}

#[async_trait]
impl OperationBackend for Backend {
    fn backend_id(&self) -> &str {
        "test"
    }
    fn paths(&self) -> &dyn OperationPathResolver {
        self
    }
    fn files(&self) -> &dyn OperationFileSystem {
        self
    }
    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        Some(self)
    }
    fn capabilities(&self) -> OperationBackendCapabilities {
        unreachable!()
    }
    fn search(&self) -> &dyn OperationSearch {
        unreachable!()
    }
    fn exec(&self) -> &dyn OperationExec {
        self
    }
    fn export(&self) -> &dyn OperationExport {
        unreachable!()
    }
    async fn shutdown(&self) -> Result<(), OperationError> {
        Ok(())
    }
}

#[async_trait]
impl OperationExecutionControl for Backend {
    async fn begin_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
    fn block_turn(&self, _: &str) -> Result<(), OperationError> {
        if self.reject_block {
            return Err(OperationError::Transport {
                message: "block failed".into(),
            });
        }
        Ok(())
    }
    async fn cancel_turn(&self, id: &str) -> Result<(), OperationError> {
        self.stopped.cancel();
        OperationExecutionControl::block_turn(self, id)
    }
    async fn finish_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
}

#[async_trait]
impl OperationExec for Backend {
    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        self.started.cancel();
        if request.command == "disconnect" {
            return Err(OperationError::Transport {
                message: "lost command receipt".into(),
            });
        }
        self.stopped.cancelled().await;
        if request.command == "held" {
            self.exit.cancelled().await;
            return Ok(ExecResult {
                stdout: vec![],
                stderr: vec![],
                exit_code: Some(143),
                timed_out: false,
            });
        }
        Err(OperationError::ExecutionInterrupted {
            message: "stopped".into(),
            stdout: b"partial".to_vec(),
            stderr: vec![],
            state: ExecutionState::RunningOrCompleted,
            exit_code: Some(137),
            timed_out: Some(false),
        })
    }
}

#[async_trait]
impl OperationPathResolver for Backend {
    fn workspace_root(&self) -> &BackendPath {
        &self.root
    }
    fn home_dir(&self) -> Option<&BackendPath> {
        None
    }
    async fn resolve_path(&self, _: ResolvePathRequest) -> Result<BackendPath, OperationError> {
        unreachable!()
    }
}

#[async_trait]
impl OperationFileSystem for Backend {
    async fn read_bytes(&self, request: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        let text = match request.path.0.as_str() {
            "/started" => {
                self.started.cancelled().await;
                ""
            }
            "/lines" => "a\nb\n",
            "/bytes" => "你好",
            "/exact" => "你\r\n",
            _ => "first\n你好hidden\n",
        };
        Ok(text.as_bytes().to_vec())
    }
    async fn stat(&self, _: &BackendPath) -> Result<PathStat, OperationError> {
        unreachable!()
    }
    async fn write_bytes(&self, _: WriteBytesRequest) -> Result<WriteBytesOutcome, OperationError> {
        self.started.cancel();
        std::future::pending().await
    }
    async fn create_dir_all(&self, _: &BackendPath) -> Result<(), OperationError> {
        unreachable!()
    }
    async fn temp_path(&self, _: TempPathRequest) -> Result<BackendPath, OperationError> {
        unreachable!()
    }
}

async fn start(scenario: &'static str, reject_block: bool) -> Arc<AcpRuntime<Agent>> {
    let limits = ToolLimits {
        read_lines: Some(1),
        tool_output_bytes: Some(5),
        ..Default::default()
    };
    let runtime = Arc::new(AcpRuntime::for_solver(Agent(scenario), Ok(limits), |s| s));
    let request = serde_json::from_value(json!({
        "runtime_id":"r", "conversation_id":"c", "sender_id":"u",
        "workspace":{"workspace_id":"w","root":"/","access":"read_only"}
    }))
    .unwrap();
    let context = RuntimeExecutionContext {
        network_policy: AgentNetworkPolicy::Offline,
        operation_backend: Arc::new(Backend::new(reject_block)),
    };
    runtime.start(request, context).await.unwrap();
    runtime
}

fn turn() -> RuntimeTurnRequest {
    serde_json::from_value(json!({"runtime_id":"r","turn_id":"t","text":"hello"})).unwrap()
}

async fn activity(events: &mut RuntimeEventReceiver) -> (String, RuntimeToolActivityPhase) {
    match timeout(WAIT, events.recv()).await.unwrap() {
        Some(RuntimeEvent::ToolActivity {
            activity_id, phase, ..
        }) => (activity_id, phase),
        other => panic!("expected tool activity, got {other:?}"),
    }
}

async fn terminal(mut events: RuntimeEventReceiver) -> RuntimeEvent {
    loop {
        let event = timeout(WAIT, events.recv()).await.unwrap().unwrap();
        assert!(!matches!(event, RuntimeEvent::ToolActivity { .. }));
        if event.is_terminal() {
            assert!(events.recv().await.is_none());
            return event;
        }
    }
}

#[tokio::test]
async fn full_reads_preserve_bytes_or_fail_at_either_limit() {
    let runtime = start("full_reads", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    assert!(matches!(
        terminal(events).await,
        RuntimeEvent::Completed { .. }
    ));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn losing_the_agent_with_an_outstanding_write_is_unknown() {
    let runtime = start("lost_write", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    assert!(
        matches!(terminal(events).await, RuntimeEvent::Failed { error, .. }
        if error.code == "operation_result_unknown")
    );
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn cancelled_turn_can_clean_up_only_its_registered_terminals() {
    let runtime = start("cleanup", false).await;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert_eq!(activity(&mut events).await.1, Begin);
    cancel_turn(runtime.as_ref(), "r", Some("t")).await.unwrap();
    assert_eq!(activity(&mut events).await.1, End);
    assert!(matches!(
        terminal(events).await,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Cancelled,
            ..
        }
    ));
    assert!(runtime.check_alive("r").await.unwrap());
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn unconfirmed_terminal_cleanup_fails_the_turn() {
    let runtime = start("lost_terminal", true).await;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert_eq!(activity(&mut events).await.1, Begin);
    assert_eq!(activity(&mut events).await.1, End);
    assert!(
        matches!(terminal(events).await, RuntimeEvent::Failed { error, .. }
        if error.code == "operation_result_unknown")
    );
    assert!(!runtime.check_alive("r").await.unwrap());
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn creation_waits_for_registration_and_release_waits_for_exit() {
    let backend = Arc::new(Backend::new(false));
    let active = Arc::new(ActiveTurn {
        session: SessionId::new("s"),
        id: "t".into(),
        policy: ToolPolicyContext::from_turn(&turn()).unwrap(),
        cancel: CancellationToken::new(),
        terminals: Mutex::default(),
        drained: OnceCell::new(),
    });
    let ops = AcpOperations {
        limits: ToolLimits::default(),
        backend: backend.clone(),
        permissions: Arc::default(),
    };
    *ops.permissions.turn.lock().unwrap() = Some(active.clone());
    let create = || {
        crate::operate(
            &ops,
            "terminal/create",
            json!({"sessionId":"s","command":"held"}),
        )
    };
    let guard = active.terminals.lock().await;
    tokio::select! {
        biased;
        _ = create() => panic!("created without registration"),
        _ = tokio::task::yield_now() => {}
    }
    tokio::task::yield_now().await;
    assert!(!backend.started.is_cancelled());
    drop(guard);

    let created = create().await.unwrap();
    timeout(WAIT, backend.started.cancelled()).await.unwrap();
    let params = json!({"sessionId":"s","terminalId":created["terminalId"]});
    let release = crate::operate(&ops, "terminal/release", params.clone());
    tokio::pin!(release);
    tokio::select! {
        biased;
        _ = &mut release => panic!("released before exit"),
        result = timeout(WAIT, backend.stopped.cancelled()) => result.unwrap(),
    }
    let output = || crate::operate(&ops, "terminal/output", params.clone());
    assert!(timeout(WAIT, output()).await.unwrap().is_ok());
    backend.exit.cancel();
    timeout(WAIT, release).await.unwrap().unwrap();
    assert!(output().await.is_err());
}

#[tokio::test]
async fn ignored_cancellation_kills_group_and_terminates_turn() {
    let runtime = start("ignore_cancel", false).await;
    let session = runtime.session("r").await.unwrap();
    session.idle().unwrap().cancel_grace = GRACE;
    let group = session.process.pgid;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert_eq!(activity(&mut events).await.1, Begin);
    let started = Instant::now();
    cancel_turn(runtime.as_ref(), "r", Some("t")).await.unwrap();
    assert_eq!(activity(&mut events).await.1, End);
    assert!(
        matches!(terminal(events).await, RuntimeEvent::Failed { error, .. } if error.code == "operation_result_unknown")
    );
    assert!(started.elapsed() >= GRACE);
    assert!(!process_group_exists(group));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn stop_reaps_busy_group_even_when_block_fails() {
    let runtime = start("ignore_cancel", true).await;
    let group = runtime.session("r").await.unwrap().process.pgid;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert_eq!(activity(&mut events).await.1, Begin);
    let result = timeout(WAIT, runtime.stop("r")).await.unwrap();
    assert!(
        matches!(result, Err(RuntimeError::WorkerUnavailable { message, .. }) if message.contains("block failed"))
    );
    assert!(!process_group_exists(group));
    let stopped = runtime.check_alive("r").await;
    assert!(matches!(stopped, Err(RuntimeError::NotFound { .. })));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn stop_retries_until_the_whole_group_is_gone() {
    let runtime = start("idle", false).await;
    let group = runtime.session("r").await.unwrap().process.pgid;
    // Hold a killed group member unreaped past the first cleanup deadline.
    let mut member = Command::new("sleep");
    member.arg("60").process_group(group).kill_on_drop(true);
    let mut child = member.spawn().unwrap();
    for _ in 0..2 {
        let result = timeout(WAIT, runtime.stop("r")).await.unwrap();
        assert!(matches!(
            result,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
        assert!(process_group_exists(group));
        assert!(matches!(
            runtime.check_alive("r").await,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
        assert!(matches!(
            runtime.submit_turn(turn()).await,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
    }
    timeout(WAIT, child.wait()).await.unwrap().unwrap();
    runtime.stop("r").await.unwrap();
    assert!(!process_group_exists(group));
    assert!(matches!(
        runtime.stop("r").await,
        Err(RuntimeError::NotFound { .. })
    ));
}

#[tokio::test]
async fn lost_prompt_reply_fails_once_after_partial_output() {
    let runtime = start("exit_during_prompt", false).await;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert!(matches!(timeout(WAIT, events.recv()).await.unwrap(),
        Some(RuntimeEvent::OutputDelta { delta, .. }) if delta == "partial"));
    assert!(matches!(terminal(events).await,
        RuntimeEvent::Failed { error, .. } if error.code == "acp_prompt_failed"
            && error.details["usage_complete"] == false));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn idle_exit_is_observed() {
    let runtime = start("exit", false).await;
    timeout(WAIT, async {
        while runtime.check_alive("r").await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn burst_preserves_activity_order_and_services_limited_reads() {
    let runtime = start("burst", false).await;
    let session = runtime.session("r").await.unwrap();
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    // Withhold all consumption until the Agent has received both file responses.
    drop(timeout(WAIT, session.client.lock()).await.unwrap());
    for i in 0..128 {
        for expected in [Begin, End] {
            assert_eq!(activity(&mut events).await, (i.to_string(), expected));
        }
    }
    let last = terminal(events).await;
    assert!(matches!(last, RuntimeEvent::Completed { .. }));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn restore_preflight_rejects_before_start() {
    let runtime = AcpRuntime::new(Agent("restore"));
    let binding = DeploymentBinding::default();
    let verify = async |agent: &AcpRuntime<Agent>, state: &RuntimeStateSnapshot| {
        verify_restore_request(agent, "r", Some(state), &binding).await
    };
    for (kind, version, data) in [
        ("other", 1, json!("x")),
        ("fixture", 2, json!("x")),
        ("fixture", 1, json!({})),
        ("fixture", 1, Value::Null),
    ] {
        let state = RuntimeStateSnapshot::try_new(kind, version, &data).unwrap();
        assert!(matches!(
            verify(&runtime, &state).await,
            Err(RuntimeError::StateCorrupt { .. })
        ));
    }
    let state = RuntimeStateSnapshot::try_new("fixture", 1, &"native").unwrap();
    verify(&runtime, &state).await.unwrap();
    let other = AcpRuntime::new(Agent("unsupported"));
    let result = verify(&other, &state).await;
    assert!(matches!(
        result,
        Err(RuntimeError::UnsupportedCapability { .. })
    ));
}

#[tokio::test]
async fn standalone_deadline_reaps_descendants_holding_pipes() {
    let pid = tempfile::NamedTempFile::new().unwrap();
    let mut command = Command::new("sh");
    command
        .args(["-c", r#"echo $$ > "$1"; sleep 60 & wait"#, "transfer"])
        .arg(pid.path());
    let result = run_standalone(&mut command, None, Instant::now() + Duration::from_secs(1)).await;
    assert!(matches!(result, Err(RuntimeError::DeadlineExceeded { .. })));
    let group = std::fs::read_to_string(pid.path()).unwrap();
    assert!(!process_group_exists(group.trim().parse().unwrap()));
}
