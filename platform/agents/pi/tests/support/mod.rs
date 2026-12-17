//! Pi runtime fixtures backed by a local provider.

use platform_agent_pi::{PiRuntime, EXT_NAMESPACE};
use platform_contracts_agent::{
    AgentNetworkPolicy, AgentRuntime, RuntimeExecutionContext, RuntimeExtensions,
    RuntimeStartRequest, RuntimeWorkspace, RuntimeWorkspaceAccess,
};
use platform_contracts_sandbox::{ProviderKind, ProviderLifecycle};
use platform_sandbox::local::LocalProvider;
use platform_sandbox::quota::{InstanceManager, InstanceManagerConfig};
use platform_sandbox::{OperationAttach, ProviderInstanceLedger, SqliteProviderInstanceLedger};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc as StdArc;
use tempfile::TempDir;

/// Path to the `fake_pi` binary this same package builds under
/// `src/bin/fake_pi.rs` — cargo sets this env var at compile time for every
/// integration test target in the package, pointing at the built artifact.
pub fn fake_pi_path() -> String {
    env!("CARGO_BIN_EXE_fake_pi").to_string()
}

pub fn pi_worker_path() -> std::path::PathBuf {
    env!("CARGO_BIN_EXE_pi-worker").into()
}

/// `backend_id` these tests register their sandbox under, matching
/// [`build_managers`]'s single `"local"` entry.
pub const LOCAL_BACKEND_ID: &str = "local";

pub fn pi_runtime_ext() -> RuntimeExtensions {
    [(
        EXT_NAMESPACE.to_string(),
        json!({ "backend_id": LOCAL_BACKEND_ID }),
    )]
    .into_iter()
    .collect()
}

pub fn build_managers() -> HashMap<String, StdArc<InstanceManager>> {
    let local = StdArc::new(LocalProvider::new());
    let lifecycle: StdArc<dyn ProviderLifecycle> = local.clone();
    let attach: StdArc<dyn OperationAttach> = local;
    let ledger: StdArc<dyn ProviderInstanceLedger> = StdArc::new(
        SqliteProviderInstanceLedger::open_in_memory().expect("open in-memory provider ledger"),
    );
    let manager = InstanceManager::new(
        lifecycle,
        attach,
        ledger,
        ProviderKind(LOCAL_BACKEND_ID.to_string()),
        InstanceManagerConfig::new(1024),
    );
    [(LOCAL_BACKEND_ID.to_string(), StdArc::new(manager))]
        .into_iter()
        .collect()
}

pub fn new_pi_runtime() -> PiRuntime {
    new_pi_runtime_with(fake_pi_path())
}

pub fn extension_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("extension")
}

pub fn new_pi_runtime_with(executable: impl Into<std::path::PathBuf>) -> PiRuntime {
    let session_root = TempDir::new()
        .expect("tempdir for pi session-dir root")
        .keep();
    PiRuntime::new_with_worker(session_root, pi_worker_path())
        .expect("bridge http listener must bind")
        .with_pi_installation(executable, extension_dir())
}

pub fn workspace_facts(root: &str) -> RuntimeWorkspace {
    RuntimeWorkspace {
        workspace_id: "workspace-1".into(),
        root: root.into(),
        access: RuntimeWorkspaceAccess::ReadWrite,
        revision: None,
        metadata: Value::Null,
    }
}

pub async fn runtime_context(root: &str) -> RuntimeExecutionContext {
    let root = std::fs::canonicalize(root)
        .expect("workspace root must exist")
        .to_string_lossy()
        .into_owned();
    let managers = build_managers();
    let runtime_id = format!("direct-test-{}", uuid::Uuid::new_v4());
    let backend = managers[LOCAL_BACKEND_ID]
        .start_instance(
            runtime_id,
            platform_contracts_sandbox::BackendId(LOCAL_BACKEND_ID.into()),
            "admin".into(),
            json!({"workspace_root": root}),
        )
        .await
        .expect("provider start must succeed");
    RuntimeExecutionContext {
        operation_backend: backend,
        network_policy: AgentNetworkPolicy::Offline,
    }
}

pub async fn started_runtime(workspace_root: &str) -> PiRuntime {
    let runtime = new_pi_runtime();
    start_runtime(
        &runtime,
        RuntimeStartRequest {
            runtime_id: "runtime-1".into(),
            conversation_id: "conversation-1".into(),
            sender_id: "sender-1".into(),
            workspace: workspace_facts(workspace_root),
            state: None,
            model: None,
            binding: Default::default(),
            ext: pi_runtime_ext(),
        },
    )
    .await
    .expect("start must succeed against the fake pi process");
    runtime
}

pub async fn start_runtime(
    runtime: &PiRuntime,
    request: RuntimeStartRequest,
) -> Result<(), platform_contracts_agent::RuntimeError> {
    let managers = build_managers();
    let workspace_root = request.workspace.root.clone();
    let runtime_id = request.runtime_id.clone();
    let backend = managers[LOCAL_BACKEND_ID]
        .start_instance(
            runtime_id,
            platform_contracts_sandbox::BackendId(LOCAL_BACKEND_ID.into()),
            "admin".into(),
            json!({"workspace_root": workspace_root}),
        )
        .await
        .expect("provider start must succeed");
    runtime
        .start(
            request,
            RuntimeExecutionContext {
                operation_backend: backend,
                network_policy: AgentNetworkPolicy::Offline,
            },
        )
        .await
}
