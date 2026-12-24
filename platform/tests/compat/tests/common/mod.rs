use platform_agent_acp::AcpRuntime;
use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::*;
use platform_contracts_sandbox::{BackendId, ProviderKind};
use platform_execution::{
    admit_executable, start_instance, StartupTarget, EXECUTABLE_PROBE_TIMEOUT,
};
use platform_sandbox::{
    quota::{AcquiredInstance, InstanceManager, InstanceManagerConfig},
    worktree::{WorktreeConfig, WorktreeIsolation, WorktreeProvider},
    SqliteProviderInstanceLedger,
};
use serde_json::json;
use std::{fs, path::Path, sync::Arc, time::Instant};
use xg_opencode_acp::OpenCodeAgent;

pub fn solvers(xiaoo: &Path, opencode: &Path, wrapper: &Path) -> [Box<dyn AgentRuntime>; 2] {
    let redact = |message: String| message.replace("fixture-key", "[redacted]");
    [
        Box::new(AcpRuntime::for_solver(
            XiaooRuntime::with_executable(xiaoo),
            Ok(Default::default()),
            redact,
        )),
        Box::new(AcpRuntime::for_solver(
            OpenCodeAgent::new(opencode).with_wrapper(wrapper.into()),
            Ok(Default::default()),
            redact,
        )),
    ]
}

pub async fn start(
    runtime: &dyn AgentRuntime,
    home: &Path,
) -> (
    InstanceManager,
    AcquiredInstance,
    BackendId,
    RuntimeWorkspace,
) {
    admit_executable(
        runtime.executable_probe().unwrap(),
        None,
        Instant::now() + EXECUTABLE_PROBE_TIMEOUT,
    )
    .await
    .unwrap();
    let (manager, target) = worktree(&home.join(runtime.runtime_kind()));
    let repository = target.backend.clone();
    let root = runtime_start("source", Path::new("/workspace"));
    let (acquired, _) = start_instance(
        runtime,
        &manager,
        "fixture".into(),
        root.clone(),
        target,
        async || Ok::<_, ()>(()),
    )
    .await
    .unwrap()
    .ok()
    .unwrap();
    (manager, acquired, repository, root.workspace)
}

pub fn worktree(directory: &Path) -> (InstanceManager, StartupTarget) {
    fs::create_dir(directory).unwrap();
    let source = directory.join("source");
    let state = directory.join("state");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&state).unwrap();
    git(&source, &["init", "-q"]);
    fs::write(source.join("alpha.txt"), "source marker").unwrap();
    git(&source, &["add", "alpha.txt"]);
    git(&source, &["commit", "-qm", "fixture"]);
    let commit = git(&source, &["rev-parse", "HEAD"]);
    let config = WorktreeConfig {
        state_dir: state,
        source_repository: source,
    };
    let provider = Arc::new(WorktreeProvider::open(config, WorktreeIsolation::None, &[]).unwrap());
    let repository = BackendId("worktree".into());
    let manager = InstanceManager::new(
        provider.clone(),
        provider,
        Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
        ProviderKind("worktree".into()),
        InstanceManagerConfig::new(4),
    );
    let target = StartupTarget::new(
        repository,
        json!({"commit":commit}),
        AdmissionPurpose::NewRoot,
        AgentNetworkPolicy::AllowInternet,
        None,
    );
    (manager, target)
}

pub fn runtime_start(id: &str, workspace: &Path) -> RuntimeStartRequest {
    serde_json::from_value(json!({
        "runtime_id":id,"conversation_id":id,"sender_id":"fixture",
        "workspace":{"workspace_id":id,"root":workspace,"access":"read_write"}
    }))
    .unwrap()
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .current_dir(cwd)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    String::from_utf8(output.stdout).unwrap().trim().into()
}
