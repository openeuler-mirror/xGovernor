use std::{
    net::{IpAddr, ToSocketAddrs},
    os::unix::fs::PermissionsExt,
    path::Path,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use orchestration_contract::run::{CleanupStatus, ResultRequest, RunStatus, StartRequest};
use orchestration_run_manager::RunManager;
use platform_agent_pi::{PiEnvironment, PiRuntime};
use platform_contracts_operation::capability::exec::ExecRequest;
use platform_contracts_sandbox::ProviderKind;
use platform_sandbox::{
    e2b::E2bProvider,
    quota::{InstanceManager, InstanceManagerConfig},
    OperationAttach, ProviderInstanceLedger, SqliteProviderInstanceLedger,
};
use serde_json::json;
use session_contract::{
    SessionCheckpointDeleteRequest, SessionCheckpointRequest, SessionExecRequest,
    SessionLeaseClaim, SessionLifecycleStatus, SessionOpenRequest,
};
use session_core::{
    Clock, RuntimeIdGenerator, SecurityContext, SessionApplication, SessionEnvironment,
    SessionLeaseTable, SessionRepository, SqliteSessionRepository, TurnIdGenerator,
};
use session_server::run_entry::HostedRunEntry;
use uuid::Uuid;

struct Ids;
impl TurnIdGenerator for Ids {
    fn next_turn_id(&self) -> String {
        Uuid::new_v4().to_string()
    }
}
impl RuntimeIdGenerator for Ids {
    fn next_runtime_id(&self) -> String {
        Uuid::new_v4().to_string()
    }
}
impl Clock for Ids {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }
}

const NETWORK: &str = include_str!("fixtures/hosted_network.py");

async fn probe_root(
    run_directory: &Path,
    command: &str,
    address: &str,
) -> orchestration_run_manager::Result<String> {
    let path = run_directory.join("platform.sqlite");
    let kind = ProviderKind("e2b".into());
    loop {
        if path.is_file() {
            let ledger = SqliteProviderInstanceLedger::open(&path)?;
            if let Some(root) = ledger.list_active(&kind).await?.into_iter().next() {
                println!("root_probe_instance={}", root.instance.instance_id.0);
                let backend = E2bProvider::new().attach(&root.instance).await?;
                let output = backend
                    .exec()
                    .exec(ExecRequest {
                        command: "python3".into(),
                        args: vec!["-c".into(), command.into(), address.into()],
                        timeout_ms: Some(9000),
                        ..Default::default()
                    })
                    .await?;
                if output.timed_out || output.exit_code != Some(0) {
                    return Err(format!(
                        "root probe failed: {}",
                        String::from_utf8_lossy(&output.stderr)
                    )
                    .into());
                }
                return Ok(String::from_utf8(output.stdout)?);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn received_external_response(output: &str) -> bool {
    serde_json::from_str::<Vec<serde_json::Value>>(output)
        .unwrap()
        .iter()
        .any(|probe| probe["external_response"] == true)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and OpenCode executables"]
async fn hosted_checkpoint_creates_an_isolated_run_root() {
    let root = PathBuf::from(std::env::var_os("HOSTED_SMOKE_DIR").unwrap());
    let mcts = PathBuf::from(std::env::var_os("HOSTED_SMOKE_MCTS").unwrap());
    let pi_worker = PathBuf::from(std::env::var_os("HOSTED_SMOKE_PI_WORKER").unwrap());
    let opencode = PathBuf::from(std::env::var_os("HOSTED_SMOKE_OPENCODE").unwrap());
    let db = root.join("xgovernor.db");
    let provider = Arc::new(E2bProvider::new());
    let ledger = Arc::new(SqliteProviderInstanceLedger::open(&db).unwrap());
    let instances = Arc::new(InstanceManager::new(
        provider.clone(),
        provider,
        ledger,
        ProviderKind("e2b".into()),
        InstanceManagerConfig::new(6),
    ));
    let records = Arc::new(SqliteSessionRepository::open(&db).unwrap());
    let ids = Arc::new(Ids);
    let sessions = SessionApplication::new(
        Arc::new(PiRuntime::new_with_worker(root.join("pi"), pi_worker).unwrap()),
        [("e2b".into(), instances.clone())].into(),
        records.clone(),
        ids.clone(),
        ids.clone(),
        Arc::new(SessionEnvironment::new(PiEnvironment::new(
            "/tmp",
            ["e2b".into()],
        ))),
        ids,
    )
    .with_lease_table(Arc::new(SessionLeaseTable::with_stale_threshold_ms(
        300_000,
    )));
    let owner = format!("hosted-checkpoint-probe:{}", Uuid::new_v4());
    println!("source_owner={owner}");
    let ctx = SecurityContext::new(&owner);
    let lease = SessionLeaseClaim {
        client_id: Some("checkpoint-probe".into()),
        ..Default::default()
    };
    let cfg = root.join("config.json");
    let algorithms = root.join("algorithms");
    let runs = root.join("runs");
    let api_url = std::env::var("E2B_API_URL").unwrap_or_else(|_| "https://api.e2b.app".into());
    let domain = std::env::var("E2B_DOMAIN").unwrap_or_else(|_| "e2b.app".into());
    std::fs::create_dir_all(algorithms.join("probe")).unwrap();
    std::fs::write(
        algorithms.join("probe/__main__.py"),
        include_str!("fixtures/hosted_probe.py"),
    )
    .unwrap();
    let https_probe = include_str!("fixtures/hosted_https.py");
    std::fs::write(algorithms.join("probe/hosted_network.py"), NETWORK).unwrap();
    let gate = root.join("root-probe-finished");
    let solver_bin = root.join("solver-bin");
    std::fs::create_dir_all(&solver_bin).unwrap();
    let executable = solver_bin.join("opencode");
    let wrapper = format!(
        r#"#!/usr/bin/python3
import os, pathlib, sys, time
if sys.argv[1] == "serve":
    gate = pathlib.Path({gate})
    while not gate.exists():
        time.sleep(0.1)
os.execv({binary}, [{binary}, *sys.argv[1:]])
"#,
        gate = json!(gate),
        binary = json!(opencode),
    );
    std::fs::write(&executable, wrapper).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = std::env::var_os("PATH").unwrap_or_default();
    let search_path =
        std::env::join_paths(std::iter::once(solver_bin).chain(std::env::split_paths(&path)))
            .unwrap();
    std::env::set_var("PATH", search_path);
    let address = ("example.com", 443)
        .to_socket_addrs()
        .unwrap()
        .map(|peer| peer.ip())
        .find(IpAddr::is_ipv4)
        .unwrap()
        .to_string();
    println!("HTTPS probe endpoint=example.com address={address}");
    std::fs::write(
        &cfg,
        json!({
            "runs_dir":runs, "algorithms_dir":algorithms, "agent":"opencode",
            "models":{"solver":{"provider":"probe","model":"probe","api_base":"http://127.0.0.1:1",
                "credential_ref":"env:HOSTED_SMOKE_UNUSED_MODEL_KEY"}},
            "backends":[{"kind":"e2b","driver":"own","e2b":{
                "api_url":api_url, "domain":domain, "envd_scheme":"https",
                "credential_ref":"env:E2B_API_KEY","timeout_secs":600
            }}],
        })
        .to_string(),
    )
    .unwrap();
    let entry = HostedRunEntry::open(&cfg, mcts).unwrap();
    let started = sessions.open(&ctx, serde_json::from_value::<SessionOpenRequest>(json!({
        "conversation_id":"probe","sender_id":"probe","runtime_kind":"pi","lease":lease,
        "deployment":{"options":{"provider_options":{
            "api_base":api_url,"domain":domain,"allow_internet_access":true,"timeout_secs":600
        }}},
        "ext":{"runtime_pi":{"backend_id":"e2b","executable":"/usr/local/bin/pi","tools_enabled":false}},
    })).unwrap()).await.unwrap();
    let runtime_id = started.runtime_id;
    let source_instance = instances
        .recorded_instance(&runtime_id)
        .await
        .unwrap()
        .unwrap();
    println!("source_instance={}", source_instance.instance_id.0);
    let workspace = started.workspace.root;
    let marker = Uuid::new_v4().to_string();
    let seed_and_probe = format!(
        "{https_probe}\nimport pathlib,sys; pathlib.Path('handoff.txt').write_text(sys.argv[1]); https_probe(sys.argv[2])"
    );
    let source_exec = |script: &str| SessionExecRequest {
        runtime_id: runtime_id.clone(),
        command: vec![
            "python3".into(),
            "-c".into(),
            script.into(),
            marker.clone(),
            address.clone(),
        ],
        cwd: Some(workspace.clone()),
        env: Default::default(),
        timeout_ms: Some(20000),
        lease: lease.clone(),
    };
    let online = sessions
        .exec(&ctx, source_exec(&seed_and_probe))
        .await
        .unwrap();
    assert_eq!(online.exit_code, Some(0), "{online:?}");
    let command = format!("{NETWORK}\nimport sys\nprint(network_probe(sys.argv[-1]))");
    let online_network = sessions.exec(&ctx, source_exec(&command)).await.unwrap();
    assert_eq!(online_network.exit_code, Some(0), "{online_network:?}");
    println!("source_network={}", online_network.stdout.trim());
    let checkpoint = sessions
        .checkpoint_filesystem(
            &ctx,
            SessionCheckpointRequest {
                runtime_id: runtime_id.clone(),
                lease: lease.clone(),
                name: None,
                requested_scope: None,
            },
        )
        .await
        .unwrap()
        .checkpoint_id;
    let original = records.get_checkpoint(&checkpoint).await.unwrap().unwrap();
    println!("source_snapshot={}", original.provider_snapshot_id);
    let key = Uuid::new_v4().to_string();
    let request: StartRequest = serde_json::from_value(json!({
        "start_key":key, "goal":"check restored workspace isolation", "content":format!("{runtime_id}\n{marker}\n{workspace}\n{address}"),
        "code_source":{"kind":"snapshot","state_id":checkpoint},
        "config":{"network_policy":"offline",
            "backend":{"selection":"explicit","backend":"e2b"},
            "requirements":{"capabilities":["fork","exec"],"isolation":"sandbox","joint_snapshots":true,"independent_branches":true,"can_reset_history":true},
            "algorithm":{"namespace":"probe","version":"1","schema":"v1","parameters":{"max_iters":1,"branching":1}}},
        "approval":{}
    })).unwrap();
    let deletion = SessionCheckpointDeleteRequest {
        checkpoint_id: checkpoint.clone(),
        lease: lease.clone(),
    };
    let mut rejected = request.clone();
    rejected.start_key = Uuid::new_v4().to_string();
    rejected.goal.clear();
    assert!(entry
        .start_checkpoint(&sessions, &ctx, &runtime_id, &lease, &checkpoint, rejected)
        .await
        .unwrap_err()
        .to_string()
        .contains("start key and goal must not be empty"));
    let accepted = entry
        .start_checkpoint(&sessions, &ctx, &runtime_id, &lease, &checkpoint, request)
        .await
        .unwrap();
    println!("run_id={}", accepted.run_id);
    let root_network = tokio::time::timeout(
        Duration::from_secs(90),
        probe_root(&runs.join(&accepted.run_id), &command, &address),
    )
    .await;
    std::fs::write(gate, []).unwrap();
    match &root_network {
        Ok(Ok(output)) => println!("root_network={}", output.trim()),
        Ok(Err(error)) => println!("root_probe_error={error}"),
        Err(error) => println!("root_probe_error={error}"),
    }

    assert!(matches!(
        sessions.delete_checkpoint(&ctx, deletion.clone()).await,
        Err(session_core::SessionDomainError::Conflict { .. })
    ));
    let manager = RunManager::open_read_only(&runs).unwrap();
    let result = || {
        manager.result_run(ResultRequest {
            run_id: accepted.run_id.clone(),
        })
    };
    tokio::time::timeout(Duration::from_secs(135), async {
        loop {
            let current = result().unwrap();
            assert!(
                matches!(current.run.status, RunStatus::Accepted | RunStatus::Running),
                "run stopped before the handoff: {current:?}",
            );
            if entry
                .release_checkpoint_if_ready(
                    &sessions,
                    &accepted.run_id,
                    &runtime_id,
                    &checkpoint,
                    &key,
                )
                .await
                .unwrap()
            {
                assert_eq!(current.run.status, RunStatus::Running);
                break;
            }
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    })
    .await
    .unwrap();
    let defer_source_delete = std::env::var_os("HOSTED_SMOKE_DEFER_SOURCE_DELETE").is_some();
    if !defer_source_delete {
        assert!(
            sessions
                .delete_checkpoint(&ctx, deletion.clone())
                .await
                .unwrap()
                .deleted
        );
        println!("published root allowed source snapshot deletion while the worker was running");
    }
    std::fs::write(
        manager
            .run_directory(&accepted.run_id)
            .unwrap()
            .join("source-pin-released"),
        [],
    )
    .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(165), async {
        loop {
            let current = result().unwrap();
            if !matches!(
                current.run.status,
                RunStatus::Accepted | RunStatus::Running | RunStatus::Cancelling
            ) {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    })
    .await
    .unwrap();
    if defer_source_delete {
        assert!(
            sessions
                .delete_checkpoint(&ctx, deletion)
                .await
                .unwrap()
                .deleted
        );
        println!("source snapshot retained through branch probing and deleted after the run");
    }
    let same_source = instances
        .recorded_instance(&runtime_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(same_source.instance_id, source_instance.instance_id);
    let unchanged = sessions.exec(&ctx, source_exec(&format!(
        "{https_probe}\nimport pathlib,sys; assert pathlib.Path('handoff.txt').read_text() == sys.argv[1]; https_probe(sys.argv[2])"
    ))).await.unwrap();
    let closed = sessions.close(&ctx, &runtime_id, lease).await.unwrap();

    assert_eq!(result.run.status, RunStatus::Completed, "{result:?}");
    assert_eq!(result.run.cleanup, CleanupStatus::Complete);
    assert_eq!(result.run.source_session.unwrap().session_id, runtime_id);
    let outcome = result.result.unwrap();
    let root_network = root_network.unwrap().unwrap();
    println!("branch_network={}", outcome.summary);
    assert!(
        received_external_response(&online_network.stdout),
        "online probe did not receive an external response"
    );
    assert!(
        !received_external_response(&root_network) && !received_external_response(&outcome.summary),
        "external response received under the offline policy",
    );
    assert_eq!(unchanged.exit_code, Some(0), "{unchanged:?}");
    assert_eq!(closed.status, SessionLifecycleStatus::Closed);
    println!(
        "source=unchanged_and_online run={} release=confirmed",
        outcome.summary
    );
}
