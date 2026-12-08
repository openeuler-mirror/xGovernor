//! Native backend assembly. Admission and worker instances use backend declarations.
use std::{path::Path, sync::Arc, time::Duration};

use super::solver;
use crate::{config::*, Result, RunManager};
use orchestration_backend_own::OwnBackend;
use orchestration_contract::{
    execution::*,
    run::{BackendKind, RunError, RunErrorCode},
};
use platform_deployment::credential::{
    parse_credential_ref, resolve_credential_ref, CredentialPurpose, CredentialRef,
};
use platform_sandbox::quota::{InstanceManager, InstanceManagerConfig};
use platform_sandbox::{
    docker::{DockerConfig, DockerProvider},
    e2b::E2bProvider,
    worktree::{WorktreeConfig, WorktreeProvider},
    SqliteProviderInstanceLedger,
};
use serde_json::json;

pub(super) async fn assemble(
    descriptor: &BackendDescriptor,
    identity: &SolverIdentity,
    config: &Configuration,
    directory: &Path,
    context: CallContext,
    policy: NetworkPolicy,
    resolve_files: bool,
    borrowed: Option<orchestration_backend_own::BorrowedRoot>,
    upload: Option<&super::workspace::Upload>,
    local: Option<&Path>,
) -> Result<Arc<dyn ExecutionBackend>> {
    if descriptor.driver != "own" {
        return Err("backend kind/driver is not supported by this distribution".into());
    }
    let model_name = match (descriptor.kind, &descriptor.e2b, &descriptor.docker) {
        (BackendKind::E2b, Some(e2b), None) => {
            if e2b.timeout_secs == 0 {
                return Err("E2B timeout must be positive".into());
            }
            e2b.model.as_str()
        }
        (BackendKind::Docker, None, Some(docker)) => docker.model.as_str(),
        (BackendKind::Worktree, None, None) if local.is_some() && cfg!(target_os = "linux") => {
            if policy == NetworkPolicy::Offline {
                return Err(RunError::new(
                    RunErrorCode::CapabilityMismatch,
                    "worktree does not support offline execution",
                )
                .into());
            }
            ""
        }
        (BackendKind::Worktree, None, None) => {
            return Err(RunError::new(
                RunErrorCode::BackendUnavailable,
                "worktree requires a local Git checkout on Linux",
            )
            .into());
        }
        _ => return Err("own backend requires matching configuration".into()),
    };
    let llm = (identity.kind.uses_deployment_model()).then(|| config.resolve_model(model_name));
    let llm = llm.transpose().map_err(|error| {
        RunError::new(
            RunErrorCode::BackendUnavailable,
            format!("selected backend model is unavailable: {error}"),
        )
    })?;
    let llm = llm.filter(|_| resolve_files);
    let ledger = Arc::new(SqliteProviderInstanceLedger::open_with_deployment_quota(
        &directory.join("platform.sqlite"),
        &deployment_db(),
        &context.run_id,
    )?);
    let runtime = solver::runtime(
        identity,
        (resolve_files && matches!(descriptor.kind, BackendKind::E2b | BackendKind::Worktree))
            .then_some(directory),
        &config.limits,
    );
    let bootstrap = solver::bootstrap(identity.kind);
    let owner = OWN_BACKEND_OWNER.into();
    let store = directory.join("backend.sqlite");
    let (mut own, manager) = if let Some(e2b) = &descriptor.e2b {
        let options = e2b_provider_options(
            e2b,
            resolve_files,
            upload.map(|upload| &upload.provider_options),
        )?;
        let maximum = platform_deployment::limits::e2b_max_sandboxes()?;
        let provider = Arc::new(E2bProvider::new().with_cleanup_options(options.clone()));
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            ledger,
            platform_contracts_sandbox::ProviderKind("e2b".into()),
            InstanceManagerConfig::from_env(maximum)?,
        ));
        let own = OwnBackend::open(
            &store,
            runtime,
            manager.clone(),
            options,
            owner,
            context,
            grants(true),
            policy,
            llm,
            bootstrap,
        )?;
        if resolve_files {
            own.record_recovery_connection(&e2b_recovery_descriptor(e2b))?;
        }
        for (image, template) in &e2b.image_templates {
            own.register_image_template(image, template)?;
        }
        (own, manager)
    } else if let Some(source) = local {
        let provider = Arc::new(WorktreeProvider::open(WorktreeConfig {
            state_dir: directory.into(),
            source_repository: source.into(),
        })?);
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            ledger,
            platform_contracts_sandbox::ProviderKind("worktree".into()),
            InstanceManagerConfig::from_env(i64::MAX as usize)?,
        ));
        let own = OwnBackend::open_worktree(
            &store,
            runtime,
            manager.clone(),
            owner,
            context,
            grants(false),
            policy,
            None,
            bootstrap,
            provider,
            source.to_str().ok_or("worktree path must be UTF-8")?.into(),
        )?;
        (own, manager)
    } else {
        let settings = descriptor
            .docker
            .as_ref()
            .expect("Docker configuration validated");
        let mut config = DockerConfig::from_env().map_err(docker_unavailable)?;
        config.image = settings.image.clone();
        config.socket = settings.socket.clone();
        config.deployment = format!("xg-go-{}", context.run_id);
        config.state_dir = directory.join("docker-state");
        config.limits.snapshot_enabled = true;
        let maximum = config.limits.max_containers;
        let monitor_ms = config.limits.monitor_ms;
        let socket = config.socket.clone();
        let provider = Arc::new(DockerProvider::new(config).map_err(docker_unavailable)?);
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::net::UnixStream::connect(&socket),
        )
        .await
        .map_err(|_| docker_unavailable(format!("Docker socket connection timed out at {socket}")))?
        .map_err(|error| {
            docker_unavailable(format!("cannot connect to Docker socket {socket}: {error}"))
        })?;
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            ledger,
            platform_contracts_sandbox::ProviderKind("docker".into()),
            InstanceManagerConfig::from_env(maximum)?,
        ));
        let own = OwnBackend::open_docker(
            &store,
            runtime,
            manager.clone(),
            json!({}),
            owner,
            context,
            grants(false),
            policy,
            llm,
            bootstrap,
            &provider,
        )
        .await
        .map_err(docker_unavailable)?;
        if resolve_files {
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(monitor_ms)).await;
                    if let Err(error) = provider.maintenance().await {
                        eprintln!("Docker maintenance pending: {error}");
                    }
                }
            });
        }
        (own, manager)
    };
    own.set_workspace_limits(config.limits.workspace);
    if let Some(upload) = upload {
        own.accept_workspace_upload(upload.expected.clone())?;
    }
    if resolve_files {
        manager.spawn_retry_loop();
    }
    if let Some(seed) = borrowed {
        own.accept_borrowed_root(seed)?;
    }
    Ok(Arc::new(own))
}

const OWN_BACKEND_OWNER: &str = "mcts-local-user";

fn deployment_db() -> std::path::PathBuf {
    std::env::var("XGOVERNOR_DATA_DIR")
        .ok()
        .map(std::path::PathBuf::from)
        .or_else(|| dirs::home_dir().map(|home| home.join(".xgovernor")))
        .unwrap_or_else(|| std::env::temp_dir().join(".xgovernor"))
        .join("xgovernor.db")
}

fn e2b_provider_options(
    e2b: &E2bDescriptor,
    resolve_files: bool,
    upload_options: Option<&serde_json::Value>,
) -> Result<serde_json::Value> {
    use platform_deployment::limits::{e2b_create_timeout_ms, e2b_snapshot_timeout_ms};

    let mut options = match upload_options {
        Some(options) => options.clone(),
        None => json!({
            "api_base": e2b.api_url,
            "domain": e2b.domain,
            "envd_scheme": e2b.envd_scheme,
            "api_key_env": credential_environment(&e2b.credential_ref, "MCTS_OWN_E2B_KEY", resolve_files)?,
            "timeout_secs": e2b.timeout_secs,
        }),
    };
    options["create_timeout_ms"] = json!(e2b_create_timeout_ms()?);
    options["snapshot_timeout_ms"] = json!(e2b_snapshot_timeout_ms()?);
    Ok(options)
}

fn e2b_recovery_descriptor(e2b: &E2bDescriptor) -> serde_json::Value {
    json!({
        "api_base": e2b.api_url,
        "domain": e2b.domain,
        "envd_scheme": e2b.envd_scheme,
        "credential_ref": e2b.credential_ref,
    })
}

/// Reconcile interrupted runs and expired backend resources without launching an Agent.
pub async fn reap(config: &Configuration) -> Result<serde_json::Value> {
    let e2b = config
        .backends
        .iter()
        .find(|descriptor| descriptor.kind == BackendKind::E2b && descriptor.driver == "own")
        .and_then(|descriptor| descriptor.e2b.as_ref())
        .map(|settings| {
            let options = e2b_provider_options(settings, true, None)?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
                Arc::new(E2bProvider::new().with_cleanup_options(options)),
                solver::legacy_opencode(&settings.opencode_executable),
                deployment_db(),
                e2b_recovery_descriptor(settings),
            ))
        });
    let manager = config
        .runs_dir
        .join("runs.sqlite")
        .is_file()
        .then(|| RunManager::open_read_only(&config.runs_dir))
        .transpose()?;
    let mut results = Vec::new();
    if config.runs_dir.exists() {
        for directory in std::fs::read_dir(&config.runs_dir)? {
            let directory = directory?;
            if !directory.file_type()?.is_dir() {
                continue;
            }
            let name = directory.file_name();
            let Some(id) = name.to_str() else { continue };
            if uuid::Uuid::parse_str(id).is_err() {
                continue;
            }
            let path = directory.path();
            let recorded = match manager
                .as_ref()
                .map(|manager| manager.recorded_solver(id))
                .transpose()
            {
                Ok(recorded) => recorded.flatten(),
                Err(error) => {
                    results.push(json!({"run_id": id, "error": error.to_string()}));
                    continue;
                }
            };
            if recorded.is_some() {
                if let Err(error) = manager.as_ref().unwrap().reconcile_interruption(id) {
                    results.push(json!({"run_id": id, "error": error.to_string()}));
                    continue;
                }
            }
            let local_solver = recorded
                .as_ref()
                .and_then(|(_, identity)| identity.as_ref())
                .cloned()
                .unwrap_or_else(|| solver::legacy_opencode(Path::new("opencode")));
            match OwnBackend::reap_local_run(
                &path,
                id,
                OWN_BACKEND_OWNER,
                solver::runtime(&local_solver, Some(&path), &config.limits),
            )
            .await
            {
                Ok(Some(result)) => results.push(json!({"run_id": id, "cleanup": result})),
                Ok(None) => {}
                Err(error) => results.push(json!({"run_id": id, "error": error.to_string()})),
            }
            if let Some((Some(BackendKind::E2b), identity)) = &recorded {
                if identity
                    .as_ref()
                    .is_none_or(|identity| identity.kind == SolverAgentKind::Opencode)
                {
                    let cleanup = (|| {
                        let Some(_lock) = orchestration_backend_own::lock_run(&path)? else {
                            return Ok(0);
                        };
                        platform_agent_opencode::OpenCodeRuntime::reap_run_directory(&path)
                    })();
                    if let Err(error) = cleanup {
                        results.push(
                            json!({"run_id": id, "error": format!("OpenCode cleanup: {error}")}),
                        );
                    }
                }
            }
            if let Some(Ok((provider, legacy, db, descriptor))) = &e2b {
                let identity = match recorded {
                    Some((Some(BackendKind::E2b), Some(identity))) => identity,
                    Some((Some(kind), _)) if kind != BackendKind::E2b => continue,
                    _ => legacy.clone(),
                };
                match OwnBackend::reap_expired_e2b(
                    &path,
                    db,
                    id,
                    OWN_BACKEND_OWNER,
                    descriptor,
                    provider.clone(),
                    solver::runtime(&identity, None, &config.limits),
                )
                .await
                {
                    Ok(Some(result)) => results.push(json!({"run_id": id, "cleanup": result})),
                    Ok(None) => {}
                    Err(error) => results.push(json!({"run_id": id, "error": error})),
                }
            }
        }
    }
    if let Some(Err(error)) = e2b {
        return Err(error);
    }
    Ok(json!({"runs": results}))
}

fn docker_unavailable(error: impl std::fmt::Display) -> RunError {
    RunError::new(
        RunErrorCode::BackendUnavailable,
        format!("Docker admission failed: {error}"),
    )
}

// Grants cover the assembled backend's host and algorithm execution operations.
fn grants(workspace_package: bool) -> std::collections::BTreeSet<Capability> {
    [
        Capability::PrepareRoot,
        Capability::RenewRunLease,
        Capability::ReclaimRun,
        Capability::ExportWorkspace,
        Capability::Snapshot,
        Capability::Fork,
        Capability::AgentTurn,
        Capability::CancelJob,
        Capability::Inspect,
        Capability::Exec,
        Capability::FileRead,
        Capability::FileWrite,
        Capability::Diff,
        Capability::Release,
    ]
    .into_iter()
    .chain(workspace_package.then_some(Capability::PrepareWorkspacePackage))
    .collect()
}

fn credential_environment(
    reference: &str,
    private_name: &str,
    resolve_files: bool,
) -> Result<String> {
    match parse_credential_ref(reference)? {
        CredentialRef::Env(name) => Ok(name.into()),
        CredentialRef::File(_) => {
            if resolve_files {
                let value = resolve_credential_ref(reference, CredentialPurpose::E2b)?;
                std::env::set_var(private_name, value.as_str()?);
            }
            Ok(private_name.into())
        }
    }
}

#[cfg(test)]
mod credential_tests {
    use super::*;

    #[test]
    fn missing_credentials_identify_their_deployment_purpose() {
        let reference = "env:XGOVERNOR_TEST_UNSET_CREDENTIAL_PURPOSE";
        assert_eq!(
            resolve_credential_ref(reference, CredentialPurpose::Model)
                .unwrap_err()
                .to_string(),
            "configured model credential is unavailable",
        );
        assert_eq!(
            resolve_credential_ref(reference, CredentialPurpose::E2b)
                .unwrap_err()
                .to_string(),
            "configured E2B credential is unavailable",
        );
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use platform_contracts_sandbox::{
        BackendId, ProviderCreateRequest, ProviderLifecycle, ProviderLifecycleReason,
    };
    use platform_sandbox::worktree::{WorktreeConfig, WorktreeProvider};
    use std::{fs, process::Command};

    #[test]
    fn e2b_assembly_sets_deadlines_for_run_and_upload() -> Result<()> {
        const CREATE: &str = "XGOVERNOR_E2B_CREATE_TIMEOUT_MS";
        const SNAPSHOT: &str = "XGOVERNOR_E2B_SNAPSHOT_TIMEOUT_MS";
        const CHILD: &str = "XG_TEST_E2B_ASSEMBLY_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = Command::new(std::env::current_exe()?)
                .arg("e2b_assembly_sets_deadlines_for_run_and_upload")
                .env(CHILD, "1")
                .env(CREATE, "125")
                .env(SNAPSHOT, "250")
                .output()?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}"
            );
            return Ok(());
        }
        let descriptor: E2bDescriptor = serde_json::from_value(json!({
            "api_url": "https://api.example.org", "domain": "example.org", "envd_scheme": "https",
            "credential_ref": "env:E2B_API_KEY", "timeout_secs": 3600,
        }))?;
        let uploaded = json!({"api_key": "example-upload-credential"});
        for upload in [None, Some(&uploaded)] {
            let options = e2b_provider_options(&descriptor, false, upload)?;
            assert_eq!(options["create_timeout_ms"], 125);
            assert_eq!(options["snapshot_timeout_ms"], 250);
            let field = if upload.is_some() {
                "api_key"
            } else {
                "api_key_env"
            };
            assert!(options[field].is_string());
        }
        for value in [Some("0"), None] {
            for name in [CREATE, SNAPSHOT] {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
            let options = e2b_provider_options(&descriptor, false, None)?;
            assert!(options["create_timeout_ms"].is_null());
            assert!(options["snapshot_timeout_ms"].is_null());
        }
        Ok(())
    }

    #[tokio::test]
    async fn reap_retries_worktree_cleanup_left_with_its_git_link() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        fs::create_dir(&source).unwrap();
        let git = |path: &Path, args: &[&str]| {
            let output = Command::new("git")
                .current_dir(path)
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };
        git(&source, &["init", "-q"]);
        git(&source, &["commit", "--allow-empty", "-qm", "baseline"]);
        let baseline = git(&source, &["rev-parse", "HEAD"]);
        let runs = root.path().join("runs");
        let id = uuid::Uuid::new_v4();
        let run = runs.join(id.to_string());
        fs::create_dir_all(&run).unwrap();
        let provider = WorktreeProvider::open(WorktreeConfig {
            state_dir: run.clone(),
            source_repository: source.clone(),
        })
        .unwrap();
        let instance = provider
            .create(ProviderCreateRequest {
                backend_id: BackendId("worktree".into()),
                owner_ref: OWN_BACKEND_OWNER.into(),
                reason: ProviderLifecycleReason::Acquire,
                resource_limits: Default::default(),
                provider_options: json!({"commit": baseline.trim()}),
                correlation: json!({}),
            })
            .await
            .unwrap();
        drop(provider);

        let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
        let private_git = run.join("worktree/repository");
        let gitdir = private_git.join("worktrees").join(&instance.instance_id.0);
        fs::write(
            workspace.join(".git"),
            format!("gitdir: {}\n", gitdir.display()),
        )
        .unwrap();
        let db_path = run.join("worktree/ledger.sqlite");
        let db = rusqlite::Connection::open(&db_path).unwrap();
        let saved: String = db
            .query_row("SELECT body FROM resources", [], |row| row.get(0))
            .unwrap();
        let mut record: serde_json::Value = serde_json::from_str(&saved).unwrap();
        record["phase"] = json!("Creating");
        db.execute("UPDATE resources SET body = ?1", [record.to_string()])
            .unwrap();
        drop(db);
        fs::rename(&source, root.path().join("source-moved")).unwrap();

        let config: Configuration = serde_json::from_value(json!({
            "runs_dir": runs, "algorithms_dir": root.path(), "models": {},
        }))
        .unwrap();
        let worker = orchestration_backend_own::lock_run(&run).unwrap().unwrap();
        assert_eq!(reap(&config).await.unwrap(), json!({"runs": []}));
        assert!(workspace.join(".git").is_file());
        drop(worker);

        let reports = reap(&config).await.unwrap();
        assert!(reports["runs"][0]["error"]
            .as_str()
            .unwrap()
            .contains("ledger is missing"));
        assert!(workspace.join(".git").is_file());

        SqliteProviderInstanceLedger::open(&run.join("platform.sqlite")).unwrap();
        let store = rusqlite::Connection::open(run.join("backend.sqlite")).unwrap();
        store.execute_batch(
            "CREATE TABLE own_objects (kind TEXT, id TEXT, body TEXT NOT NULL, PRIMARY KEY(kind,id));",
        ).unwrap();
        store
            .execute(
                "INSERT INTO own_objects VALUES('admission','run',?1)",
                [json!({
                    "run": id.to_string(), "plugin": "fixture", "owner": OWN_BACKEND_OWNER,
                    "grants": [], "network_policy": "allow_internet", "environment": "worktree",
                    "execution_version": 1, "worktree": {"repository": "https://example.invalid/fixture.git"},
                })
                .to_string()],
            )
            .unwrap();
        store
            .execute(
                "INSERT INTO own_objects VALUES('lease','run',?1)",
                [json!({"expires_at": "2099-01-01T00:00:00Z", "reclaiming": false}).to_string()],
            )
            .unwrap();
        assert_eq!(reap(&config).await.unwrap(), json!({"runs": []}));
        assert!(workspace.join(".git").is_file());
        store
            .execute(
                "UPDATE own_objects SET body=?1 WHERE kind='lease'",
                [json!({"expires_at": "2099-01-01T00:00:00Z", "reclaiming": true}).to_string()],
            )
            .unwrap();

        let resources = rusqlite::Connection::open(&db_path).unwrap();
        let mut foreign = record.clone();
        foreign["owner"] = json!("foreign");
        resources
            .execute("UPDATE resources SET body=?1", [foreign.to_string()])
            .unwrap();
        let reports = reap(&config).await.unwrap();
        assert!(reports["runs"][0]["error"]
            .as_str()
            .unwrap()
            .contains("different run owner"));
        assert!(workspace.join(".git").is_file());
        resources
            .execute("UPDATE resources SET body=?1", [record.to_string()])
            .unwrap();

        fs::write(run.join("selected.patch"), b"result").unwrap();
        assert_eq!(
            reap(&config).await.unwrap(),
            json!({"runs": [{
                "run_id": id, "cleanup": {"status": "complete", "remaining": [], "message": ""},
            }]})
        );
        assert!(!workspace.exists());
        assert!(!gitdir.exists());
        assert!(!private_git.exists());
        assert_eq!(fs::read(run.join("selected.patch")).unwrap(), b"result");
        assert_eq!(reap(&config).await.unwrap(), json!({"runs": []}));
    }
}
