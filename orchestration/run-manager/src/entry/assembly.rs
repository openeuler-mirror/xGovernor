//! Native backend assembly. Admission and worker instances use backend declarations.
use std::{path::Path, sync::Arc, time::Duration};

use super::solver;
use crate::{config::*, Result, RunManager};
use orchestration_backend_own::OwnBackend;
use orchestration_contract::{
    execution::*,
    run::{BackendKind, RunError, RunErrorCode},
};
use platform_contracts_agent::{LlmApi, ModelCredential, ResolvedModel};
use platform_sandbox::quota::{InstanceManager, InstanceManagerConfig};
use platform_sandbox::{
    docker::{DockerConfig, DockerProvider},
    e2b::E2bProvider,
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
) -> Result<Arc<dyn ExecutionBackend>> {
    if descriptor.driver != "own" {
        return Err("backend kind/driver is not supported by this distribution".into());
    }
    let model_name = match (descriptor.kind, &descriptor.e2b, &descriptor.docker) {
        (BackendKind::E2b, Some(e2b), None) => {
            if e2b.timeout_secs == 0 {
                return Err("E2B timeout must be positive".into());
            }
            &e2b.model
        }
        (BackendKind::Docker, None, Some(docker)) => &docker.model,
        _ => return Err("own backend requires matching E2B or Docker configuration".into()),
    };
    let model = config
        .models
        .get(model_name)
        .ok_or("configured backend model is missing")?;
    let llm = if resolve_files {
        Some(ResolvedModel {
            profile: model_name.clone(),
            revision: 1,
            provider: model.provider.clone(),
            model: model.model.clone(),
            api_base: model.api_base.clone(),
            api: LlmApi::OpenaiCompletions,
            capabilities: None,
            credential: ModelCredential::new(
                resolve_credential(&model.credential_ref, CredentialPurpose::Model)?.into_bytes(),
            ),
        })
    } else {
        None
    };
    let ledger = Arc::new(SqliteProviderInstanceLedger::open_with_deployment_quota(
        &directory.join("platform.sqlite"),
        &deployment_db(),
        &context.run_id,
    )?);
    let runtime = solver::runtime(
        identity,
        (resolve_files && descriptor.kind == BackendKind::E2b).then_some(directory),
    );
    let bootstrap = solver::bootstrap(identity.kind);
    let owner = OWN_BACKEND_OWNER.into();
    let store = directory.join("backend.sqlite");
    let (own, manager) = if let Some(e2b) = &descriptor.e2b {
        let options = match upload {
            Some(upload) => upload.provider_options.clone(),
            None => e2b_provider_options(e2b, resolve_files)?,
        };
        let maximum = match std::env::var("XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL") {
            Ok(value) => value
                .parse::<u32>()
                .ok()
                .filter(|limit| *limit > 0)
                .ok_or("XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL must be a positive integer")?
                as usize,
            Err(std::env::VarError::NotPresent) => 1024,
            Err(error) => return Err(error.into()),
        };
        let provider = Arc::new(E2bProvider::new().with_cleanup_options(options.clone()));
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            ledger,
            platform_contracts_sandbox::ProviderKind("e2b".into()),
            InstanceManagerConfig::new(maximum),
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
            InstanceManagerConfig::new(maximum),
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

fn e2b_provider_options(e2b: &E2bDescriptor, resolve_files: bool) -> Result<serde_json::Value> {
    Ok(json!({
        "api_base": e2b.api_url,
        "domain": e2b.domain,
        "envd_scheme": e2b.envd_scheme,
        "api_key_env": credential_environment(&e2b.credential_ref, "MCTS_OWN_E2B_KEY", resolve_files)?,
        "timeout_secs": e2b.timeout_secs,
    }))
}

fn e2b_recovery_descriptor(e2b: &E2bDescriptor) -> serde_json::Value {
    json!({
        "api_base": e2b.api_url,
        "domain": e2b.domain,
        "envd_scheme": e2b.envd_scheme,
        "credential_ref": e2b.credential_ref,
    })
}

/// A timer can invoke this without opening the run manager or an Agent worker.
pub async fn reap(config: &Configuration) -> Result<serde_json::Value> {
    let e2b = config
        .backends
        .iter()
        .find(|descriptor| descriptor.kind == BackendKind::E2b && descriptor.driver == "own")
        .and_then(|descriptor| descriptor.e2b.as_ref())
        .map(|settings| {
            let options = e2b_provider_options(settings, true)?;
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
            match OwnBackend::reap_expired_worktree(&path, id, OWN_BACKEND_OWNER).await {
                Ok(Some(reaped)) if reaped > 0 => {
                    results.push(json!({"run_id": id, "backend": "worktree", "reaped": reaped}));
                }
                Ok(_) => {}
                Err(error) => {
                    results.push(
                        json!({"run_id": id, "backend": "worktree", "error": error.to_string()}),
                    );
                }
            }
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
                    solver::runtime(&identity, None),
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

pub(super) fn read_credential_file(path: &Path) -> Result<String> {
    use std::io::Read;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    if !path.is_absolute() {
        return Err("credential file path must be absolute".into());
    }
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| "credential file is unavailable")?;
    let metadata = file
        .metadata()
        .map_err(|_| "credential file is unavailable")?;
    if !metadata.is_file() {
        return Err("credential path must refer to a regular file".into());
    }
    if metadata.permissions().mode() & 0o044 != 0 {
        return Err(
            "credential file is readable by group or others; run chmod 600 on the file".into(),
        );
    }
    let mut value = String::new();
    file.read_to_string(&mut value)
        .map_err(|_| "credential file is unavailable")?;
    let value = value.trim();
    if value.is_empty() {
        return Err("credential file is empty".into());
    }
    Ok(value.to_owned())
}

#[derive(Clone, Copy)]
pub(super) enum CredentialPurpose {
    Model,
    E2b,
}

pub(super) fn resolve_credential(reference: &str, purpose: CredentialPurpose) -> Result<String> {
    let name = match purpose {
        CredentialPurpose::Model => "model",
        CredentialPurpose::E2b => "E2B",
    };
    if let Some(file) = reference.strip_prefix("file:") {
        return read_credential_file(Path::new(file))
            .map_err(|error| format!("configured {name} credential: {error}").into());
    }
    let variable = credential_environment(reference, "", false)
        .map_err(|error| format!("configured {name} credential: {error}"))?;
    std::env::var(variable)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("configured {name} credential is unavailable").into())
}

fn credential_environment(
    reference: &str,
    private_name: &str,
    resolve_files: bool,
) -> Result<String> {
    if let Some(file) = reference.strip_prefix("file:") {
        if !Path::new(file).is_absolute() {
            return Err("credential file path must be absolute".into());
        }
        if resolve_files {
            let value = read_credential_file(Path::new(file))?;
            std::env::set_var(private_name, value);
        }
        return Ok(private_name.into());
    }
    let name = reference
        .strip_prefix("env:")
        .ok_or("credential source must be env:NAME or file:/absolute/path")?;
    if name.is_empty()
        || !name
            .bytes()
            .enumerate()
            .all(|(i, c)| c.is_ascii_alphabetic() || c == b'_' || (i > 0 && c.is_ascii_digit()))
    {
        return Err("invalid credential environment reference".into());
    }
    Ok(name.into())
}

#[cfg(test)]
mod credential_tests {
    use super::*;

    #[test]
    fn missing_credentials_identify_their_deployment_purpose() {
        let reference = "env:XGOVERNOR_TEST_UNSET_CREDENTIAL_PURPOSE";
        assert_eq!(
            resolve_credential(reference, CredentialPurpose::Model)
                .unwrap_err()
                .to_string(),
            "configured model credential is unavailable",
        );
        assert_eq!(
            resolve_credential(reference, CredentialPurpose::E2b)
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
    fn credential_file_must_not_be_readable_by_group_or_others() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("credential");
        fs::write(&path, "example-key\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        assert!(read_credential_file(&path)
            .unwrap_err()
            .to_string()
            .contains("chmod 600"));
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(read_credential_file(&path).unwrap(), "example-key");
    }

    #[tokio::test]
    async fn reap_removes_expired_worktree_left_with_its_git_link() {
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
            instance_ttl: Duration::from_secs(60),
            snapshot_ttl: Duration::from_secs(60),
            deployment: Default::default(),
            path_isolation: None,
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
        record["expires_at_ms"] = json!(0);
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
                [json!({"expires_at": "2000-01-01T00:00:00Z", "reclaiming": false}).to_string()],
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

        assert_eq!(
            reap(&config).await.unwrap(),
            json!({"runs": [{
                "run_id": id, "backend": "worktree", "reaped": 1,
            }]})
        );
        assert!(!workspace.exists());
        assert!(!gitdir.exists());
        assert!(git(&private_git, &["for-each-ref", "refs/xgovernor"]).is_empty());
        assert_eq!(reap(&config).await.unwrap(), json!({"runs": []}));
    }
}
