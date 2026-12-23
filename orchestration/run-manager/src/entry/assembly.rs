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

/// Resolve local settings without opening provider state or contacting a daemon.
pub(super) fn validate_backend(descriptor: &BackendDescriptor) -> Result<Option<DockerConfig>> {
    if descriptor.driver != "own" {
        return Err("backend kind/driver is not supported by this distribution".into());
    }
    match (descriptor.kind, &descriptor.e2b, &descriptor.docker) {
        (BackendKind::Worktree, None, None) => Ok(None),
        (BackendKind::E2b, Some(e2b), None) if e2b.timeout_secs > 0 => Ok(None),
        (BackendKind::E2b, Some(_), None) => Err("E2B timeout must be positive".into()),
        (BackendKind::Docker, None, Some(settings)) => {
            let mut config = DockerConfig::from_env_with_overrides(
                settings.tool_user.as_deref(),
                &settings.limits,
            )
            .map_err(docker_unavailable)?;
            config.image = settings.image.clone();
            config.socket = settings.socket.clone();
            config.validate().map_err(docker_unavailable)?;
            Ok(Some(config))
        }
        _ => Err("own backend requires matching configuration".into()),
    }
}

pub(super) async fn assemble(
    descriptor: &BackendDescriptor,
    identity: &SolverIdentity,
    config: &Configuration,
    directory: &Path,
    context: CallContext,
    run_config: &orchestration_contract::run::RunConfig,
    resolve_files: bool,
    upload: Option<&super::workspace::Upload>,
    local: Option<&Path>,
) -> Result<Arc<dyn ExecutionBackend>> {
    let policy = run_config.network_policy;
    let docker = validate_backend(descriptor)?;
    if descriptor.kind == BackendKind::Worktree {
        if local.is_none() {
            return Err(RunError::new(
                RunErrorCode::BackendUnavailable,
                "worktree requires a local Git checkout",
            )
            .into());
        }
        if policy == NetworkPolicy::Offline {
            return Err(RunError::new(
                RunErrorCode::CapabilityMismatch,
                "worktree does not support offline execution",
            )
            .into());
        }
    }
    let llm = None;
    let ledger = Arc::new(SqliteProviderInstanceLedger::open_with_deployment_quota(
        &directory.join("platform.sqlite"),
        &deployment_db(),
        &context.run_id,
    )?);
    let runtime = solver::runtime(
        identity,
        (resolve_files && identity.kind.uses_run_directory(descriptor.kind)).then_some(directory),
        &config.limits,
        Some(run_config),
    );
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
            Default::default(),
        )?;
        if resolve_files {
            own.record_recovery_connection(&e2b_recovery_descriptor(e2b))?;
        }
        for (image, template) in &e2b.image_templates {
            own.register_image_template(image, template)?;
        }
        (own, manager)
    } else if let Some(source) = local {
        let mode = descriptor
            .worktree_isolation()
            .ok_or("missing worktree policy")?;
        let provider = Arc::new(
            WorktreeProvider::open_with_paths(
                WorktreeConfig {
                    state_dir: directory.into(),
                    source_repository: source.into(),
                },
                mode,
                &config.worktree_protected_paths(mode),
                descriptor.read_only_paths(),
            )
            .map_err(|e| {
                RunError::new(
                    RunErrorCode::BackendUnavailable,
                    format!("Worktree admission failed: {e}"),
                )
            })?,
        );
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
            Default::default(),
            provider,
            source.to_str().ok_or("worktree path must be UTF-8")?.into(),
        )?;
        (own, manager)
    } else {
        let mut config = docker.expect("Docker configuration validated");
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
            Default::default(),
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
    Ok(Arc::new(own))
}

pub(super) const OWN_BACKEND_OWNER: &str = "mcts-local-user";

pub(super) fn deployment_db() -> std::path::PathBuf {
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
    let db = deployment_db();
    let e2b = config
        .backends
        .iter()
        .find(|descriptor| descriptor.kind == BackendKind::E2b && descriptor.driver == "own")
        .and_then(|descriptor| descriptor.e2b.as_ref())
        .map(|settings| {
            let options = e2b_provider_options(settings, true, None)?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
                Arc::new(E2bProvider::new().with_cleanup_options(options)),
                e2b_recovery_descriptor(settings),
            ))
        });
    let manager = config
        .runs_dir
        .join("runs.sqlite")
        .is_file()
        .then(|| RunManager::open_read_only(&config.runs_dir))
        .transpose()?
        .map(|manager| manager.with_configuration(config));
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
            let run = manager.as_ref().filter(|_| recorded.is_some());
            if let Some(manager) = run {
                if let Err(error) = manager.reconcile_interruption(id) {
                    results.push(json!({"run_id": id, "error": error.to_string()}));
                    continue;
                }
            }
            let report = |backend, receipt: RunReclaimed| {
                if let Some(manager) = run {
                    if let Err(error) = manager.record_reap(id, backend, &receipt) {
                        return json!({"run_id": id, "error": format!("record cleanup: {error}")});
                    }
                }
                json!({"run_id": id, "cleanup": receipt})
            };
            let local_solver = recorded
                .as_ref()
                .and_then(|(_, identity)| identity.as_ref())
                .cloned()
                .unwrap_or_else(solver::cleanup_identity);
            match OwnBackend::reap_local_run(
                &path,
                &db,
                id,
                OWN_BACKEND_OWNER,
                solver::runtime(&local_solver, Some(&path), &config.limits, None),
            )
            .await
            {
                Ok(Some(result)) => results.push(report(BackendKind::Worktree, result)),
                Ok(None) => {}
                Err(error) => results.push(json!({"run_id": id, "error": error.to_string()})),
            }
            if let Some((Some(kind), _)) = &recorded {
                if local_solver.kind.uses_run_directory(*kind) {
                    let cleanup = (|| {
                        let Some(_lock) = orchestration_backend_own::lock_run(&path)? else {
                            return Ok(0);
                        };
                        xg_opencode_acp::OpenCodeAgent::reap_run_directory(&path)
                    })();
                    if let Err(error) = cleanup {
                        results.push(
                            json!({"run_id": id, "error": format!("OpenCode cleanup: {error}")}),
                        );
                    }
                }
            }
            if let Some(Ok((provider, descriptor))) = &e2b {
                if matches!(recorded, Some((Some(kind), _)) if kind != BackendKind::E2b) {
                    continue;
                }
                match OwnBackend::reap_expired_e2b(
                    &path,
                    &db,
                    id,
                    OWN_BACKEND_OWNER,
                    descriptor,
                    provider.clone(),
                    solver::runtime(&local_solver, None, &config.limits, None),
                )
                .await
                {
                    Ok(Some(result)) => results.push(report(BackendKind::E2b, result)),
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
