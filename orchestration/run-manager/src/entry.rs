//! Shared host-side admission and worker assembly.
mod assembly;
pub mod command;
mod request;
mod solver;
mod workspace;

pub use assembly::reap;
pub use request::normalize_start_request;
pub(crate) use request::validate_start_request;
pub use workspace::upload_errors;

use crate::{
    config::{configured_backend, BackendRegistration, Configuration, WorktreeIsolation},
    service::Service,
    Result, RunManager, Usage,
};
use orchestration_contract::{
    execution::{CallContext, EnvironmentRef, ExecutionBackend, RootDescription, WorkspaceSource},
    run::*,
};
use platform_sandbox::worktree::WorktreeProvider;
use serde_json::{json, Value};
use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
    sync::Arc,
};

/// Render a stable rejection without exposing internal storage diagnostics.
pub fn public_error(error: Box<dyn std::error::Error + Send + Sync>) -> String {
    let mut public = error
        .downcast_ref::<RunError>()
        .cloned()
        .unwrap_or_else(|| RunError::new(RunErrorCode::Internal, "run operation unavailable"));
    public.message = crate::redaction::text(public.message, &[]);
    public.json()
}

/// Prepare the human confirmation prompt without exposing the approval proof.
pub fn confirmation_view(
    preview: &Value,
    config: &Configuration,
    _selection: &BackendSelection,
) -> Value {
    let mut view = preview.clone();
    if let Some(fields) = view.as_object_mut() {
        fields.remove("confirm_token");
    }
    crate::redaction::value(&mut view, &crate::worker::configured_secrets(config));
    view
}

/// Probe actual configured capabilities before accepting a run or offering upload consent.
pub async fn admitted_service(
    service: &Service,
    config: &Configuration,
    request: &StartRequest,
) -> Result<Service> {
    let path = std::env::var_os("PATH");
    admitted_service_on_path(service, config, request, path.as_deref()).await
}

async fn admitted_service_on_path(
    service: &Service,
    config: &Configuration,
    request: &StartRequest,
    path: Option<&OsStr>,
) -> Result<Service> {
    let algorithm = &request.config.algorithm.namespace;
    let entry = config
        .algorithm_entry(algorithm)
        .map_err(|error| RunError::new(RunErrorCode::InvalidRequest, error.to_string()))?;
    if !entry.is_file() {
        return Err(RunError::new(
            RunErrorCode::InvalidRequest,
            format!("algorithm {algorithm:?} is not installed"),
        )
        .into());
    }
    let descriptor =
        &configured_backend(config, &request.config.backend)?.with_resolved_worktree_paths()?;
    if descriptor.kind != BackendKind::Docker
        && matches!(&request.code_source, CodeSource::Task { task, .. } if task == "generic")
    {
        return Err(RunError::new(
            RunErrorCode::InvalidRequest,
            "start a generic task with --repo instead of --task generic",
        )
        .into());
    }
    if descriptor.kind == BackendKind::Worktree && !select_local_worktree(service, config, request)
    {
        return Err(RunError::new(
            RunErrorCode::WorkspaceUnsupported,
            "worktree requires a local xg-go Git checkout",
        )
        .into());
    }
    let identity = solver::admit(service.manager.solver_override, config.agent, path).await?;
    let probe = if descriptor.kind == BackendKind::Worktree {
        tempfile::tempdir_in(&config.runs_dir)?
    } else {
        tempfile::tempdir()?
    };
    let backend = assembly::assemble(
        descriptor,
        &identity,
        config,
        probe.path(),
        CallContext {
            plugin_id: "admission".into(),
            run_id: "admission".into(),
            timeout_ms: Some(1000),
        },
        &request.config,
        false,
        None,
        worktree_path(request),
    )
    .await?;
    let mut manager = RunManager::open(
        &config.runs_dir,
        vec![BackendRegistration {
            kind: descriptor.kind,
            capabilities: backend.capabilities(),
        }],
    )?
    .with_secrets(crate::worker::configured_secrets(config))
    .with_admission(descriptor, identity, &service.manager);
    manager.candidate_archive_max_bytes = config.candidate_archive_max_bytes;
    if let Some(profile) = request.config.algorithm.parameters.get("prompt_profile") {
        if !orchestration_contract::algorithm(algorithm).is_some_and(|spec| spec.prompt_profile) {
            return Err("algorithm does not support prompt_profile".into());
        }
        let name = profile["name"].as_str().ok_or("invalid prompt profile")?;
        manager.prompt_snapshot = Some(
            config
                .prompt_profiles
                .get(name)
                .ok_or("unknown prompt profile")?
                .snapshot(name)?,
        );
    }
    Ok(Service {
        manager,
        configuration: service.configuration.clone(),
        executable: service.executable.clone(),
    })
}

const SUBMODULE_HINT: &str =
    "Run git submodule update --init to check out the listed paths, or confirm to continue without them.";

/// Probe the default solver without opening a run, backend or model session.
pub async fn check_solver(config: &Configuration) -> Result<crate::config::SolverAgentKind> {
    let path = std::env::var_os("PATH");
    Ok(solver::admit(None, config.agent, path.as_deref())
        .await?
        .kind)
}

fn has_worktree(config: &Configuration) -> bool {
    config
        .backends
        .iter()
        .any(|b| b.kind == BackendKind::Worktree)
}

pub fn default_local_backend(config: &Configuration) -> Result<&crate::config::BackendDescriptor> {
    let selection = if has_worktree(config) {
        BackendSelection::Explicit(BackendKind::Worktree)
    } else {
        BackendSelection::Auto
    };
    let backend = configured_backend(config, &selection)?;
    assembly::validate_backend(backend)?;
    Ok(backend)
}

fn select_local_worktree(
    service: &Service,
    config: &Configuration,
    request: &StartRequest,
) -> bool {
    service.manager.local_entry
        && matches!(request.code_source, CodeSource::LocalRepository { .. })
        && match request.config.backend {
            BackendSelection::Auto => has_worktree(config),
            BackendSelection::Explicit(kind) => kind == BackendKind::Worktree,
        }
}

fn worktree_path(request: &StartRequest) -> Option<&Path> {
    match (&request.code_source, &request.config.backend) {
        (
            CodeSource::LocalRepository { path },
            BackendSelection::Explicit(BackendKind::Worktree),
        ) => Some(path),
        _ => None,
    }
}

fn checkout(path: &Path) -> Result<(PathBuf, String)> {
    WorktreeProvider::source_checkout(path).map_err(|error| {
        RunError::new(
            RunErrorCode::InvalidRequest,
            format!("a Git checkout with a commit is required: {error}"),
        )
        .into()
    })
}

fn worktree_root(path: &Path, request: &StartRequest) -> Result<RootDescription> {
    let (_, commit) = checkout(path)?;
    Ok(RootDescription {
        environment: EnvironmentRef::Template("worktree".into()),
        workspace: WorkspaceSource::Git {
            repository: path.to_str().ok_or("worktree path must be UTF-8")?.into(),
            commit,
        },
        working_directory: crate::config::PACKAGE_ROOT.into(),
        network_policy: request.config.network_policy,
    })
}

fn receipt(manager: &RunManager, response: StartResponse) -> Result<Value> {
    let mut value = serde_json::to_value(&response)?;
    if manager.worktree_isolation(&response.run_id)? == Some(WorktreeIsolation::None) {
        value["warning"] = json!("Warning: worktree.isolation is none. Commands can read, modify or delete host files with your permissions.");
    }
    Ok(value)
}

pub async fn start(
    service: &Service,
    config: &Configuration,
    mut request: StartRequest,
    token: Option<&str>,
) -> Result<Value> {
    validate_start_request(&request)?;
    config.limits.validate_run_input(&request)?;
    let worktree = select_local_worktree(service, config, &request);
    if worktree {
        if request.approval.workspace.is_some() {
            return Err(RunError::new(
                RunErrorCode::WorkspaceApprovalMismatch,
                "worktree does not use upload confirmation",
            )
            .into());
        }
        request.config.backend = BackendSelection::Explicit(BackendKind::Worktree);
    }
    let local = match &request.code_source {
        CodeSource::LocalRepository { path } if worktree => Some(checkout(path)?.0),
        CodeSource::LocalRepository { path } => Some(std::path::absolute(path)?),
        _ => None,
    };
    if let Some(path) = &local {
        request.code_source = CodeSource::LocalRepository { path: path.clone() };
    }
    let archive = config.candidate_archive_max_bytes;
    let manifest = token
        .map(|token| command::verify(&request, token, worktree, archive))
        .transpose()?
        .flatten();
    if let Some(existing) = service.manager.find_start(&request.start_key)? {
        let previous = service.manager.request(&existing.run_id)?;
        let mut retry = request.clone();
        if local.is_some() {
            if retry.config.backend == BackendSelection::Auto {
                retry.config.backend = previous.config.backend.clone();
            }
            let approval = previous.approval.workspace.as_ref();
            if manifest
                .is_some_and(|token| !approval.is_some_and(|value| value.manifest_ref == token))
            {
                return Err(RunError::new(
                    RunErrorCode::WorkspaceApprovalMismatch,
                    "workspace confirmation does not match the accepted request",
                )
                .into());
            }
            if retry.approval.workspace.is_none() {
                retry.approval.workspace = approval.cloned();
            }
        }
        if previous != retry {
            return Err(RunError::new(
                RunErrorCode::StartKeyConflict,
                "start key conflicts with an existing request",
            )
            .into());
        }
        let _ = service.spawn_accepted(existing.clone());
        return receipt(&service.manager, existing);
    }
    if local.is_none() && token.is_none() && (!service.manager.local_entry || archive.is_some()) {
        return Ok(command::confirmation(&request, None, archive));
    }
    if worktree {
        let path = local.expect("local worktree path");
        let missing = WorktreeProvider::uninitialized_submodules(&path).map_err(|error| {
            RunError::new(
                RunErrorCode::InvalidRequest,
                format!("could not inspect submodules: {error}"),
            )
        })?;
        if (!missing.is_empty() || archive.is_some()) && token.is_none() {
            let mut receipt = command::confirmation(&request, None, archive);
            receipt["backend"] = json!("worktree");
            if !missing.is_empty() {
                receipt["uninitialized_submodules"] = json!(missing);
                receipt["submodule_hint"] = json!(SUBMODULE_HINT);
            }
            return Ok(receipt);
        }
        let service = admitted_service(service, config, &request).await?;
        let accepted = service.manager.start_repository(request, &missing, true)?;
        return receipt(&service.manager, service.spawn_accepted(accepted)?);
    }
    let local_entry = service.manager.local_entry;
    let service = admitted_service(service, config, &request).await?;
    if local.is_none() {
        return Ok(serde_json::to_value(service.start_run(request)?)?);
    }
    let path = local.expect("local upload path");
    let backend = service.manager.workspace_backend(&request)?;
    let (approval, auto_apply) =
        match workspace::admit(config, &request, &path, backend, manifest, local_entry)? {
            workspace::Admission::Preview(preview, proof) => {
                return Ok(command::confirmation(
                    &request,
                    Some((preview, &proof.manifest_ref)),
                    archive,
                ))
            }
            workspace::Admission::Confirmed(approval, auto_apply) => (approval, auto_apply),
        };
    request.config.backend = BackendSelection::Explicit(backend);
    request.approval.workspace = Some(approval);
    let accepted = service.manager.start_repository(request, &[], auto_apply)?;
    Ok(serde_json::to_value(service.spawn_accepted(accepted)?)?)
}

/// Claim execution before opening the real backend or resolving credentials.
pub async fn run_worker(manager: &RunManager, config: &Configuration, run_id: &str) -> Result<()> {
    let selected = manager
        .result_run(ResultRequest {
            run_id: run_id.into(),
        })?
        .run
        .backend;
    let directory = manager.run_directory(run_id)?;
    let Some(request) = crate::worker::claim(manager, run_id).await? else {
        return Ok(());
    };
    let _lock = if selected == Some(BackendKind::E2b) {
        Some(lock_backend(&directory)?)
    } else {
        None
    };
    let initialized = async {
        let (upload, local_root) = if let Some(path) = worktree_path(&request) {
            (None, Some(worktree_root(path, &request)?))
        } else {
            (workspace::worker_upload(config, &request)?, None)
        };
        let provider = open_run_backend(
            manager,
            config,
            run_id,
            selected,
            &request,
            true,
            upload.as_ref(),
        )
        .await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
            provider,
            local_root.or_else(|| upload.map(|upload| upload.root)),
        ))
    }
    .await;
    let (provider, root) = match initialized {
        Ok(initialized) => initialized,
        Err(error) => {
            let code = if error
                .downcast_ref::<RunError>()
                .is_some_and(|error| error.code == RunErrorCode::WorkspaceApprovalMismatch)
            {
                "workspace_approval_mismatch"
            } else {
                "execution_failed"
            };
            let manager = manager.with_run_configuration(config, run_id)?;
            let message = crate::redaction::text(error.to_string(), &manager.secrets);
            // Approval and assembly run before this worker opens any environment.
            let run_id = run_id.to_owned();
            tokio::task::spawn_blocking(move || {
                manager.fail_initialization(
                    &run_id,
                    code,
                    format!("backend initialization failed: {message}"),
                )
            })
            .await??;
            return Ok(());
        }
    };
    crate::worker::execute_claimed(manager, config, provider, run_id, request, root).await
}

/// Settle recorded usage under the run lock after its worker has disappeared.
pub async fn reconcile_usage(
    manager: &RunManager,
    config: &Configuration,
    run_id: &str,
) -> Result<Usage> {
    manager.reconcile_interruption(run_id)?;
    let summary = manager
        .result_run(ResultRequest {
            run_id: run_id.into(),
        })?
        .run;
    if summary.status != RunStatus::Interrupted {
        return Err("usage reconciliation requires an interrupted run".into());
    }
    let directory = manager.run_directory(run_id)?;
    let lock = lock_backend(&directory)?;
    if summary.backend == Some(BackendKind::Worktree) {
        if !directory.join("execution.json").try_exists()? {
            return manager.interrupted_usage(run_id);
        }
        let identity = manager
            .solver_identity(run_id)?
            .unwrap_or_else(solver::cleanup_identity);
        let backend = orchestration_backend_own::OwnBackend::open_local_for_usage(
            &directory,
            &assembly::deployment_db(),
            run_id,
            assembly::OWN_BACKEND_OWNER,
            solver::runtime(&identity, None, &config.limits, None),
            lock,
        )?;
        return crate::worker::reconcile_interrupted_usage(
            manager,
            config,
            Arc::new(backend),
            run_id,
        )
        .await;
    }
    let request = manager.request(run_id)?;
    let provider = open_run_backend(
        manager,
        config,
        run_id,
        summary.backend,
        &request,
        false,
        None,
    )
    .await?;
    crate::worker::reconcile_interrupted_usage(manager, config, provider, run_id).await
}

fn lock_backend(directory: &Path) -> Result<orchestration_backend_own::RunLock> {
    Ok(orchestration_backend_own::lock_run(directory)?
        .ok_or("run is locked by its worker or recovery process")?)
}

async fn open_run_backend(
    manager: &RunManager,
    config: &Configuration,
    run_id: &str,
    selected: Option<BackendKind>,
    request: &StartRequest,
    execute: bool,
    workspace_upload: Option<&workspace::Upload>,
) -> Result<Arc<dyn ExecutionBackend>> {
    let selected = selected.ok_or("run has no selected backend")?;
    let descriptor = configured_backend(config, &BackendSelection::Explicit(selected))?;
    let resolved;
    let descriptor = if execute && selected == BackendKind::Worktree {
        resolved = descriptor.with_resolved_worktree_paths()?;
        if !manager.matches_worktree_policy(run_id, &resolved)? {
            return Err("worktree isolation changed after admission. Submit a new run.".into());
        }
        &resolved
    } else {
        descriptor
    };
    let identity = match manager.solver_identity(run_id)? {
        Some(identity) => identity,
        None if !execute => solver::cleanup_identity(),
        None => return Err("run has no recorded solver".into()),
    };
    if execute {
        solver::verify(&identity).await?;
    }
    let directory = manager.run_directory(run_id)?;
    assembly::assemble(
        descriptor,
        &identity,
        config,
        &directory,
        CallContext {
            plugin_id: request.config.algorithm.namespace.clone(),
            run_id: run_id.into(),
            timeout_ms: Some(1000),
        },
        &request.config,
        execute,
        workspace_upload,
        worktree_path(request),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SolverAgentKind;
    use serde_json::json;
    use std::{fs, os::unix::fs::PermissionsExt};

    pub(super) const ACP_PROBE: &str = r#"#!/usr/bin/python3
import json, os, sys
assert sys.argv[1:3] == ['acp', '--config']
assert 'XIAOO_PROBE_KEY' not in os.environ
request = json.loads(sys.stdin.readline())
assert request['method'] == 'initialize'
assert request['params']['clientCapabilities']['terminal']
print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': {
    'protocolVersion': 1,
    'agentInfo': {'name': 'xiaoo', 'version': '5.0.0-fixture'},
    'agentCapabilities': {'loadSession': True, '_meta': {'org.openeuler.xiaoo/acp': {
        'version': 1, 'mode': 'MODE', 'turnToolPolicy': True,
        'state': {'format': 'xiaoo-acp-conversation', 'version': 1, 'readVersions': [1], 'writeVersions': [1]}}}}}}), flush=True)
assert not sys.stdin.readline()
"#;

    #[test]
    fn profile_entry_points_and_limits() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path();
        let (_, mut config, _) = e2b_fixture(path, "controlled-coding")?;
        config.python_executable = std::env::var("XGOVERNOR_TEST_PYTHON")
            .unwrap_or_else(|_| "python3".into())
            .into();
        config.prompt_profiles = serde_json::from_value(json!({"fast":{"directory":path}}))?;
        let file = path.join("prompt_solver_init.txt");
        fs::write(&file, "private")?;
        let run = |text: &str, fields: Value| {
            command::Command::parse(text, false)?
                .with_fields(fields.as_object().unwrap().clone())?
                .request(&config, None)
        };
        let cli = run("improve --preset Custom --prompt-profile=fast", json!({}))?.0;
        let meta = &cli.config.algorithm.parameters["prompt_profile"];
        assert_eq!(meta["roles"], json!(["solver-init"]));
        for fields in [
            json!({"prompt_profile":"fast"}),
            json!({"algorithm_parameters":{"prompt_profile":"fast"}}),
        ] {
            assert_eq!(
                run("improve", fields.clone())?
                    .0
                    .config
                    .algorithm
                    .parameters["prompt_profile"],
                *meta
            );
            assert!(run("improve --prompt-profile fast", fields.clone()).is_err());
            assert!(run("improve --mode generic", fields.clone()).is_err());
            assert!(run("improve --algorithm other", fields).is_err());
        }
        assert!(run("improve", json!({"prompt_profile":{"name":"fast"}})).is_err());
        let selected = &config.prompt_profiles["fast"];
        fs::write(&file, vec![b'a'; 65537])?;
        assert!(selected.snapshot("fast").is_err());
        for role in ["solver_init", "solver_step", "author_init", "author_step"] {
            fs::write(path.join(format!("prompt_{role}.txt")), vec![b'a'; 65536])?;
        }
        selected.snapshot("fast").unwrap();
        fs::write(path.join("turn_solver_init.txt"), "x")?;
        assert!(selected.snapshot("fast").is_err());
        fs::remove_file(&file)?;
        std::os::unix::fs::symlink("turn_solver_init.txt", &file)?;
        assert!(selected.snapshot("fast").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn profile_is_bound_to_confirmation_and_private_run_file() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir()?;
        let path = temp.path();
        let (service, mut config, base) = e2b_fixture(path, "controlled-coding")?;
        config.python_executable = std::env::var("XGOVERNOR_TEST_PYTHON")
            .unwrap_or_else(|_| "python3".into())
            .into();
        config.prompt_profiles = serde_json::from_value(json!({"fast":{"directory":path}}))?;
        let file = path.join("turn_solver_step.txt");
        fs::write(&file, "private-first {{feedback}}")?;
        let normalized = || {
            let mut raw = serde_json::to_value(&base).unwrap();
            raw["prompt_profile"] = json!("fast");
            normalize_start_request(raw, None, None, Some(&config))
        };
        let original = normalized()?;
        let receipt = command::confirmation(&original, None, None);
        let token = receipt["confirm_token"].as_str().unwrap();
        let enabled = command::confirmation(&original, None, Some(99));
        assert_eq!(enabled["candidate_archive_max_bytes"], 99);
        assert!(command::verify(&original, token, false, Some(99)).is_err());
        let consent = enabled["confirm_token"].as_str().unwrap();
        command::verify(&original, consent, false, Some(99))?;
        assert!(command::verify(&original, consent, false, Some(100)).is_err());
        assert!(!receipt.to_string().contains("private-first"));
        assert_eq!(
            receipt["parameters"]["prompt_profile"]["turns"],
            json!(["solver-step"])
        );
        fs::write(&file, "private-next {{feedback}}")?;
        let changed = normalized()?;
        assert!(command::verify(&changed, token, false, None).is_err());
        let manager = admitted_service_on_path(&service, &config, &changed, Some(path.as_os_str()))
            .await?
            .manager;
        assert!(manager.start_run(original).is_err());
        let id = manager.start_run(changed)?.run_id;
        let dir = manager.run_directory(&id)?;
        fs::write(&file, "later")?;
        let snapshot = dir.join("prompt-profile.json");
        assert_eq!(snapshot.metadata()?.permissions().mode() & 0o777, 0o600);
        assert!(fs::read_to_string(snapshot)?.contains("private-next"));
        assert!(!fs::read_to_string(dir.join("config.json"))?.contains("private-next"));
        assert!(!serde_json::to_string(&manager.request(&id)?)?.contains("private-next"));
        assert!(normalized().is_err());
        Ok(())
    }

    fn e2b_fixture(path: &Path, mode: &str) -> Result<(Service, Configuration, StartRequest)> {
        let executable = path.join("xiaoo");
        fs::write(&executable, ACP_PROBE.replace("MODE", mode))?;
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700))?;
        fs::create_dir_all(path.join("algorithms/mcts"))?;
        fs::write(path.join("algorithms/mcts/__main__.py"), "")?;
        let runs = path.join("runs");
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir": runs, "algorithms_dir": path.join("algorithms"), "agent":"xiaoo",
            "backends": [{"kind":"e2b","driver":"own","e2b":{
                "api_url":"https://api.example.invalid","domain":"example.invalid","envd_scheme":"https",
                "credential_ref":"env:NOT_NEEDED","timeout_secs":60
            }}]
        }))?;
        let service = Service {
            manager: RunManager::open(&runs, vec![])?,
            configuration: path.join("config.json"),
            executable: path.join("xg-go"),
        };
        let request: StartRequest = serde_json::from_value(json!({
            "start_key":"selected-solver","goal":"repair","content":"",
            "code_source":{"kind":"snapshot","state_id":"root"},
            "config":{"network_policy":"offline",
                "backend":{"selection":"auto"},"requirements":{"capabilities":[],
                    "isolation":"none","joint_snapshots":false,"independent_branches":false},
                "algorithm":{"namespace":"mcts","version":"1","schema":"urn:xgovernor:mcts:run-config:1","parameters":{}}},
            "approval":{}
        }))?;
        Ok((service, config, request))
    }

    fn generic_request(config: &Configuration, options: Value) -> Result<StartRequest> {
        Ok(normalize_start_request(
            json!({
                "start_key":"docker-test", "goal":"verify workspace", "content":"",
                "code_source":{"kind":"task","task":"generic","reference":"fixture"},
                "config":options, "approval":{}
            }),
            None,
            None,
            Some(config),
        )?)
    }

    #[test]
    fn generic_defaults_follow_selected_backend_without_relaxing_explicit_requirements(
    ) -> Result<()> {
        use orchestration_contract::execution::Isolation;
        let root = tempfile::tempdir()?;
        let (_, mut config, _) = e2b_fixture(root.path(), "controlled-coding")?;
        config.backends.push(serde_json::from_value(json!({
            "kind":"docker","driver":"own","docker":{"image":"host-image"}
        }))?);
        let explicit = json!({"backend":{"selection":"explicit","backend":"docker"}});
        assert_eq!(
            generic_request(&config, json!({}))?
                .config
                .requirements
                .isolation,
            Isolation::Sandbox
        );
        assert_eq!(
            generic_request(&config, explicit)?
                .config
                .requirements
                .isolation,
            Isolation::Container
        );
        config.backends.retain(|b| b.kind == BackendKind::Docker);
        assert_eq!(
            generic_request(&config, json!({}))?
                .config
                .requirements
                .isolation,
            Isolation::Container
        );
        let strict = json!({"requirements":crate::config::task_requirements(Isolation::Sandbox)});
        assert_eq!(
            generic_request(&config, strict)?
                .config
                .requirements
                .isolation,
            Isolation::Sandbox
        );
        Ok(())
    }

    fn install_session_fixture(path: &Path) -> Result<()> {
        // The normal admission probe exits after initialize. Keep the fixture
        // alive for creation and export of the root session and its fork.
        let solver = ACP_PROBE.replace("MODE", "controlled-coding").replace(
            "assert not sys.stdin.readline()",
            r#"for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method in ("session/new", "_org.openeuler.xiaoo/session/import"):
        result = {"sessionId": "fixture"}
    elif method == "_org.openeuler.xiaoo/session/export":
        result = {"state": {}}
    else:
        raise AssertionError(method)
    print(json.dumps({"jsonrpc":"2.0", "id":request["id"], "result":result}), flush=True)"#,
        );
        fs::write(path.join("xiaoo"), solver)?;
        Ok(())
    }

    #[tokio::test]
    // XGOVERNOR_DOCKER_IMAGE must have Python 3.11+, Git and a repository at
    // /testbed. XG_TEST_COMMIT must contain readme.txt with one line: Docker generic.
    // For source builds set XGOVERNOR_DOCKER_BOOTSTRAP_DIR to the absolute
    // platform/sandbox/src/docker/image directory.
    #[ignore = "requires Docker and an offline Git fixture (XGOVERNOR_DOCKER_IMAGE, XG_TEST_COMMIT)"]
    async fn docker_admits_generic_task_reference() -> Result<()> {
        use orchestration_contract::execution::{
            ForkRequest, Isolation, MutationContext, PrepareRootRequest, ReclaimRunRequest,
            RenewRunLeaseRequest,
        };
        let temp = tempfile::tempdir()?;
        let path = temp.path();
        let (service, mut config, _) = e2b_fixture(path, "controlled-coding")?;
        install_session_fixture(path)?;
        let image = std::env::var("XGOVERNOR_DOCKER_IMAGE")?;
        config.backends = vec![serde_json::from_value(json!({
            "kind":"docker","driver":"own",
            "docker":{"image":image,"tool_user":"1000:1001","cpus":1,"memory_mb":768,"pids":96}
        }))?];
        config.tasks = serde_json::from_value(json!({"generic":{
            "image":"must-not-override-docker","working_directory":"/testbed",
            "default_network_policy":"offline","instances":{"fixture":{
                "repository":"https://example.invalid/fixture.git","commit":std::env::var("XG_TEST_COMMIT")?
            }}
        }}))?;
        let (request, _) = command::Command::words(
            ["--task", "generic", "--ref", "fixture", "verify workspace"]
                .into_iter()
                .map(String::from)
                .collect(),
            true,
        )?
        .request(&config, None)?;
        assert_eq!(request.config.requirements.isolation, Isolation::Container);
        let manager = admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
            .await?
            .manager;
        let strict = generic_request(
            &config,
            json!({"requirements":crate::config::task_requirements(Isolation::Sandbox)}),
        )?;
        assert_eq!(
            manager.start_run(strict).unwrap_err().code,
            RunErrorCode::CapabilityMismatch
        );
        let root = config.root_description(&request)?;
        assert_eq!(root.environment, EnvironmentRef::Image(image));
        let id = manager.start_run(request.clone())?.run_id;
        manager.claim(&id)?;
        let backend = open_run_backend(
            &manager,
            &config,
            &id,
            Some(BackendKind::Docker),
            &request,
            true,
            None,
        )
        .await?;
        let context = |key: &str| MutationContext {
            call: CallContext {
                run_id: id.clone(),
                plugin_id: request.config.algorithm.namespace.clone(),
                timeout_ms: Some(60000),
            },
            idempotency_key: key.into(),
        };
        let result: Result<()> = async {
            backend
                .renew_run_lease(RenewRunLeaseRequest {
                    context: context("lease"),
                    ttl_ms: 180000,
                })
                .await?;
            let snapshot = backend
                .prepare_root(PrepareRootRequest {
                    context: context("prepare"),
                    root,
                })
                .await?;
            let branch = backend
                .fork(ForkRequest {
                    context: context("fork"),
                    parent_state_id: snapshot.state_id,
                    network_policy: request.config.network_policy,
                    inherit_history: false,
                })
                .await?;
            use orchestration_contract::execution::{ExecRequest, JobState};
            let job = backend
                .exec(ExecRequest {
                    context: context("identity"),
                    branch_id: branch.branch_id,
                    cwd: "/testbed".into(),
                    argv: vec![
                        "python3".into(),
                        "-c".into(),
                        r#"import os
from pathlib import Path
assert (os.getuid(), os.getgid()) == (1000, 1001)
assert not Path('.git').exists()
assert Path('readme.txt').read_text() == 'Docker generic\n'
cg = Path('/sys/fs/cgroup')
if (cg / 'cgroup.controllers').exists():
    assert int((cg / 'memory.max').read_text()) == 768 * 1024 * 1024
    assert int((cg / 'pids.max').read_text()) == 96
    quota, period = (cg / 'cpu.max').read_text().split()
    assert int(quota) == int(period)
"#
                        .into(),
                    ],
                })
                .await?;
            let state = backend.wait_job(context("wait").call, &job.job_id).await?;
            if !matches!(&state,JobState::Completed(done) if done.exit_code == Some(0)) {
                return Err(format!("Docker fixture command failed: {state:?}").into());
            }
            Ok(())
        }
        .await;
        let cleanup = backend
            .reclaim_run(ReclaimRunRequest {
                context: context("cleanup"),
            })
            .await;
        result?;
        let cleanup = cleanup?;
        assert_eq!(
            cleanup.status,
            orchestration_contract::execution::ReclaimStatus::Complete
        );
        assert!(cleanup.remaining.is_empty(), "{cleanup:?}");
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn worktree_policy_is_pinned_and_recovery_skips_preflight() -> Result<()> {
        worktree_recovery(
            false,
            "entry::tests::worktree_policy_is_pinned_and_recovery_skips_preflight",
        )
        .await
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "requires bubblewrap and Linux namespaces"]
    async fn bwrap_default_admission_and_recovery() -> Result<()> {
        worktree_recovery(true, "entry::tests::bwrap_default_admission_and_recovery").await
    }

    #[cfg(target_os = "linux")]
    async fn worktree_recovery(isolated: bool, test_name: &str) -> Result<()> {
        use orchestration_contract::execution::{
            MutationContext, NetworkPolicy, PrepareRootRequest, RenewRunLeaseRequest,
        };
        use platform_contracts_sandbox::ProviderKind;
        use platform_sandbox::SqliteProviderInstanceLedger;
        let root = tempfile::tempdir()?;
        // Exercise deployment path resolution without reserving capacity in the user's ledger.
        if std::env::var_os("XG_TEST_WORKTREE_RECOVERY").is_none() {
            let status = std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", "--include-ignored", "--nocapture", test_name])
                .env("XG_TEST_WORKTREE_RECOVERY", "1")
                .env("XGOVERNOR_DATA_DIR", root.path())
                .status()?;
            assert!(status.success());
            assert!(root.path().join("xgovernor.db").is_file());
            return Ok(());
        }
        let deployment = PathBuf::from(std::env::var_os("XGOVERNOR_DATA_DIR").unwrap());
        let path = root.path();
        let (mut service, mut config, mut request) = e2b_fixture(path, "controlled-coding")?;
        install_session_fixture(path)?;
        let repo = path.join("repo");
        fs::create_dir(&repo)?;
        for args in [
            vec!["init", "-q"],
            vec![
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "-qm",
                "base",
            ],
        ] {
            assert!(std::process::Command::new("git")
                .current_dir(&repo)
                .args(args)
                .status()?
                .success());
        }
        let input = path.join("patches");
        let alias = path.join("current");
        fs::create_dir(&input)?;
        std::os::unix::fs::symlink(&input, &alias)?;
        let default =
            json!({"kind":"worktree","driver":"own", "worktree":{"read_only_paths":[alias]}});
        let none = json!({"kind":"worktree","driver":"own","worktree":{"isolation":"none"}});
        config.backends = vec![serde_json::from_value(if isolated {
            default.clone()
        } else {
            none.clone()
        })?];
        service.manager = service.manager.with_configuration(&config);
        request.code_source = CodeSource::LocalRepository { path: repo };
        request.config.backend = BackendSelection::Explicit(BackendKind::Worktree);
        request.config.network_policy = NetworkPolicy::AllowInternet;
        let manager = admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
            .await?
            .manager;
        let accepted = manager.start_repository(request.clone(), &[], true)?;
        let id = &accepted.run_id;
        let kind = Some(BackendKind::Worktree);
        let mut changed = config.clone();
        changed.backends[0] =
            serde_json::from_value(if isolated { none } else { default.clone() })?;
        let error = open_run_backend(&manager, &changed, id, kind, &request, true, None)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("isolation changed"));
        assert_eq!(
            receipt(&service.manager, accepted.clone())?
                .get("warning")
                .is_none(),
            isolated
        );
        if isolated {
            let state: Value =
                serde_json::from_slice(&fs::read(manager.run_directory(id)?.join("state.json"))?)?;
            assert_eq!(
                state["worktree_read_only_paths"],
                json!([input.canonicalize()?])
            );
            fs::remove_file(&alias)?;
            std::os::unix::fs::symlink(path.join("algorithms"), &alias)?;
            let drift = open_run_backend(&manager, &config, id, kind, &request, true, None)
                .await
                .err()
                .unwrap();
            assert!(drift.to_string().contains("isolation changed"));
            fs::remove_file(&alias)?;
            std::os::unix::fs::symlink(&input, &alias)?;
        }
        let backend = open_run_backend(&manager, &config, id, kind, &request, true, None).await?;
        let context = |key: &str| MutationContext {
            call: CallContext {
                run_id: id.clone(),
                plugin_id: request.config.algorithm.namespace.clone(),
                timeout_ms: None,
            },
            idempotency_key: key.into(),
        };
        backend
            .renew_run_lease(RenewRunLeaseRequest {
                context: context("lease"),
                ttl_ms: 60_000,
            })
            .await?;
        let snapshot = backend
            .prepare_root(PrepareRootRequest {
                context: context("root"),
                root: worktree_root(worktree_path(&request).unwrap(), &request)?,
            })
            .await?;
        backend
            .fork(
                request
                    .config
                    .fork_request(context("fork"), snapshot.state_id, false),
            )
            .await?;
        drop(backend);
        let dir = manager.run_directory(id)?;
        let ledger = SqliteProviderInstanceLedger::open_with_deployment_quota(
            &dir.join("platform.sqlite"),
            &deployment.join("xgovernor.db"),
            id,
        )?;
        let reservations = || ledger.run_capacity_reservations(ProviderKind("worktree".into()));
        assert!(!reservations().await?.is_empty());
        let job = json!({"branch":"branch","agent":true,"turn_id":"turn",
            "state":{"status":"completed","output":"","usage":{"total_tokens":37},"truncated":false}});
        let db = rusqlite::Connection::open(dir.join("backend.sqlite"))?;
        db.execute(
            "UPDATE own_objects SET body=json_set(body,'$.expires_at','2000-01-01T00:00:00Z')
             WHERE kind='lease' AND id='run'",
            [],
        )?;
        db.execute(
            "INSERT INTO own_objects (kind,id,body) VALUES ('job','done',?1)",
            [job.to_string()],
        )?;
        fs::write(dir.join("execution.json"), json!({
            "states":[], "branches":[], "jobs":{"done":false}, "turn_jobs":["done"], "operations":{}
        }).to_string())?;
        manager.worker_exited(id)?;
        // A protected input inside the system mount makes every new probe fail.
        config.backends[0] = serde_json::from_value(default)?;
        config.workspace_approval_key_ref = Some("file:/bin/sh".into());
        let rejected =
            admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
                .await
                .err()
                .unwrap();
        assert!(public_error(rejected).contains("protected worktree mount"));
        config.workspace_approval_key_ref = None;
        fs::remove_dir(input)?;
        let rejected =
            admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
                .await
                .err()
                .unwrap();
        assert!(public_error(rejected).contains("read_only_paths"));
        assert_eq!(reconcile_usage(&manager, &config, id).await?.tokens, 37);
        let result = reap(&config).await?;
        assert_eq!(
            result["runs"][0]["cleanup"]["status"], "complete",
            "{result}"
        );
        assert!(reservations().await?.is_empty());
        assert!(!dir.join("quota.sqlite").exists());
        assert!(!dir.join("worktree/repository").exists());
        assert_eq!(reconcile_usage(&manager, &config, id).await?.tokens, 37);
        Ok(())
    }

    #[tokio::test]
    async fn generic_task_admission_depends_on_selected_backend() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path();
        let (service, mut config, mut request) = e2b_fixture(path, "controlled-text")?;
        request.code_source = CodeSource::Task {
            task: "generic".into(),
            reference: "fixture".into(),
        };
        config.backends.push(serde_json::from_value(json!({
            "kind":"worktree","driver":"own","worktree":{"isolation":"none"}
        }))?);
        config.backends.push(serde_json::from_value(json!({
            "kind":"docker","driver":"own","docker":{"image":"fixture"}
        }))?);
        for kind in [BackendKind::E2b, BackendKind::Worktree] {
            request.config.backend = BackendSelection::Explicit(kind);
            let error =
                admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
                    .await
                    .err()
                    .unwrap();
            assert!(error
                .to_string()
                .contains("start a generic task with --repo"));
        }
        config
            .backends
            .retain(|backend| backend.kind == BackendKind::Docker);
        // The unsupported solver must be reached without requiring a Docker daemon.
        for selection in [
            BackendSelection::Auto,
            BackendSelection::Explicit(BackendKind::Docker),
        ] {
            request.config.backend = selection;
            let error =
                admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
                    .await
                    .err()
                    .unwrap();
            assert!(error
                .to_string()
                .contains("The installed xiaoO version is not supported"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn reap_updates_cleanup_without_repeating_the_failed_terminal() -> Result<()> {
        use orchestration_contract::execution::{MutationContext, ReclaimRunRequest};

        let root = tempfile::tempdir()?;
        let path = root.path();
        let (service, config, request) = e2b_fixture(path, "controlled-coding")?;
        let manager = admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
            .await?
            .manager;
        let id = manager.start_run(request.clone())?.run_id;
        manager.claim(&id)?;
        let kind = Some(BackendKind::E2b);
        let backend = open_run_backend(&manager, &config, &id, kind, &request, false, None).await?;
        backend
            .reclaim_run(ReclaimRunRequest {
                context: MutationContext {
                    call: CallContext {
                        run_id: id.clone(),
                        plugin_id: request.config.algorithm.namespace,
                        timeout_ms: None,
                    },
                    idempotency_key: "cleanup".into(),
                },
            })
            .await?;
        drop(backend);
        manager.finish(&id, RunStatus::Failed, CleanupStatus::Unknown, None)?;
        let query = ResultRequest { run_id: id.clone() };
        let mut expected = manager.result_run(query.clone())?;
        expected.run.cleanup = CleanupStatus::Complete;
        let directory = manager.run_directory(&id)?;
        for _ in 0..2 {
            let report = reap(&config).await?;
            let reader = RunManager::open_read_only(&config.runs_dir)?;
            assert_eq!(reader.result_run(query.clone())?, expected);
            let page = reader.status_run(StatusRequest {
                run_id: id.clone(),
                after_sequence: expected.next_sequence,
                limit: 1,
            })?;
            assert_eq!(page.run, expected.run);
            let state = crate::export::read_optional_json(&directory.join("state.json"))?.unwrap();
            let receipt =
                crate::export::read_optional_json(&directory.join("cleanup.json"))?.unwrap();
            assert_eq!(state["cleanup"], json!(expected.run.cleanup));
            assert_eq!(receipt["status"], state["cleanup"]);
            assert_eq!(receipt, report["runs"][0]["cleanup"]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn admission_records_the_solver_used_after_configuration_changes() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path();
        let executable = path.join("xiaoo");
        let (service, mut config, request) = e2b_fixture(path, "controlled-text")?;
        let rejected =
            admitted_service_on_path(&service, &config, &request, Some(path.as_os_str()))
                .await
                .err()
                .unwrap();
        assert!(rejected
            .to_string()
            .contains("The installed xiaoO version is not supported by xg-go."));
        assert!(service.manager.find_start(&request.start_key)?.is_none());

        fs::write(&executable, ACP_PROBE.replace("MODE", "controlled-coding"))?;
        let admitted =
            admitted_service_on_path(&service, &config, &request, Some(path.as_os_str())).await?;
        let run_id = admitted.manager.start_run(request.clone())?.run_id;
        let identity = admitted.manager.solver_identity(&run_id)?.unwrap();
        assert_eq!(identity.kind, SolverAgentKind::Xiaoo);
        assert_eq!(identity.executable, executable);
        assert!(identity.version.is_none() && identity.build_commit.is_none());

        assert_eq!(
            admitted.manager.solver_agent(&run_id)?,
            Some(SolverAgentKind::Xiaoo)
        );
        config.agent = Some(SolverAgentKind::Opencode);
        fs::write(&executable, ACP_PROBE.replace("MODE", "controlled-text"))?;
        let retry = start(&service, &config, request.clone(), None).await?;
        assert_eq!(retry["run_id"], run_id);
        assert_eq!(retry["status"], "accepted");
        // Recovery can inspect and reap without starting the recorded executable.
        open_run_backend(
            &admitted.manager,
            &config,
            &run_id,
            Some(BackendKind::E2b),
            &request,
            false,
            None,
        )
        .await?;
        run_worker(&admitted.manager, &config, &run_id).await?;
        let response = admitted.manager.result_run(ResultRequest {
            run_id: run_id.clone(),
        })?;
        assert_eq!(response.run.status, RunStatus::Failed);
        assert_eq!(response.run.cleanup, CleanupStatus::Complete);
        assert!(response
            .failure
            .unwrap()
            .message
            .contains("The installed xiaoO version is not supported by xg-go."));
        assert!(!admitted
            .manager
            .run_directory(&run_id)?
            .join("execution.json")
            .exists());
        Ok(())
    }
}
