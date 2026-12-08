//! Recovery of run-owned resources by an independent host process.
use super::*;
use host::LeaseRecord;
use platform_contracts_sandbox::ProviderKind;
use platform_sandbox::{
    e2b::E2bProvider, quota::InstanceManagerConfig, worktree::WorktreeProvider,
    SqliteProviderInstanceLedger,
};
use serde_json::Value;
use std::{
    fs::{File, OpenOptions},
    io,
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
};

/// The worker and external reaper serialize on the same run-local file.
pub struct RunLock(File);

impl Drop for RunLock {
    fn drop(&mut self) {
        // A concurrent fork can inherit this description until exec closes
        // its descriptor. Release the lock when the guarded operation ends.
        // SAFETY: the descriptor belongs to this guard and is still open.
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

pub fn lock_run(directory: &Path) -> io::Result<Option<RunLock>> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(directory.join("execution.lock"))?;
    // SAFETY: the file descriptor remains open for the lifetime of the guard.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(Some(RunLock(file)));
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::WouldBlock {
        return Ok(None);
    }
    Err(error)
}

#[derive(Deserialize)]
struct Admission {
    run: String,
    plugin: String,
    owner: String,
    grants: BTreeSet<Capability>,
    network_policy: NetworkPolicy,
    execution_version: Option<u32>,
    environment: Option<String>,
    worktree: Option<WorktreeAdmission>,
}

#[derive(Deserialize)]
struct WorktreeAdmission {
    repository: String,
}

impl OwnBackend {
    /// Recover the private resources of an interrupted or reclaiming local run.
    pub async fn reap_local_run(
        directory: &Path,
        run_id: &str,
        owner: &str,
        runtime: Arc<dyn AgentRuntime>,
    ) -> BackendResult<Option<RunReclaimed>> {
        if !directory.join("worktree").try_exists().map_err(internal)? {
            return Ok(None);
        }
        let Some(lock) = lock_run(directory).map_err(internal)? else {
            return Ok(None);
        };
        let path = directory.join("backend.sqlite");
        match path.symlink_metadata() {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Err(internal("worktree run ledger must be a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(internal(
                    "worktree run ledger is missing. Verify ownership before manual cleanup.",
                ))
            }
            Err(error) => return Err(internal(error)),
        }
        let store = store::Store::open_existing(&path)?;
        let admission = store
            .get::<Admission>("admission", "run")?
            .filter(|admission| {
                admission.run == run_id
                    && admission.owner == owner
                    && admission.execution_version == Some(1)
                    && admission.environment.as_deref() == Some("worktree")
            })
            .ok_or_else(|| internal("worktree run ownership could not be verified"))?;
        let lease = store
            .get::<LeaseRecord>("lease", "run")?
            .ok_or_else(|| internal("worktree run lease could not be verified"))?;
        let expiry = chrono::DateTime::parse_from_rfc3339(&lease.expires_at).map_err(internal)?;
        if !lease.reclaiming && expiry > chrono::Utc::now() {
            return Ok(None);
        }
        let repository = admission
            .worktree
            .ok_or_else(|| internal("worktree repository identity is missing"))?
            .repository;
        let provider =
            Arc::new(WorktreeProvider::open_for_recovery(directory, owner).map_err(internal)?);
        let ledger_path = directory.join("platform.sqlite");
        if !ledger_path.symlink_metadata().map_err(internal)?.is_file() {
            return Err(internal("provider ledger must be a regular file"));
        }
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            Arc::new(
                SqliteProviderInstanceLedger::open_with_deployment_quota(
                    &ledger_path,
                    &directory.join("quota.sqlite"),
                    run_id,
                )
                .map_err(internal)?,
            ),
            ProviderKind("worktree".into()),
            InstanceManagerConfig::new(1),
        ));
        let backend = Self::open_for_environment(
            &path,
            runtime,
            manager,
            serde_json::json!({}),
            owner.into(),
            CallContext {
                plugin_id: admission.plugin,
                run_id: admission.run,
                timeout_ms: None,
            },
            admission.grants,
            admission.network_policy,
            None,
            Default::default(),
            Environment::Worktree,
            None,
            Some(WorktreeSource {
                provider: provider.clone(),
                repository,
                _execution_lock: lock,
            }),
        )?;
        if !provider.has_repository().map_err(internal)?
            && backend.remaining_resources().await?.is_empty()
        {
            return Ok(None);
        }
        backend
            .reclaim_resources(Duration::ZERO, true, &[])
            .await
            .map(Some)
    }

    /// Keep trusted connection settings and the credential reference available
    /// for recovery. Call under the worker lock before leasing the run.
    pub fn record_recovery_connection(&self, descriptor: &Value) -> BackendResult<()> {
        match self.0.store.get::<Value>("recovery", "connection")? {
            Some(existing) if existing != *descriptor => Err(error(
                ErrorCode::CapabilityDenied,
                "E2B recovery connection differs from the original run",
            )),
            Some(_) => Ok(()),
            None => self.0.store.insert("recovery", "connection", descriptor),
        }
    }

    /// Inspect the durable lease under the worker lock and settle this run's
    /// provider resources and deployment reservations if it is eligible.
    pub async fn reap_expired_e2b(
        directory: &Path,
        deployment_db: &Path,
        run_id: &str,
        owner: &str,
        descriptor: &Value,
        provider: Arc<E2bProvider>,
        runtime: Arc<dyn AgentRuntime>,
    ) -> BackendResult<Option<RunReclaimed>> {
        let path = directory.join("backend.sqlite");
        match path.symlink_metadata() {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Err(internal("run ledger must be a regular file")),
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(internal(err)),
        }
        let Some(_lock) = lock_run(directory).map_err(internal)? else {
            return Ok(None);
        };
        let store = store::Store::open_existing(&path)?;
        let Some(admission) = store.get::<Admission>("admission", "run")? else {
            return Ok(None);
        };
        if admission.environment.is_some()
            || admission.execution_version != Some(1)
            || admission.run != run_id
            || admission.owner != owner
        {
            return Ok(None);
        }
        let Some(lease) = store.get::<LeaseRecord>("lease", "run")? else {
            // Lease creation precedes all admission to provider resources.
            return Ok(None);
        };
        let expiry = chrono::DateTime::parse_from_rfc3339(&lease.expires_at).map_err(internal)?;
        if !lease.reclaiming && expiry > chrono::Utc::now() {
            return Ok(None);
        }
        if store
            .get::<Value>("recovery", "connection")?
            .is_some_and(|saved| saved != *descriptor)
        {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "E2B recovery connection differs from the original run",
            ));
        }
        let private_ledger = directory.join("platform.sqlite");
        if !private_ledger
            .symlink_metadata()
            .map_err(internal)?
            .is_file()
        {
            return Err(internal("provider ledger must be a regular file"));
        }
        let ledger = Arc::new(
            SqliteProviderInstanceLedger::open_with_deployment_quota(
                &private_ledger,
                deployment_db,
                run_id,
            )
            .map_err(internal)?,
        );
        let kind = ProviderKind("e2b".into());
        let (reservations, mut unverified) = ledger
            .scan_run_capacity_reservations(kind.clone())
            .await
            .map_err(internal)?;
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            ledger,
            kind,
            InstanceManagerConfig::new(1),
        ));
        let backend = Self::open_for_environment(
            &path,
            runtime,
            manager,
            Value::Null,
            owner.into(),
            CallContext {
                plugin_id: admission.plugin,
                run_id: admission.run,
                timeout_ms: Some(1_000),
            },
            admission.grants,
            admission.network_policy,
            None,
            Default::default(),
            Environment::E2b,
            None,
            None,
        )?;
        for row in reservations {
            if row.owner_ref != owner || Uuid::parse_str(&row.runtime_id).is_err() {
                eprintln!(
                    "retained unverified capacity reservation for {:?}",
                    row.runtime_id
                );
                unverified.push(row.runtime_id);
            } else if let Err(error) =
                backend.recover_reservation(&row.runtime_id, row.created_at_ms)
            {
                eprintln!(
                    "retained capacity reservation {:?}: {error}",
                    row.runtime_id
                );
                unverified.push(row.runtime_id);
            }
        }
        // Make one pass. An inconclusive provider result remains in the
        // journals, without delaying the other runs in the timer batch.
        backend
            .reclaim_resources(Duration::ZERO, true, &unverified)
            .await
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestration_contract::run::{BackendKind, CleanupStatus, ResultRequest, RunStatus};
    use orchestration_run_manager::{
        config::{BackendRegistration, Configuration},
        worker, RunManager,
    };
    use platform_contracts_agent::{
        RuntimeStateSnapshot, RuntimeWorkspace, RuntimeWorkspaceAccess,
    };
    use platform_contracts_sandbox::{
        BackendId, ProviderInstance, ProviderInstanceId, ProviderLifecycleState, ProviderSnapshotId,
    };
    use platform_sandbox::ProviderInstanceLedger;
    use serde_json::json;
    use std::{fs, path::PathBuf};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn releasing_run_lock_does_not_wait_for_inherited_descriptor() {
        let root = Scratch(std::env::temp_dir().join(id()));
        fs::create_dir(&root.0).unwrap();
        let guard = lock_run(&root.0).unwrap().unwrap();
        let inherited = guard.0.try_clone().unwrap();
        assert!(lock_run(&root.0).unwrap().is_none());
        drop(guard);
        let next = lock_run(&root.0).unwrap().unwrap();
        drop(inherited);
        assert!(lock_run(&root.0).unwrap().is_none());
        drop(next);
    }

    #[tokio::test]
    async fn interrupted_root_creation_reclaims_only_after_provider_confirmation() {
        let root = Scratch(std::env::temp_dir().join(id()));
        fs::create_dir(&root.0).unwrap();
        for scenario in ["created", "found_on_reclaim", "absent", "query_failed"] {
            let run_root = root.0.join(scenario);
            let config: Configuration = serde_json::from_value(json!({
                "runs_dir": run_root, "algorithms_dir": root.0, "models": {},
                "tasks": {"swe_bench": {
                    "image": "fixture-image", "working_directory": "/testbed",
                    "default_network_policy": "offline",
                    "instances": {"example": {
                        "repository": "https://example.invalid/repo", "commit": "a".repeat(40),
                    }},
                }},
            }))
            .unwrap();
            let runs = RunManager::open(
                run_root,
                vec![BackendRegistration {
                    kind: BackendKind::E2b,
                    capabilities: BackendCapabilities {
                        capabilities: BTreeSet::new(),
                        network_policies: [NetworkPolicy::Offline].into(),
                        isolation: Isolation::None,
                        joint_snapshots: false,
                        independent_branches: false,
                        can_reset_history: false,
                    },
                }],
            )
            .unwrap();
            let run = runs
                .start_run(serde_json::from_value(json!({
                    "start_key": scenario, "goal": "repair", "content": "",
                    "code_source": {"kind": "task", "task": "swe_bench", "reference": "example"},
                    "config": {
                        "network_policy": "offline", "backend": {"selection": "auto"},
                        "requirements": {"capabilities": [], "isolation": "none",
                            "joint_snapshots": false, "independent_branches": false},
                        "algorithm": {"namespace": "test", "version": "1", "schema": "v1", "parameters": {}},
                    },
                    "approval":{},
                })).unwrap())
                .unwrap()
                .run_id;
            let dir = runs.run_directory(&run).unwrap();
            let store_path = dir.join("backend.sqlite");
            let deployment = root.0.join("deployment.sqlite");
            let ledger = Arc::new(
                SqliteProviderInstanceLedger::open_with_deployment_quota(
                    &dir.join("platform.sqlite"),
                    &deployment,
                    &run,
                )
                .unwrap(),
            );
            let kind = ProviderKind("e2b".into());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let api_base = format!("http://{}", listener.local_addr().unwrap());
            let options =
                json!({"api_base": api_base, "api_key": "fixture-api-key", "timeout_secs": 3600});
            let descriptor = json!({"api_base": api_base});
            let provider = Arc::new(E2bProvider::new().with_cleanup_options(options.clone()));
            let runtime = crate::runtime::tests::provider_fixture_runtime(true);
            let backend = OwnBackend::open_for_environment(
                &store_path,
                runtime.clone(),
                Arc::new(InstanceManager::new(
                    provider.clone(),
                    provider.clone(),
                    ledger.clone(),
                    kind.clone(),
                    InstanceManagerConfig::new(1),
                )),
                options,
                "fixture-owner".into(),
                CallContext {
                    run_id: run.clone(),
                    plugin_id: "test".into(),
                    timeout_ms: Some(30_000),
                },
                [
                    Capability::PrepareRoot,
                    Capability::RenewRunLease,
                    Capability::ReclaimRun,
                ]
                .into(),
                NetworkPolicy::Offline,
                None,
                Default::default(),
                Environment::E2b,
                None,
                None,
            )
            .unwrap();
            backend.record_recovery_connection(&descriptor).unwrap();
            backend
                .register_image_template("fixture-image", "base")
                .unwrap();
            let backend = Arc::new(backend);

            let counts = Arc::new(Mutex::new([0; 5]));
            let observed = counts.clone();
            let mut server = tokio::spawn(async move {
                let mut inventory = json!([]);
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut socket = BufReader::new(socket);
                    let mut request = String::new();
                    socket.read_line(&mut request).await.unwrap();
                    let mut content_length = 0;
                    loop {
                        let mut header = String::new();
                        assert!(socket.read_line(&mut header).await.unwrap() > 0);
                        if header == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = header.split_once(':') {
                            if name.eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse().unwrap();
                            }
                        }
                    }
                    let mut body = vec![0; content_length];
                    socket.read_exact(&mut body).await.unwrap();
                    let (status, body) = if request.starts_with("POST /sandboxes ") {
                        observed.lock().unwrap()[0] += 1;
                        let body: Value = serde_json::from_slice(&body).unwrap();
                        assert_eq!(body["timeout"], 900);
                        let metadata = &body["metadata"];
                        assert_eq!(metadata["xgovernor_owner_ref"], "fixture-owner");
                        assert_eq!(metadata["xgovernor_backend_id"], "e2b");
                        let branch = metadata["xgovernor_create_request"]
                            .as_str()
                            .unwrap()
                            .strip_prefix("create:")
                            .unwrap();
                        assert!(Uuid::parse_str(branch).is_ok());
                        if matches!(scenario, "created" | "found_on_reclaim") {
                            inventory = json!([{
                                "sandboxID":"fixture-sandbox", "templateID":"base",
                                "state":"running", "metadata":metadata,
                            }]);
                        }
                        continue; // Close only after the complete POST has arrived.
                    } else if request.starts_with("GET /v2/sandboxes?") {
                        let mut counts = observed.lock().unwrap();
                        counts[1] += 1;
                        match (scenario, counts[1]) {
                            ("found_on_reclaim" | "absent" | "query_failed", 1) => {
                                ("200 OK", "[]".to_owned())
                            }
                            ("absent", 2) | ("query_failed", _) => {
                                ("503 Service Unavailable", "{}".to_owned())
                            }
                            _ => ("200 OK", inventory.to_string()),
                        }
                    } else if request.starts_with("GET /sandboxes/fixture-sandbox ") {
                        assert_eq!(scenario, "created");
                        observed.lock().unwrap()[3] += 1;
                        ("200 OK", json!({"state":"running"}).to_string())
                    } else if request.starts_with("POST /sandboxes/fixture-sandbox/timeout ") {
                        assert_eq!(scenario, "created");
                        observed.lock().unwrap()[4] += 1;
                        (
                            "400 Bad Request",
                            json!({"message":"fixture lease rejected"}).to_string(),
                        )
                    } else {
                        assert!(request.starts_with("DELETE /sandboxes/fixture-sandbox "));
                        observed.lock().unwrap()[2] += 1;
                        inventory = json!([]);
                        ("404 Not Found", String::new())
                    };
                    socket.write_all(format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    ).as_bytes()).await.unwrap();
                }
            });

            let lock = lock_run(&dir).unwrap().unwrap();
            tokio::select! {
                result = tokio::time::timeout(
                    Duration::from_secs(15),
                    worker::execute(&runs, &config, backend.clone(), &run),
                ) => {
                    result.unwrap_or_else(|error| {
                        panic!("{scenario}: request counts {:?}: {error}", counts.lock().unwrap())
                    }).unwrap();
                }
                failed = &mut server => panic!("{scenario}: provider fixture terminated: {failed:?}"),
            }
            drop(lock);
            let result = runs
                .result_run(ResultRequest {
                    run_id: run.clone(),
                })
                .unwrap();
            assert_eq!(result.run.status, RunStatus::Failed);
            let failure = result.failure.unwrap().message;
            let expected_failure = if scenario == "created" {
                "cannot set configured E2B sandbox lease"
            } else {
                "connection closed before message completed"
            };
            assert!(failure.contains(expected_failure), "{failure}");
            let original: String = rusqlite::Connection::open(&store_path)
                .unwrap()
                .query_row(
                    "SELECT result FROM own_mutations WHERE method = 'host.prepare_root'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(original.contains(expected_failure), "{original}");
            assert!(!failure.contains(&api_base) && !original.contains(&api_base));
            assert!(!failure.contains("fixture-api-key") && !original.contains("fixture-api-key"));

            let reap = || async {
                OwnBackend::reap_expired_e2b(
                    &dir,
                    &deployment,
                    &run,
                    "fixture-owner",
                    &descriptor,
                    provider.clone(),
                    runtime.clone(),
                )
                .await
                .unwrap()
                .unwrap()
            };
            let mut cleanup = reap().await;
            if scenario == "absent" {
                assert_eq!(cleanup.status, ReclaimStatus::Unknown);
                assert!(cleanup.message.contains("absence is not yet confirmed"));
                let store = store::Store::open_existing(&store_path).unwrap();
                let intents = store.list::<Value>("provision").unwrap();
                assert_eq!(intents.len(), 1);
                let (branch, intent) = &intents[0];
                assert!(
                    intent["request_finished_ms"].as_i64().unwrap()
                        >= intent["started_ms"].as_i64().unwrap()
                );
                // The old start-based rule would settle on the first pass.
                for (finished_ago, first_absence_ago, expected) in [
                    (115_000, 6_000, ReclaimStatus::Unknown),
                    (121_000, 1_000, ReclaimStatus::Unknown),
                    (121_000, 6_000, ReclaimStatus::Complete),
                ] {
                    store
                        .update("provision", branch, |intent: &mut Value| {
                            let now = chrono::Utc::now().timestamp_millis();
                            intent["started_ms"] = json!(now - 230_000);
                            intent["request_finished_ms"] = json!(now - finished_ago);
                            intent["absent_since_ms"] = json!(now - first_absence_ago);
                        })
                        .unwrap();
                    cleanup = reap().await;
                    assert_eq!(cleanup.status, expected, "{cleanup:?}");
                }
                let original =
                    serde_json::from_str::<Result<MutationResult, BackendError>>(&original)
                        .unwrap()
                        .unwrap_err();
                let BackendError::OutcomeUnknown { operation, .. } = &original else {
                    panic!("expected an unknown root result");
                };
                let request = PrepareRootRequest {
                    context: MutationContext {
                        call: CallContext {
                            run_id: run.clone(),
                            plugin_id: "test".into(),
                            timeout_ms: Some(1000),
                        },
                        idempotency_key: operation.idempotency_key.clone(),
                    },
                    root: config
                        .root_description(&runs.request(&run).unwrap())
                        .unwrap(),
                };
                assert_eq!(backend.prepare_root(request).await, Err(original));
            }
            let reservations = ledger.run_capacity_reservations(kind).await.unwrap();
            let counts = *counts.lock().unwrap();
            if scenario == "query_failed" {
                assert_eq!(result.run.cleanup, CleanupStatus::Unknown);
                assert_eq!(cleanup.status, ReclaimStatus::Unknown);
                assert!(cleanup.message.contains("503"), "{cleanup:?}");
                assert!(cleanup
                    .remaining
                    .iter()
                    .any(|item| item.kind == "operation"));
                assert_eq!(reservations.len(), 1);
                assert_eq!(counts, [1, 3, 0, 0, 0]);
            } else {
                assert_eq!(
                    result.run.cleanup,
                    if scenario == "absent" {
                        CleanupStatus::Unknown
                    } else {
                        CleanupStatus::Complete
                    }
                );
                assert_eq!(cleanup.status, ReclaimStatus::Complete);
                assert!(cleanup.remaining.is_empty() && cleanup.message.is_empty());
                assert!(reservations.is_empty());
                assert_eq!(
                    counts,
                    match scenario {
                        "created" => [1, 1, 1, 1, 1],
                        "found_on_reclaim" => [1, 2, 1, 0, 0],
                        _ => [1, 4, 0, 0, 0],
                    }
                );
            }
            server.abort();
        }
    }

    #[tokio::test]
    async fn unknown_release_reaps_only_with_confirmed_provider_cleanup() {
        let owner = "owner";
        for (scenario, expected) in [
            ("absent", ReclaimStatus::Complete),
            ("present", ReclaimStatus::Unknown),
            ("query_failed", ReclaimStatus::Unknown),
        ] {
            let dir = Scratch(std::env::temp_dir().join(id()));
            fs::create_dir(&dir.0).unwrap();
            let run = id();
            let branch = id();
            let store = store::Store::open(&dir.0.join("backend.sqlite")).unwrap();
            let admission = json!({
                "run":run, "plugin":"test", "owner":owner, "grants":[],
                "network_policy":"offline", "execution_version":1
            });
            store.put("admission", "run", &admission).unwrap();
            let lease = json!({"expires_at":"2000-01-01T00:00:00Z","reclaiming":true});
            store.put("lease", "run", &lease).unwrap();
            store
                .put(
                    "branch",
                    &branch,
                    &json!({"released":false,"output":"","root":false}),
                )
                .unwrap();
            let operation = OperationIdentity {
                run_id: run.clone(),
                method: "host.release".into(),
                idempotency_key: "release:one".into(),
            };
            let args = json!({"branch_id":branch});
            let original = Err(unknown(&operation));
            store
                .begin(&operation.method, &operation.idempotency_key, args.clone())
                .unwrap();
            store.finish(&operation, &original).unwrap();

            let deployment = dir.0.join("deployment.sqlite");
            let ledger = SqliteProviderInstanceLedger::open_with_deployment_quota(
                &dir.0.join("platform.sqlite"),
                &deployment,
                &run,
            )
            .unwrap();
            let kind = ProviderKind("e2b".into());
            let generation = ledger
                .reserve_capacity(&kind, &branch, owner, 3, None)
                .await
                .unwrap();
            let intent = json!({
                "kind":"create", "started_ms":0, "request_finished_ms":0,
                "absent_since_ms":0, "observed_generation":generation,
            });
            store.put("provision", &branch, &intent).unwrap();
            let inventory = json!([{
                "sandboxID":"sandbox","templateID":"base","state":"running",
                "metadata":{"xgovernor_backend_id":"e2b","xgovernor_owner_ref":owner,
                    "xgovernor_create_request":format!("create:{branch}")},
            }])
            .to_string();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let api_base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut socket = BufReader::new(socket);
                    let mut first = String::new();
                    socket.read_line(&mut first).await.unwrap();
                    let mut line = String::new();
                    while socket.read_line(&mut line).await.unwrap() > 0 && line != "\r\n" {
                        line.clear();
                    }
                    let (status, body) = if first.starts_with("GET /v2/sandboxes?") {
                        match scenario {
                            "present" => ("200 OK", inventory.as_str()),
                            "query_failed" => ("503 Service Unavailable", "{}"),
                            _ => ("200 OK", "[]"),
                        }
                    } else {
                        assert!(
                            scenario == "present"
                                && first.starts_with("DELETE /sandboxes/sandbox "),
                            "{first}"
                        );
                        ("409 Conflict", "{}")
                    };
                    socket
                        .get_mut()
                        .write_all(format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes())
                        .await
                        .unwrap();
                }
            });
            let provider = E2bProvider::new()
                .with_cleanup_options(json!({"api_base":api_base,"api_key":"fixture"}));
            let result = OwnBackend::reap_expired_e2b(
                &dir.0,
                &deployment,
                &run,
                owner,
                &json!({"api_base":api_base}),
                Arc::new(provider),
                crate::runtime::tests::provider_fixture_runtime(true),
            )
            .await
            .unwrap()
            .unwrap();
            server.abort();
            assert_eq!(result.status, expected, "{scenario}: {result:?}");
            assert_eq!(store.unresolved().unwrap().is_empty(), scenario == "absent");
            if scenario != "absent" {
                assert!(result
                    .message
                    .contains(if scenario == "present" { "409" } else { "503" }));
            }
            assert_eq!(
                store
                    .begin(&operation.method, &operation.idempotency_key, args)
                    .unwrap(),
                Some(original)
            );
            assert!(matches!(
                store.resolution(&operation).unwrap(),
                OperationResolution::Unknown
            ));
        }
    }

    #[tokio::test]
    async fn independent_reaper_settles_expired_capacity_and_preserves_unproven_ownership() {
        let root = std::env::temp_dir().join(id());
        std::fs::create_dir(&root).unwrap();
        let _scratch = Scratch(root.clone());
        let deployment = root.join("xgovernor.db");
        let kind = ProviderKind("e2b".into());
        let owner = "run-owner";
        let make_run = |owner: &str, expiry: chrono::DateTime<chrono::Utc>| {
            let run = id();
            let dir = root.join(&run);
            std::fs::create_dir(&dir).unwrap();
            let store = store::Store::open(&dir.join("backend.sqlite")).unwrap();
            store
                .put(
                    "admission",
                    "run",
                    &json!({
                        "run":run, "plugin":"test", "owner":owner, "grants":[],
                        "network_policy":"offline", "execution_version":1
                    }),
                )
                .unwrap();
            store
                .put(
                    "lease",
                    "run",
                    &LeaseRecord {
                        expires_at: expiry.to_rfc3339(),
                        reclaiming: false,
                    },
                )
                .unwrap();
            let ledger = SqliteProviderInstanceLedger::open_with_deployment_quota(
                &dir.join("platform.sqlite"),
                &deployment,
                &run,
            )
            .unwrap();
            (run, dir, store, ledger)
        };
        let now = chrono::Utc::now();
        let expiry = now - chrono::Duration::minutes(10);
        let (run, dir, store, ledger) = make_run(owner, expiry);
        let (live_run, live_dir, _, live_ledger) =
            make_run(owner, now + chrono::Duration::minutes(10));
        let (foreign_run, foreign_dir, _, foreign_ledger) = make_run("foreign", expiry);
        let (known, pending, absent, ambiguous) = (id(), id(), id(), id());
        let known_generation = ledger
            .reserve_capacity(&kind, &known, owner, 6, None)
            .await
            .unwrap();
        let prior = ProviderInstance {
            backend_id: BackendId("e2b".into()),
            provider: kind.clone(),
            instance_id: ProviderInstanceId("historical".into()),
            state: ProviderLifecycleState::Active,
            endpoint: None,
            snapshot: None,
            capabilities: Default::default(),
            resources: Default::default(),
            metadata: json!({
                "owner_ref": "previous-owner",
                (platform_sandbox::ledger::INSTANCE_GENERATION): "previous-generation",
            }),
            created_at_ms: 1,
            updated_at_ms: 1,
        };
        ledger
            .record_created(&pending, "previous-owner", &prior)
            .await
            .unwrap();
        ledger.record_deleted(&pending, &prior).await.unwrap();
        store
            .put(
                "provision",
                &pending,
                &json!({
                    "kind":"create","started_ms":expiry.timestamp_millis(),
                    "absent_since_ms":null,"resolved_instance":"historical",
                    "observed_generation":"previous-generation",
                }),
            )
            .unwrap();
        for key in [&pending, &absent, &ambiguous] {
            ledger
                .reserve_capacity(&kind, key, owner, 6, None)
                .await
                .unwrap();
        }
        live_ledger
            .reserve_capacity(&kind, &id(), owner, 6, None)
            .await
            .unwrap();
        foreign_ledger
            .reserve_capacity(&kind, &id(), "foreign", 6, None)
            .await
            .unwrap();
        rusqlite::Connection::open(&deployment)
            .unwrap()
            .execute(
                "UPDATE provider_capacity SET created_at_ms=?1 WHERE scope=?2",
                rusqlite::params![expiry.timestamp_millis(), format!("run:{run}")],
            )
            .unwrap();
        ledger
            .record_created(
                &known,
                owner,
                &ProviderInstance {
                    backend_id: BackendId("e2b".into()),
                    provider: kind.clone(),
                    instance_id: ProviderInstanceId("known".into()),
                    state: ProviderLifecycleState::Active,
                    endpoint: None,
                    snapshot: None,
                    capabilities: Default::default(),
                    resources: Default::default(),
                    metadata: json!({
                        "owner_ref":owner,
                        (platform_sandbox::ledger::INSTANCE_GENERATION): known_generation,
                    }),
                    created_at_ms: 1,
                    updated_at_ms: 1,
                },
            )
            .await
            .unwrap();
        store
            .put(
                "state",
                "owned-checkpoint",
                &StateRecord {
                    manifest: SnapshotManifest::new(
                        BackendId("e2b".into()),
                        ProviderSnapshotId("owned-checkpoint".into()),
                        RuntimeWorkspace {
                            workspace_id: known.clone(),
                            root: "/testbed".into(),
                            access: RuntimeWorkspaceAccess::ReadWrite,
                            revision: None,
                            metadata: Value::Null,
                        },
                        RuntimeStateSnapshot::try_new("opencode", 1, &json!({})).unwrap(),
                    )
                    .unwrap(),
                    expires_at: expiry.to_rfc3339(),
                },
            )
            .unwrap();

        // The detached provider exposes an owned create and an identically
        // correlated resource belonging to someone else.
        let inventory = json!([
            {"sandboxID":"pending","templateID":"base","state":"running",
             "metadata":{"xgovernor_backend_id":"e2b","xgovernor_owner_ref":owner,"xgovernor_create_request":format!("create:{pending}")}},
            {"sandboxID":"foreign","templateID":"base","state":"running",
             "metadata":{"xgovernor_backend_id":"e2b","xgovernor_owner_ref":"foreign","xgovernor_create_request":format!("create:{ambiguous}")}},
        ]).to_string();
        let sockets = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = sockets.local_addr().unwrap();
        let deletes = Arc::new(Mutex::new(Vec::new()));
        let observed = deletes.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = sockets.accept().await.unwrap();
                let mut headers = Vec::new();
                while !headers.ends_with(b"\r\n\r\n") {
                    headers.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(headers).unwrap();
                let first = request.lines().next().unwrap();
                let (status, body) = if first.starts_with("GET /v2/sandboxes?") {
                    ("200 OK", inventory.as_str())
                } else {
                    let path = first
                        .strip_prefix("DELETE ")
                        .unwrap()
                        .split(' ')
                        .next()
                        .unwrap();
                    observed.lock().unwrap().push(path.to_owned());
                    ("204 No Content", "")
                };
                socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            }
        });
        let descriptor = json!({"api_base": format!("http://{addr}")});
        let provider = Arc::new(E2bProvider::new().with_cleanup_options(json!({
            "api_base": format!("http://{addr}"), "api_key":"test",
        })));
        let runtime = Arc::new(platform_agent_opencode::OpenCodeRuntime::new("unused"));
        let reap = |dir: std::path::PathBuf, run: String| {
            let provider = provider.clone();
            let runtime = runtime.clone();
            let descriptor = &descriptor;
            let deployment = &deployment;
            async move {
                OwnBackend::reap_expired_e2b(
                    &dir, deployment, &run, owner, descriptor, provider, runtime,
                )
                .await
                .unwrap()
            }
        };
        let lock = lock_run(&dir).unwrap().unwrap();
        assert!(reap(dir.clone(), run.clone()).await.is_none());
        assert!(reap(live_dir, live_run).await.is_none());
        assert!(reap(foreign_dir, foreign_run).await.is_none());
        assert!(deletes.lock().unwrap().is_empty());
        drop(lock);

        // A corrupt reservation must fence even a healthy branch and its
        // published state before the generic cleanup can stop or delete them.
        store
            .put(
                "branch",
                &known,
                &json!({
                    "released":false, "output":"", "root":false,
                }),
            )
            .unwrap();
        let quota = rusqlite::Connection::open(&deployment).unwrap();
        quota
            .execute(
                "UPDATE provider_capacity SET created_at_ms=-1 WHERE runtime_id=?1",
                [&known],
            )
            .unwrap();
        let quarantined = reap(dir.clone(), run.clone()).await.unwrap();
        assert_eq!(quarantined.status, ReclaimStatus::Unknown);
        assert!(quarantined
            .remaining
            .iter()
            .any(|resource| resource.kind == "quarantined" && resource.id == known));
        assert!(deletes
            .lock()
            .unwrap()
            .iter()
            .all(|path| path != "/sandboxes/known" && !path.contains("owned-checkpoint")));
        assert!(store
            .get::<StateRecord>("state", "owned-checkpoint")
            .unwrap()
            .is_some());
        assert_eq!(
            ledger
                .recorded_instance(&kind, &known)
                .await
                .unwrap()
                .unwrap()
                .state,
            ProviderLifecycleState::Active
        );
        let stored: i64 = quota
            .query_row(
                "SELECT created_at_ms FROM provider_capacity WHERE runtime_id=?1",
                [&known],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(stored, -1);
        quota
            .execute(
                "UPDATE provider_capacity SET created_at_ms=?2 WHERE runtime_id=?1",
                rusqlite::params![known, expiry.timestamp_millis()],
            )
            .unwrap();

        let result = reap(dir.clone(), run.clone()).await.unwrap();
        assert_eq!(result.status, ReclaimStatus::Unknown);
        let remaining = ledger
            .run_capacity_reservations(kind.clone())
            .await
            .unwrap();
        let history = ledger
            .recorded_instance(&kind, &pending)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(history.instance_id, prior.instance_id);
        assert_eq!(history.state, ProviderLifecycleState::Deleted);
        let deleted = deletes.lock().unwrap();
        assert!(deleted.iter().any(|id| id == "/sandboxes/pending"));
        assert!(!deleted.iter().any(|id| id == "/sandboxes/historical"));
        drop(deleted);
        assert!(store
            .get::<runtime::ProvisionIntent>("provision", &pending)
            .unwrap()
            .is_none());
        assert_eq!(remaining.len(), 2);
        assert!(remaining.iter().any(|entry| entry.runtime_id == absent));
        assert!(remaining.iter().any(|entry| entry.runtime_id == ambiguous));
        assert!(store
            .get::<StateRecord>("state", "owned-checkpoint")
            .unwrap()
            .is_none());

        // A legacy record must allow the HTTP deadline before observing absence.
        store
            .update("provision", &absent, |intent: &mut Value| {
                assert!(intent["absent_since_ms"].is_number());
                assert!(intent.get("request_finished_ms").is_none());
                intent["started_ms"] = json!(now.timestamp_millis() - 180_000);
                intent["absent_since_ms"] = json!(expiry.timestamp_millis());
            })
            .unwrap();
        assert_eq!(
            reap(dir.clone(), run.clone()).await.unwrap().status,
            ReclaimStatus::Unknown
        );
        assert!(ledger
            .run_capacity_reservations(kind.clone())
            .await
            .unwrap()
            .iter()
            .any(|entry| entry.runtime_id == absent));
        store
            .update("provision", &absent, |intent: &mut Value| {
                intent["started_ms"] = json!(expiry.timestamp_millis());
            })
            .unwrap();
        let result = reap(dir, run).await.unwrap();
        assert_eq!(result.status, ReclaimStatus::Unknown);
        let remaining = ledger
            .run_capacity_reservations(kind.clone())
            .await
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].runtime_id, ambiguous);
        assert_eq!(
            live_ledger
                .run_capacity_reservations(kind.clone())
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            foreign_ledger
                .run_capacity_reservations(kind)
                .await
                .unwrap()
                .len(),
            1
        );
        let mut deletes = deletes.lock().unwrap().clone();
        deletes.sort();
        assert_eq!(
            deletes,
            [
                "/sandboxes/known",
                "/sandboxes/pending",
                "/templates/owned-checkpoint"
            ]
        );
        server.abort();
    }
}
