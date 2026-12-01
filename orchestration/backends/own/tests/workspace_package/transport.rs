use super::{git, StartGate, TestAgent, TestDirectory};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_backend_own::{OwnBackend, WorkspaceUpload};
use orchestration_contract::execution::*;
use orchestration_workspace_pack::{prepare, BackendTarget};
use platform_contracts_operation::{
    capability::{
        exec::{ExecRequest, ExecResult},
        filesystem::{ReadBytesRequest, TempPathRequest, WriteBytesOutcome, WriteBytesRequest},
        OperationExec, OperationExport, OperationFileSystem, OperationPathResolver,
        OperationSearch,
    },
    BackendPath, OperationBackend, OperationBackendCapabilities, OperationError,
    OperationExecutionControl, PathStat,
};
use platform_contracts_sandbox::*;
use platform_sandbox::{
    quota::{InstanceManager, InstanceManagerConfig},
    OperationAttach, SqliteProviderInstanceLedger,
};
use serde_json::{json, Value};
use std::{
    fs,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::Duration,
};

#[derive(Default)]
struct Receiver {
    writes: Mutex<Vec<Vec<u8>>>,
}

#[derive(Default)]
struct Provider {
    creates: AtomicUsize,
    receiver: Arc<Receiver>,
}

#[async_trait]
impl ProviderLifecycle for Provider {
    async fn create(
        &self,
        request: ProviderCreateRequest,
    ) -> Result<ProviderInstance, ProviderControlError> {
        self.creates.fetch_add(1, Relaxed);
        Ok(serde_json::from_value(json!({
            "backend_id":request.backend_id, "provider":"e2b", "instance_id":"sandbox-fixture",
            "state":"active", "capabilities":{"lifecycle":["snapshot"]}, "metadata":{"owner_ref":request.owner_ref},
            "created_at_ms":0, "updated_at_ms":0
        }))
        .unwrap())
    }
    async fn load(&self, _: ProviderLoadRequest) -> Result<ProviderInstance, ProviderControlError> {
        unreachable!()
    }
    async fn pause(
        &self,
        _: ProviderPauseRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        unreachable!()
    }
    async fn checkpoint(
        &self,
        request: ProviderCheckpointRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        Ok(ProviderSnapshot {
            snapshot_id: ProviderSnapshotId("snapshot-fixture".into()),
            provider: ProviderKind("e2b".into()),
            source_instance_id: Some(request.instance_id),
            serialized_handle: None,
            metadata: Value::Null,
            created_at_ms: 0,
        })
    }
    async fn delete(
        &self,
        request: ProviderDeleteRequest,
    ) -> Result<ProviderDeleteOutcome, ProviderControlError> {
        Ok(ProviderDeleteOutcome {
            backend_id: request.backend_id,
            provider: ProviderKind("e2b".into()),
            instance_id: request.instance_id,
            deleted: true,
            retained_snapshots: vec![],
            deleted_snapshots: vec![],
            correlation: request.correlation,
        })
    }
    async fn inspect(
        &self,
        _: ProviderInspectRequest,
    ) -> Result<ProviderInstanceStatus, ProviderControlError> {
        unreachable!()
    }
    async fn list_instances(&self) -> Result<Vec<ProviderInstance>, ProviderControlError> {
        Ok(vec![])
    }
}

#[async_trait]
impl OperationAttach for Provider {
    async fn attach(
        &self,
        _: &ProviderInstance,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        Ok(self.receiver.clone())
    }
}

#[async_trait]
impl OperationBackend for Receiver {
    fn backend_id(&self) -> &str {
        "workspace-receiver"
    }
    fn capabilities(&self) -> OperationBackendCapabilities {
        unreachable!()
    }
    fn paths(&self) -> &dyn OperationPathResolver {
        unreachable!()
    }
    fn files(&self) -> &dyn OperationFileSystem {
        self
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
    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        Some(self)
    }
    async fn shutdown(&self) -> Result<(), OperationError> {
        Ok(())
    }
}

#[async_trait]
impl OperationExec for Receiver {
    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        assert!(matches!(request.command.as_str(), "mkdir" | "sh" | "rm"));
        Ok(ExecResult {
            stdout: vec![],
            stderr: vec![],
            exit_code: Some(0),
            timed_out: false,
        })
    }
}

#[async_trait]
impl OperationFileSystem for Receiver {
    async fn stat(&self, _: &BackendPath) -> Result<PathStat, OperationError> {
        unreachable!()
    }
    async fn read_bytes(&self, _: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        unreachable!()
    }
    async fn write_bytes(
        &self,
        request: WriteBytesRequest,
    ) -> Result<WriteBytesOutcome, OperationError> {
        assert!(request.path.0.ends_with("/workspace.tar"));
        self.writes.lock().unwrap().push(request.content);
        Ok(WriteBytesOutcome {
            path: request.path,
            created: true,
        })
    }
    async fn create_dir_all(&self, _: &BackendPath) -> Result<(), OperationError> {
        unreachable!()
    }
    async fn temp_path(&self, _: TempPathRequest) -> Result<BackendPath, OperationError> {
        unreachable!()
    }
}

#[async_trait]
impl OperationExecutionControl for Receiver {
    async fn begin_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
    fn block_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
    async fn cancel_turn(&self, _: &str) -> Result<(), OperationError> {
        unreachable!()
    }
    async fn finish_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
}

#[tokio::test]
async fn workspace_bytes_reach_only_the_authorized_destination() {
    let dir = TestDirectory::new();
    git(&dir.0, &["init", "-q"]);
    fs::write(dir.0.join("source"), "approved fixture").unwrap();
    let target = BackendTarget {
        provider: "e2b".into(),
        configuration_fingerprint: "approved".into(),
    };
    let pack = prepare(&dir.0, target.clone()).unwrap();
    let expected = WorkspaceUpload {
        api_base: "https://api.example.invalid".into(),
        domain: "approved.example.invalid".into(),
        envd_scheme: "https".into(),
        template: "base".into(),
        working_directory: "/workspace/repo".into(),
        policy: NetworkPolicy::Offline,
        target,
        archive_sha256: pack.manifest().archive_sha256.clone(),
        manifest_sha256: pack.binding_sha256().unwrap(),
    };
    let context = CallContext {
        plugin_id: "fixture".into(),
        run_id: "run".into(),
        timeout_ms: Some(2000),
    };
    let mutation = |key: &str| MutationContext {
        call: context.clone(),
        idempotency_key: key.into(),
    };
    let root = PrepareRootRequest {
        context: mutation("root"),
        root: RootDescription {
            environment: EnvironmentRef::Template(expected.template.clone()),
            workspace: WorkspaceSource::Package {
                content_base64: STANDARD.encode(pack.archive()),
                manifest: serde_json::to_value(pack.manifest()).unwrap(),
                confirmation: expected.manifest_sha256.clone(),
            },
            working_directory: expected.working_directory.clone(),
            network_policy: expected.policy,
        },
    };

    let gate = Arc::new(StartGate::default());
    let agent = Arc::new(TestAgent {
        start_gate: Mutex::new(Some(gate.clone())),
        ..Default::default()
    });
    let backend = |domain: &str, target: Arc<Provider>| {
        let manager = Arc::new(InstanceManager::new(
            target.clone(),
            target,
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            ProviderKind("e2b".into()),
            InstanceManagerConfig::new(1),
        ));
        let backend = OwnBackend::open(
            Path::new(":memory:"), agent.clone(), manager,
            json!({"api_base":expected.api_base, "domain":domain, "envd_scheme":"https", "api_key":"fixture"}),
            "fixture".into(), context.clone(),
            [Capability::PrepareRoot, Capability::PrepareWorkspacePackage, Capability::RenewRunLease].into(),
            expected.policy, None, Default::default(),
        ).unwrap();
        backend.accept_workspace_upload(expected.clone()).unwrap();
        backend
    };
    let lease = RenewRunLeaseRequest {
        context: mutation("lease"),
        ttl_ms: 5_000,
    };
    let wrong = Arc::new(Provider::default());
    let wrong_backend = backend("changed.example.invalid", wrong.clone());
    wrong_backend.renew_run_lease(lease.clone()).await.unwrap();
    assert!(matches!(
        wrong_backend.prepare_root(root.clone()).await,
        Err(BackendError::Rejected {
            code: ErrorCode::InvalidParams,
            ..
        })
    ));
    assert!(agent.start_gate.lock().unwrap().is_some());
    assert_eq!(wrong.creates.load(Relaxed), 0);
    assert!(wrong.receiver.writes.lock().unwrap().is_empty());

    let right = Arc::new(Provider::default());
    let right_backend = backend(&expected.domain, right.clone());
    right_backend.renew_run_lease(lease).await.unwrap();
    let (prepared, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(right_backend.prepare_root(root), async {
            gate.started.notified().await;
            assert!(right.receiver.writes.lock().unwrap().is_empty());
            gate.resume.notify_one();
        })
    })
    .await
    .unwrap();
    prepared.unwrap();
    assert_eq!(right.creates.load(Relaxed), 1);
    let writes = right.receiver.writes.lock().unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].as_slice(), pack.archive());
    assert!(agent.start_gate.lock().unwrap().is_none());
}
