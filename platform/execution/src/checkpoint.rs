use platform_contracts_agent::{AgentRuntime, RuntimeError, RuntimeStateSnapshot};
use platform_contracts_sandbox::{ProviderControlError, ProviderSnapshot};
use platform_sandbox::quota::{AcquiredInstance, InstanceManager};
use std::future::Future;

pub enum CaptureCheckpointError<E> {
    Export(RuntimeError),
    RecordExport(E),
    Snapshot {
        error: ProviderControlError,
        state: RuntimeStateSnapshot,
    },
}

/// Export agent state, let the caller record its durable intent, then take
/// the provider snapshot. Return the exported state on a provider error so
/// the caller can retire it if the provider confirms creation was rejected.
async fn capture_checkpoint<E, F>(
    runtime: &dyn AgentRuntime,
    manager: &InstanceManager,
    runtime_id: &str,
    correlation: serde_json::Value,
    record_export: impl FnOnce(RuntimeStateSnapshot) -> F,
) -> Result<(RuntimeStateSnapshot, ProviderSnapshot), CaptureCheckpointError<E>>
where
    F: Future<Output = Result<RuntimeStateSnapshot, E>>,
{
    let state = runtime
        .export_checkpoint_state(runtime_id)
        .await
        .map_err(CaptureCheckpointError::Export)?;
    let state = record_export(state)
        .await
        .map_err(CaptureCheckpointError::RecordExport)?;
    match manager
        .checkpoint_instance_correlated(runtime_id, correlation)
        .await
    {
        Ok(snapshot) => Ok((state, snapshot)),
        Err(error) => Err(CaptureCheckpointError::Snapshot { error, state }),
    }
}

use platform_contracts_agent::{RuntimeStartRequest, RuntimeWorkspace};
use platform_contracts_operation::OperationError;
use platform_contracts_sandbox::{BackendId, ProviderSnapshotId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

/// Independently retained filesystem snapshot and immutable Agent state.
/// Connection settings and model credentials are supplied by the restoring host.
#[derive(Clone, Serialize, Deserialize)]
pub struct SnapshotManifest {
    version: u32,
    pub backend_id: BackendId,
    pub snapshot_id: ProviderSnapshotId,
    pub workspace: RuntimeWorkspace,
    state: RuntimeStateSnapshot,
    state_sha256: String,
}

impl SnapshotManifest {
    pub fn new(
        backend_id: BackendId,
        snapshot_id: ProviderSnapshotId,
        workspace: RuntimeWorkspace,
        state: RuntimeStateSnapshot,
    ) -> Result<Self, RuntimeError> {
        let state_sha256 = state_digest(&state)?;
        Ok(Self {
            version: 1,
            backend_id,
            snapshot_id,
            workspace,
            state,
            state_sha256,
        })
    }

    pub fn agent_state(&self) -> &RuntimeStateSnapshot {
        &self.state
    }

    /// Verify the attachment before provisioning an environment.
    pub fn restore_state(
        &self,
        runtime: &dyn AgentRuntime,
        inherit_history: bool,
    ) -> Result<Option<RuntimeStateSnapshot>, RuntimeError> {
        if self.version != 1 || state_digest(&self.state)? != self.state_sha256 {
            return Err(RuntimeError::StateCorrupt {
                message: "checkpoint manifest version or Agent state digest is invalid".into(),
            });
        }
        if !inherit_history {
            return Ok(None);
        }
        if self.state.runtime_kind != runtime.runtime_kind() {
            return Err(RuntimeError::StateCorrupt {
                message: "checkpoint Agent runtime does not match the restore target".into(),
            });
        }
        Ok(Some(self.state.clone()))
    }
}

fn state_digest(state: &RuntimeStateSnapshot) -> Result<String, RuntimeError> {
    let bytes = serde_json::to_vec(state).map_err(|error| RuntimeError::StateCorrupt {
        message: error.to_string(),
    })?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

/// Protects a published snapshot within its owning execution host. Acquire
/// before reading a manifest and hold through restore or deletion.
#[derive(Default)]
pub struct SnapshotAccess {
    locks: Mutex<HashMap<String, Weak<RwLock<()>>>>,
}

impl SnapshotAccess {
    fn lock(&self, snapshot: &str) -> Arc<RwLock<()>> {
        let mut locks = self.locks.lock().expect("snapshot access lock poisoned");
        if let Some(lock) = locks.get(snapshot).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(RwLock::new(()));
        locks.insert(snapshot.to_owned(), Arc::downgrade(&lock));
        lock
    }

    pub async fn restoring(&self, snapshot: &str) -> OwnedRwLockReadGuard<()> {
        self.lock(snapshot).read_owned().await
    }

    pub async fn deleting(&self, snapshot: &str) -> OwnedRwLockWriteGuard<()> {
        self.lock(snapshot).write_owned().await
    }
}

pub enum QuiescentCheckpointError<E> {
    Control(OperationError),
    Capture(CaptureCheckpointError<E>),
}

/// Capture under the caller's exclusive instance admission guard. A strict
/// provider turn fence rules out unfinished Agent or host commands for E2B
/// and worktree. Docker fences its container during capture.
pub async fn capture_quiescent_checkpoint<E, F>(
    runtime: &dyn AgentRuntime,
    manager: &InstanceManager,
    backend_id: &BackendId,
    runtime_id: &str,
    request_id: &str,
    include_memory: bool,
    record_export: impl FnOnce(RuntimeStateSnapshot) -> F,
) -> Result<(RuntimeStateSnapshot, ProviderSnapshot), QuiescentCheckpointError<E>>
where
    F: Future<Output = Result<RuntimeStateSnapshot, E>>,
{
    match backend_id.0.as_str() {
        "e2b" | "worktree" => {}
        // The Docker provider fences its container during capture. Local has
        // no independently running remote operations outside the caller guard.
        "docker" | "local" => {
            return capture_checkpoint(
                runtime,
                manager,
                runtime_id,
                serde_json::json!({"request_id": request_id, "memory": include_memory}),
                record_export,
            )
            .await
            .map_err(QuiescentCheckpointError::Capture);
        }
        _ => {
            return Err(QuiescentCheckpointError::Control(
                OperationError::Unsupported {
                    message: "provider does not supply a checkpoint fence".into(),
                },
            ));
        }
    }
    let operation = manager.backend_for(runtime_id).map_err(|error| {
        QuiescentCheckpointError::Control(OperationError::Transport {
            message: error.to_string(),
        })
    })?;
    let control = operation.execution_control().ok_or_else(|| {
        QuiescentCheckpointError::Control(OperationError::Unsupported {
            message: "checkpoint requires supervised execution".into(),
        })
    })?;
    let quiescence_error = |error| {
        QuiescentCheckpointError::Control(if backend_id.0 == "worktree" {
            OperationError::Unsupported {
                message: format!("worktree checkpoint requires an idle execution: {error}"),
            }
        } else {
            error
        })
    };
    let fence = format!("checkpoint:{request_id}");
    control.begin_turn(&fence).await.map_err(quiescence_error)?;
    if let Err(error) = control.block_turn(&fence) {
        let _ = control.finish_turn(&fence).await;
        return Err(quiescence_error(error));
    }
    let result = capture_checkpoint(
        runtime,
        manager,
        runtime_id,
        serde_json::json!({ "request_id": request_id, "memory": include_memory }),
        record_export,
    )
    .await;
    if let Err(error) = control.finish_turn(&fence).await {
        if let Ok((state, snapshot)) = result {
            // The provider snapshot exists and its known identity must be
            // accounted for by the caller before returning the error.
            return Err(QuiescentCheckpointError::Capture(
                CaptureCheckpointError::Snapshot {
                    error: ProviderControlError::ProviderFailure {
                        provider: snapshot.provider,
                        message: error.to_string(),
                        details: serde_json::json!({"snapshot_id": snapshot.snapshot_id}),
                    },
                    state,
                },
            ));
        }
    }
    result.map_err(QuiescentCheckpointError::Capture)
}

#[derive(Debug)]
pub enum RestoreInstanceError {
    Provider(ProviderControlError),
    Preflight(RuntimeError),
    Runtime { error: RuntimeError, released: bool },
}

/// Check durable Agent state before reserving a restore or writing its intent.
pub async fn verify_restore_request(
    runtime: &dyn AgentRuntime,
    runtime_id: &str,
    state: Option<&RuntimeStateSnapshot>,
    binding: &platform_contracts_agent::DeploymentBinding,
) -> Result<(), RuntimeError> {
    if let Some(state) = state.filter(|state| binding.version != 0 && !state.state.is_null()) {
        runtime
            .verify_restore_state(runtime_id, state, binding)
            .await?;
    }
    Ok(())
}

/// Materialize a new provider instance and bind the Agent to its operation
/// backend. The caller persists the restore intent first, holds the source
/// snapshot reference, and settles any failed restore. The instance manager
/// records the provider identity before the Agent starts.
pub async fn restore_instance(
    runtime: &dyn AgentRuntime,
    manager: &InstanceManager,
    backend_id: BackendId,
    owner_ref: String,
    snapshot_id: ProviderSnapshotId,
    provider_options: serde_json::Value,
    request: RuntimeStartRequest,
) -> Result<AcquiredInstance, RestoreInstanceError> {
    verify_restore_request(
        runtime,
        &request.runtime_id,
        request.state.as_ref(),
        &request.binding,
    )
    .await
    .map_err(RestoreInstanceError::Preflight)?;
    let acquired = manager
        .load_acquired_instance(
            request.runtime_id.clone(),
            backend_id,
            owner_ref,
            snapshot_id,
            provider_options,
        )
        .await
        .map_err(RestoreInstanceError::Provider)?;
    if let Err(error) = crate::start_runtime(runtime, request, acquired.backend()).await {
        let released = manager.stop_acquired(&acquired).await.is_ok();
        return Err(RestoreInstanceError::Runtime { error, released });
    }
    Ok(acquired)
}
