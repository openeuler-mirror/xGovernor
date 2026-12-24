//! Provider behavior needed before there is a live operation backend.
use platform_contracts_operation::OperationError;
use platform_contracts_sandbox::{ProviderCapabilities, ProviderInstance, ProviderInstanceId};
use serde_json::Value;

pub enum CheckpointFence {
    Unsupported,
    Provider,
    Turn(fn(OperationError) -> OperationError),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Provisioning {
    /// Inventory and creation serialize on the same provider lock.
    Serialized,
    /// A request can outlive the call, but replay is idempotent.
    Idempotent,
    /// Dispatch once and recover the outcome from inventory and the ledger.
    Journaled,
}

pub trait ProviderPolicy: Sync {
    fn provisioning(&self) -> Provisioning {
        Provisioning::Idempotent
    }

    fn remote_workspace(&self) -> bool {
        false
    }

    fn workspace_options(&self) -> &'static [&'static str] {
        &[]
    }

    fn supervised_execution(&self) -> bool {
        false
    }

    fn configure_capabilities(&self, _options: &Value, _capabilities: &mut ProviderCapabilities) {}

    fn checkpoint_fence(&self) -> CheckpointFence {
        CheckpointFence::Unsupported
    }

    fn independent_snapshot_expiry(&self) -> bool {
        false
    }

    fn inspect_registered(&self) -> bool {
        false
    }

    fn matches_deployment(&self, _instance: &ProviderInstance, _options: &Value) -> bool {
        true
    }

    fn configure_provision(&self, _trusted: &mut Value, _options: &Value) {}

    fn set_root_request(&self, _options: &mut Value, _request: &str) {}

    fn operation_request<'a>(&self, _options: &'a Value, _operation: &str) -> Option<&'a str> {
        None
    }

    fn inventory_request<'a>(
        &self,
        _instance: &'a ProviderInstance,
        _operation: &str,
    ) -> Option<&'a str> {
        None
    }

    fn owner<'a>(&self, _instance: &'a ProviderInstance) -> Option<&'a str> {
        None
    }

    /// Snapshots must be positively identified before retiring a capture intent.
    fn requires_snapshot_receipt(&self) -> bool {
        false
    }

    fn checkpoint_query(&self, _request: &str) -> Option<Value> {
        None
    }

    fn reclaim(&self, id: ProviderInstanceId) -> (Option<ProviderInstanceId>, Value) {
        (Some(id), Value::Null)
    }
}

struct Local;
impl ProviderPolicy for Local {
    fn checkpoint_fence(&self) -> CheckpointFence {
        CheckpointFence::Provider
    }
}

struct Unspecified;
impl ProviderPolicy for Unspecified {}

pub fn for_backend(kind: &str) -> &'static dyn ProviderPolicy {
    match kind {
        crate::docker::KIND => &crate::docker::Policy,
        crate::e2b::KIND => &crate::e2b::Policy,
        #[cfg(unix)]
        crate::worktree::KIND => &crate::worktree::Policy,
        "local" => &Local,
        _ => &Unspecified,
    }
}
