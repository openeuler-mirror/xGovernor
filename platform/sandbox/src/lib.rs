//! Concrete provider implementations for xGovernor.
//!
//! Each submodule implements both [`platform_contracts_sandbox::Provider`] /
//! [`platform_contracts_sandbox::ProviderLifecycle`] (control-plane) and bridges to an
//! [`platform_contracts_operation::OperationBackend`] (operation-plane) via
//! [`OperationAttach`], which is defined here. `provider-protocol`
//! deliberately excludes the attach step from its control-plane contract
//! (see the `ProviderOperationCapabilities` doc comment in that crate: "the
//! adapter itself is intentionally outside this control-plane protocol") —
//! so the bridge from a `ProviderInstance` to a live `OperationBackend` is
//! owned by each concrete provider crate/module instead.
//!
//! Scope of this phase: `local` and `e2b` providers are ported. Other
//! providers (conch) and the multi-session `BackendManager`/gateway
//! orchestration layer (leasing, fork/checkpoint lineage, sandbox pooling)
//! are deferred to a future phase, to be picked up once a `AgentRuntime`
//! implementation actually needs multi-session sandbox sharing.

/// Identifiers shared by provider records and recovery intents.
pub fn valid_resource_identifier(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_control)
}

pub mod docker;
pub mod e2b;
mod exec_control;
pub mod execution;
pub mod ledger;
pub mod local;
pub mod policy;
pub mod process_group;
pub mod sqlite_ledger;
#[cfg(unix)]
pub mod worktree;

pub use ledger::{ActiveLedgerEntry, ProviderInstanceLedger};
pub use sqlite_ledger::{RunCapacityReservation, SqliteProviderInstanceLedger};

use async_trait::async_trait;
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::{ProviderControlError, ProviderInstance};
use std::sync::Arc;

/// Bridge from a control-plane [`ProviderInstance`] to its operation-plane
/// [`OperationBackend`].
///
/// Implemented by each concrete provider (alongside `Provider` /
/// `ProviderLifecycle`) once its instance has reached a state where the
/// operation plane is usable (typically `Active`).
#[async_trait]
pub trait OperationAttach: Send + Sync {
    async fn attach(
        &self,
        instance: &ProviderInstance,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError>;
}

pub mod quota;
