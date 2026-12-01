use async_trait::async_trait;
use platform_contracts_sandbox::{ProviderControlError, ProviderInstance, ProviderKind};

/// One row from [`ProviderInstanceLedger::list_active`]: everything a
/// reconciliation pass needs to compare a ledger row against provider
/// reality and, if it survives, rehydrate quota tracking for it — without a
/// second round-trip back to the ledger.
#[derive(Debug, Clone, PartialEq)]
pub struct ActiveLedgerEntry {
    pub runtime_id: String,
    pub owner_ref: String,
    pub instance: ProviderInstance,
}

/// Durable ledger of provider instances, keyed by the control-plane
/// `runtime_id` that owns each one (not the provider's own `instance_id`,
/// which is opaque to everything outside the provider).
#[async_trait]
pub trait ProviderInstanceLedger: Send + Sync {
    /// Reserve a backend slot before dispatch. In-memory implementations
    /// can rely on the instance manager's process-local admission counter.
    async fn reserve_capacity(
        &self,
        _provider: &ProviderKind,
        _runtime_id: &str,
        _owner_ref: &str,
        _max: usize,
    ) -> Result<(), ProviderControlError> {
        Ok(())
    }

    /// Release a reservation only on a confirmed rejection or absence.
    async fn release_capacity(&self, _runtime_id: &str) -> Result<(), ProviderControlError> {
        Ok(())
    }

    async fn record_created(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError>;

    async fn record_deleted(&self, runtime_id: &str) -> Result<(), ProviderControlError>;

    /// Recover a recorded identity even after local deletion. This is identity
    /// evidence only; callers must still confirm cleanup with the provider.
    async fn recorded_instance(
        &self,
        provider: &ProviderKind,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        Ok(self
            .list_active(provider)
            .await?
            .into_iter()
            .find(|entry| entry.runtime_id == runtime_id)
            .map(|entry| entry.instance))
    }

    async fn list_active(
        &self,
        provider: &ProviderKind,
    ) -> Result<Vec<ActiveLedgerEntry>, ProviderControlError>;
}
