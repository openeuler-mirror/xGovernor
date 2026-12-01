use async_trait::async_trait;
use platform_contracts_sandbox::{ProviderControlError, ProviderInstance, ProviderKind};

pub const INSTANCE_GENERATION: &str = "xgovernor_instance_generation";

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

/// A present reservation also carries the generation of pre-migration rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapacityReservation {
    pub provider: ProviderKind,
    pub owner_ref: String,
    pub generation: Option<String>,
}

/// Identifies a single provisioning attempt within a ledger scope.
#[derive(Clone, Copy)]
pub struct ProvisionAttempt<'a> {
    pub runtime: &'a str,
    pub generation: &'a str,
    pub operation: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ProvisionDispatch {
    pub request: String,
}

/// Durable ledger of provider instances, keyed by the control-plane
/// `runtime_id` that owns each one (not the provider's own `instance_id`,
/// which is opaque to everything outside the provider).
#[async_trait]
pub trait ProviderInstanceLedger: Send + Sync {
    /// Register an immutable manager dispatch or retrieve it for recovery.
    async fn provision_dispatch(
        &self,
        _provider: &ProviderKind,
        _attempt: ProvisionAttempt<'_>,
        _request: Option<&str>,
    ) -> Result<Option<ProvisionDispatch>, ProviderControlError> {
        Ok(None)
    }

    /// Reject a registered correlation belonging to another acquisition.
    async fn verify_provision_correlation(
        &self,
        _provider: &ProviderKind,
        _attempt: ProvisionAttempt<'_>,
        _request: &str,
    ) -> Result<(), ProviderControlError> {
        Ok(())
    }

    /// Record or read an exact instance returned by an E2B provisioning request.
    async fn provision_result(
        &self,
        _provider: &ProviderKind,
        _request: &str,
        _instance: Option<&str>,
    ) -> Result<Option<String>, ProviderControlError> {
        Ok(None)
    }

    /// Reserve a backend slot before dispatch and return its unique generation.
    async fn reserve_capacity(
        &self,
        _provider: &ProviderKind,
        _runtime_id: &str,
        _owner_ref: &str,
        _max: usize,
        generation: Option<&str>,
    ) -> Result<String, ProviderControlError> {
        Ok(generation
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()))
    }

    /// Release the matching reservation only on a confirmed rejection.
    async fn release_capacity(
        &self,
        _provider: &ProviderKind,
        _runtime_id: &str,
        _generation: Option<&str>,
    ) -> Result<(), ProviderControlError> {
        Ok(())
    }

    async fn capacity_reservation(
        &self,
        _runtime_id: &str,
    ) -> Result<Option<CapacityReservation>, ProviderControlError> {
        Ok(None)
    }

    /// Settle only the observed reservation whose creation produced no instance row.
    async fn settle_unrecorded(
        &self,
        _runtime_id: &str,
        _reservation: &CapacityReservation,
    ) -> Result<(), ProviderControlError> {
        Ok(())
    }

    async fn record_created(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError>;

    /// Check ownership and mark the instance for provider cleanup.
    async fn mark_pending_cleanup(
        &self,
        _runtime_id: &str,
        _instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        Ok(())
    }

    async fn record_deleted(
        &self,
        runtime_id: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError>;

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

    /// Read the row occupying the runtime key, including another provider's row.
    async fn recorded_instance_for_cleanup(
        &self,
        provider: &ProviderKind,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        self.recorded_instance(provider, runtime_id).await
    }

    async fn list_active(
        &self,
        provider: &ProviderKind,
    ) -> Result<Vec<ActiveLedgerEntry>, ProviderControlError>;
}
