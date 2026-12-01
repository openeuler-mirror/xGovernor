use crate::*;

/// Trusted worker input. The provider snapshot remains owned by the source host.
pub struct BorrowedRoot {
    pub state_id: String,
    pub digest: String,
    pub manifest: SnapshotManifest,
}

impl OwnBackend {
    pub fn accept_borrowed_root(&self, root: BorrowedRoot) -> BackendResult<()> {
        if self.0.environment != Environment::E2b || root.manifest.backend_id != self.backend_id() {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "checkpoint backend differs from run admission",
            ));
        }
        self.0.borrowed_root.set(root).map_err(|_| {
            error(
                ErrorCode::IdempotencyConflict,
                "a root checkpoint is already admitted",
            )
        })
    }

    pub(super) async fn verify_root_instance(&self, runtime_id: &str) -> BackendResult<()> {
        let instance = self
            .0
            .manager
            .recorded_instance(runtime_id)
            .await
            .map_err(internal)?
            .ok_or_else(|| {
                error(
                    ErrorCode::BranchNotFound,
                    "root instance missing from ledger",
                )
            })?;
        if instance.backend_id != self.backend_id()
            || instance.metadata["owner_ref"].as_str() != Some(self.0.owner.as_str())
        {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "root is not owned by the admitted backend",
            ));
        }
        verify_root_network(self.0.environment, self.0.policy, &instance.metadata)
    }
}

fn verify_root_network(
    environment: Environment,
    policy: NetworkPolicy,
    metadata: &serde_json::Value,
) -> BackendResult<()> {
    let online = policy == NetworkPolicy::AllowInternet;
    let allowed = match environment {
        Environment::E2b => {
            let options = &metadata["provider_options"];
            let network = &options["network"];
            // E2B applies allowOut before the provider's deny-all policy.
            let without_allowlist = network.is_null()
                || network.as_object().is_some_and(|settings| {
                    settings
                        .get("allowOut")
                        .is_none_or(|entries| entries.as_array().is_some_and(Vec::is_empty))
                });
            options["allow_internet_access"].as_bool() == Some(online)
                && (online || without_allowlist)
        }
        Environment::Docker => metadata["network_mode"] == if online { "bridge" } else { "none" },
        Environment::Worktree(_) => metadata["network_isolated"].as_bool() == Some(!online),
    };
    if !allowed {
        return Err(error(
            ErrorCode::CapabilityDenied,
            "root network policy cannot be verified against run admission",
        ));
    }
    Ok(())
}

/// Read the durable handoff receipt without opening the backend for execution.
/// This survives reclamation of the run's own root.
pub fn borrowed_root_ready(path: &Path, digest: &str) -> BackendResult<bool> {
    use rusqlite::{Connection, OpenFlags};
    if !path.try_exists().map_err(internal)? {
        return Ok(false);
    }
    let connection =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(internal)?;
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM own_objects WHERE kind='root_handoff' AND id=?1)",
            [digest],
            |row| row.get(0),
        )
        .map_err(internal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn e2b_root_registration_requires_affirmative_admitted_network_evidence() {
        let metadata = |online| json!({"provider_options":{"allow_internet_access":online}});
        assert!(
            verify_root_network(Environment::E2b, NetworkPolicy::Offline, &metadata(false)).is_ok()
        );
        let mut allowlisted = metadata(false);
        allowlisted["provider_options"]["network"] = json!({"allowOut": ["example.com"]});
        for evidence in [metadata(true), json!({}), allowlisted] {
            assert!(matches!(
                verify_root_network(Environment::E2b, NetworkPolicy::Offline, &evidence),
                Err(BackendError::Rejected {
                    code: ErrorCode::CapabilityDenied,
                    ..
                })
            ));
        }
    }
}
