use crate::*;

impl OwnBackend {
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
            if online {
                options["allow_internet_access"].as_bool() == Some(true)
            } else {
                platform_sandbox::e2b::network_isolated(options)
            }
        }
        Environment::Docker => metadata["network_mode"] == if online { "bridge" } else { "none" },
        Environment::Worktree => online,
    };
    if !allowed {
        return Err(error(
            ErrorCode::CapabilityDenied,
            "root network policy cannot be verified against run admission",
        ));
    }
    Ok(())
}
