//! E2B cloud sandbox provider and operation backend.

mod backend;
mod bootstrap;
mod error;
mod exec;
mod filesystem;
mod http;
mod path;
mod provider;
mod search;

pub use provider::{e2b_provider, E2bProvider};

/// An explicit Internet denial establishes isolation if there are no outbound exceptions.
pub fn network_isolated(options: &serde_json::Value) -> bool {
    options
        .get("allow_internet_access")
        .or_else(|| options.get("allowInternetAccess"))
        .and_then(serde_json::Value::as_bool)
        == Some(false)
        && options
            .get("network")
            .is_none_or(without_outbound_exceptions)
}

fn without_outbound_exceptions(network: &serde_json::Value) -> bool {
    network.is_null()
        || network.as_object().is_some_and(|settings| {
            settings
                .get("allowOut")
                .is_none_or(|entries| entries.as_array().is_some_and(Vec::is_empty))
        })
}

pub(crate) use backend::E2B_PROVIDER_KIND as KIND;
pub(crate) struct Policy;

use platform_contracts_sandbox::{
    ProviderCapabilities, ProviderCapability, ProviderInstance, ProviderInstanceId,
};
use serde_json::{json, Value};

fn request_key(operation: &str) -> String {
    format!("xgovernor_{operation}_request")
}

impl crate::policy::ProviderPolicy for Policy {
    fn provisioning(&self) -> crate::policy::Provisioning {
        crate::policy::Provisioning::Journaled
    }

    fn remote_workspace(&self) -> bool {
        true
    }

    fn workspace_options(&self) -> &'static [&'static str] {
        &["template_id"]
    }

    fn supervised_execution(&self) -> bool {
        true
    }

    fn configure_capabilities(&self, options: &Value, capabilities: &mut ProviderCapabilities) {
        capabilities.lifecycle.insert(ProviderCapability::Snapshot);
        if network_isolated(options) {
            capabilities
                .lifecycle
                .insert(ProviderCapability::NetworkIsolation);
        } else {
            capabilities.operation_plane.network = true;
        }
    }

    fn checkpoint_fence(&self) -> crate::policy::CheckpointFence {
        crate::policy::CheckpointFence::Turn(std::convert::identity)
    }

    fn configure_provision(&self, trusted: &mut Value, options: &Value) {
        for key in ["timeout_secs", "metadata", "workspace_root"] {
            if let Some(value) = options.get(key) {
                trusted[key] = value.clone();
            }
        }
    }

    fn set_root_request(&self, options: &mut Value, request: &str) {
        if !options["metadata"].is_object() {
            options["metadata"] = json!({});
        }
        options["metadata"][request_key("create")] = json!(request);
    }

    fn operation_request<'a>(&self, options: &'a Value, operation: &str) -> Option<&'a str> {
        options["metadata"][request_key(operation)].as_str()
    }

    fn inventory_request<'a>(
        &self,
        instance: &'a ProviderInstance,
        operation: &str,
    ) -> Option<&'a str> {
        instance.metadata["platform_metadata"][request_key(operation)].as_str()
    }

    fn owner<'a>(&self, instance: &'a ProviderInstance) -> Option<&'a str> {
        match instance.metadata.get("platform_metadata") {
            Some(metadata) => metadata["xgovernor_owner_ref"].as_str(),
            None => instance.metadata["owner_ref"].as_str(),
        }
    }

    fn requires_snapshot_receipt(&self) -> bool {
        true
    }

    fn checkpoint_query(&self, request: &str) -> Option<Value> {
        Some(json!({"resolve_checkpoint_request": request}))
    }

    fn reclaim(&self, id: ProviderInstanceId) -> (Option<ProviderInstanceId>, Value) {
        (None, json!({"abort_load_instance": id.0}))
    }
}

#[cfg(all(test, target_os = "linux"))]
mod process_guard_tests;

#[cfg(all(test, target_os = "linux"))]
mod control_transport_tests;
