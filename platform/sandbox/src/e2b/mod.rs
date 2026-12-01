//! E2B cloud sandbox provider and operation backend.

mod backend;
mod bootstrap;
mod control;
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

#[cfg(all(test, target_os = "linux"))]
mod process_guard_tests;

#[cfg(all(test, target_os = "linux"))]
mod control_transport_tests;
