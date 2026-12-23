//! Shared execution, run-entry and event vocabulary for orchestration.
//!
//! No transport, runtime, backend implementation or algorithm is linked here.
pub mod event;
pub mod execution;
pub mod rpc;
pub mod run;

use serde::Deserialize;
use std::{collections::BTreeMap, sync::LazyLock};

pub const DEFAULT_ALGORITHM: &str = "mcts";

#[derive(Deserialize)]
pub struct Algorithm {
    pub package: String,
    pub module: String,
    pub version: String,
    pub schema: String,
    pub events: String,
    pub budget: String,
    pub prompt_profile: bool,
    pub preset: bool,
    pub auto_follow: bool,
    pub roles: Vec<String>,
    pub display: String,
}

#[derive(Deserialize)]
pub struct Catalog {
    pub algorithms: BTreeMap<String, Algorithm>,
    /// Whether a role also takes a turn template.
    pub profile_roles: BTreeMap<String, bool>,
}

pub static CATALOG: LazyLock<Catalog> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../algorithms/common/resources/catalog.json"
    ))
    .expect("bundled algorithm catalog")
});

pub fn algorithm(name: &str) -> Option<&'static Algorithm> {
    CATALOG.algorithms.get(name)
}
