use serde::{Deserialize, Serialize};

/// Runtime features understood by the governor independently of any concrete
/// agent implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeCapability {
    Interaction,
    Steering,
    StateExport,
    ModelOverride,
    ReasoningControl,
    #[serde(skip)]
    HardTurnTokenBudget,
    #[serde(skip)]
    ModelDescription,
    #[serde(skip)]
    RecentTurnTexts,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeCapabilities {
    pub features: std::collections::BTreeSet<RuntimeCapability>,
    pub cancel_reuse: CancelReuse,
    pub checkpoint: CheckpointCapability,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelReuse {
    RequiresReplacement,
    AfterConfirmedCleanup,
    Unspecified,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointCapability {
    Unsupported,
    Inline,
    AdapterResources,
}
