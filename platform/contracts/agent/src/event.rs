use crate::RuntimeExtensions;
use crate::RuntimeFailure;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeToolActivityPhase {
    Begin,
    End,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeToolActivityStatus {
    Running,
    Succeeded,
    Failed,
    Denied,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeInteractionOption {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub value: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeTurnOutcome {
    Complete,
    MaxTurns,
    ModelOutputLimit,
    BudgetExhausted,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RuntimeUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
}

/// Events produced by every agent runtime. A turn must end with exactly one
/// `Completed` or `Failed` event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuntimeEvent {
    OutputDelta {
        stream_id: String,
        sequence: u64,
        delta: String,
    },
    ToolActivity {
        activity_id: String,
        phase: RuntimeToolActivityPhase,
        name: String,
        status: RuntimeToolActivityStatus,
        summary: Option<String>,
        ext: RuntimeExtensions,
    },
    InteractionRequested {
        interaction_id: String,
        interaction_kind: String,
        prompt: String,
        options: Vec<RuntimeInteractionOption>,
        ext: RuntimeExtensions,
    },
    Completed {
        outcome: RuntimeTurnOutcome,
        usage: RuntimeUsage,
    },
    Failed {
        error: RuntimeFailure,
        usage: RuntimeUsage,
    },
    Extension {
        namespace: String,
        payload: Value,
    },
    /// A newer worker event that this host does not understand yet.
    #[serde(other)]
    Unknown,
}

impl RuntimeEvent {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed { .. } | Self::Failed { .. })
    }
}
