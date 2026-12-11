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
    PolicyRejected,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeTraceCoverage {
    Complete,
    Partial,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeStepKind {
    Reply,
    Thought,
    Tool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeStepTiming {
    Agent,
    Observed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeTurnStep {
    pub seq: u64,
    pub kind: RuntimeStepKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing_source: Option<RuntimeStepTiming>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_excerpt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<RuntimeToolActivityStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_excerpt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_excerpt: Option<String>,
}

impl RuntimeTurnStep {
    pub fn new(kind: RuntimeStepKind) -> Self {
        Self {
            seq: 0,
            kind,
            at: None,
            duration_ms: None,
            timing_source: None,
            text_excerpt: None,
            tool: None,
            status: None,
            args_excerpt: None,
            output_excerpt: None,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeTurnTrace {
    pub coverage: RuntimeTraceCoverage,
    pub steps: Vec<RuntimeTurnStep>,
}

impl std::fmt::Debug for RuntimeTurnTrace {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RuntimeTurnTrace")
            .field("coverage", &self.coverage)
            .field("step_count", &self.steps.len())
            .finish()
    }
}

impl RuntimeTurnTrace {
    pub fn new(mut steps: Vec<RuntimeTurnStep>, complete: bool) -> Self {
        for (index, step) in steps.iter_mut().enumerate() {
            step.seq = index as u64 + 1;
        }
        let coverage = if complete
            && steps.iter().all(|step| {
                step.at.is_some()
                    && step.duration_ms.is_some()
                    && match step.kind {
                        RuntimeStepKind::Reply | RuntimeStepKind::Thought => {
                            step.text_excerpt.is_some()
                        }
                        RuntimeStepKind::Tool => {
                            step.tool.is_some()
                                && step.status.is_some_and(|status| {
                                    status != RuntimeToolActivityStatus::Running
                                })
                                && step.args_excerpt.is_some()
                                && step.output_excerpt.is_some()
                        }
                    }
            }) {
            RuntimeTraceCoverage::Complete
        } else {
            RuntimeTraceCoverage::Partial
        };
        Self { coverage, steps }
    }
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace: Option<RuntimeTurnTrace>,
    },
    Failed {
        error: RuntimeFailure,
        usage: RuntimeUsage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace: Option<RuntimeTurnTrace>,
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

    pub fn take_trace(&mut self) -> Option<RuntimeTurnTrace> {
        match self {
            Self::Completed { trace, .. } | Self::Failed { trace, .. } => trace.take(),
            _ => None,
        }
    }

    pub fn set_trace(&mut self, mut observed: RuntimeTurnTrace) {
        match self {
            Self::Completed {
                outcome: RuntimeTurnOutcome::Cancelled,
                trace,
                ..
            }
            | Self::Failed { trace, .. } => {
                observed.coverage = RuntimeTraceCoverage::Partial;
                *trace = Some(observed);
            }
            Self::Completed { trace, .. } => *trace = Some(observed),
            _ => {}
        }
    }
}
