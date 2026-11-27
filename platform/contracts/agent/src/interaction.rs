use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeInteractionTextAnswer {
    /// Actual value delivered to the runtime. `None` represents no submitted
    /// value without conflating it with an empty string.
    #[serde(default)]
    pub value: Option<String>,
    /// Safe value suitable for display or transcript projection. Sensitive
    /// answers can use a redacted value such as `<SECRET>`.
    #[serde(default)]
    pub display_value: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum RuntimeInteractionAnswer {
    Text(RuntimeInteractionTextAnswer),
    Selection(Vec<String>),
    Confirm(bool),
    Data(Value),
    Cancelled,
}
