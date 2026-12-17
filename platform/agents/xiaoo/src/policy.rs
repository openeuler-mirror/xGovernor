use crate::*;
use platform_contracts_agent::{ToolEffect, ToolPolicy as CategoryPolicy};

const TOOLS: &[&str] = &[
    "ask_user_question",
    "bash",
    "file_edit",
    "file_read",
    "file_write",
    "glob",
    "grep",
    "todo_write",
];

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ToolPolicy {
    read: ToolEffect,
    write: ToolEffect,
    exec: ToolEffect,
    allow: Option<BTreeSet<String>>,
    deny: Option<BTreeSet<String>>,
}

impl ToolPolicy {
    pub fn denies_all(&self) -> bool {
        [self.read, self.write, self.exec] == [ToolEffect::Deny; 3]
    }

    pub(super) fn validate_categories(&self) -> Result<(), RuntimeError> {
        if !self.denies_all() && [self.read, self.write, self.exec] != [ToolEffect::Allow; 3] {
            return Err(unsupported("categorized_tool_policy").into());
        }
        Ok(())
    }

    fn validate_names(&self) -> Result<(), RuntimeError> {
        if self
            .allow
            .iter()
            .chain(self.deny.iter())
            .flatten()
            .any(|name| !TOOLS.contains(&name.as_str()))
        {
            return Err(invalid("unknown xiaoO tool in policy").into());
        }
        Ok(())
    }

    fn select(&self, ceiling: &BTreeSet<String>) -> BTreeSet<String> {
        ceiling
            .iter()
            .filter(|name| {
                self.allow
                    .as_ref()
                    .is_none_or(|allow| allow.contains(*name))
                    && self.deny.as_ref().is_none_or(|deny| !deny.contains(*name))
            })
            .cloned()
            .collect()
    }
}

#[derive(Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Role {
    pub system_prompt: Option<String>,
    pub max_turns: Option<u32>,
    pub tools: Option<BTreeSet<String>>,
}

impl Role {
    pub fn resolve(settings: &Settings, coding: bool) -> Result<Self, RuntimeError> {
        let policy = settings.tool_policy.as_ref();
        if let Some(policy) = policy {
            policy.validate_names()?;
        }
        if settings.max_turns == Some(0)
            || settings
                .system_prompt
                .as_ref()
                .is_some_and(|text| text.trim().is_empty())
        {
            return Err(invalid("invalid xiaoO role configuration").into());
        }
        Ok(Self {
            system_prompt: settings.system_prompt.clone(),
            max_turns: settings.max_turns,
            tools: policy
                .filter(|policy| policy.allow.is_some() || policy.deny.is_some())
                .map(|policy| policy.select(&Self::builtins(coding))),
        })
    }

    fn builtins(coding: bool) -> BTreeSet<String> {
        if coding {
            TOOLS.iter().map(|name| (*name).into()).collect()
        } else {
            BTreeSet::new()
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MessagePolicy {
    tool_policy: CategoryPolicy,
}

pub(crate) fn turn_tools_off(ext: &RuntimeExtensions) -> Result<bool, RuntimeError> {
    let Some(value) = ext.get(EXT_NAMESPACE) else {
        return Ok(false);
    };
    let options: MessagePolicy = serde_json::from_value(value.clone())
        .map_err(|_| invalid("invalid ext.xiaoo message policy"))?;
    if ![CategoryPolicy::default(), CategoryPolicy::DENY_ALL].contains(&options.tool_policy) {
        return Err(unsupported("categorized_tool_policy").into());
    }
    Ok(options.tool_policy == CategoryPolicy::DENY_ALL)
}

pub(crate) fn launch_config(
    role: Option<&Role>,
    coding: bool,
    interactive: bool,
    limits: AgentLimits,
    permission: &'static str,
) -> Result<String, RuntimeHostError> {
    #[derive(Serialize)]
    struct Delegation {
        permission: &'static str,
        exclusive_writer: bool,
        allow_interaction: bool,
    }
    #[derive(Serialize)]
    struct Limits {
        llm_attempt_timeout_ms: Option<u64>,
        retry_count: Option<u32>,
    }
    #[derive(Serialize)]
    struct Config<'a> {
        default_role: Option<&'static str>,
        roles: std::collections::BTreeMap<&'static str, &'a Role>,
        delegation: Delegation,
        limits: Option<Limits>,
    }
    toml::to_string(&Config {
        default_role: role.map(|_| "session"),
        roles: role.map(|role| ("session", role)).into_iter().collect(),
        delegation: Delegation {
            permission: if coding { permission } else { "deny" },
            exclusive_writer: coding,
            allow_interaction: interactive,
        },
        limits: (limits.model_timeout_s.is_some() || limits.transient_retries.is_some()).then_some(
            Limits {
                llm_attempt_timeout_ms: limits
                    .model_timeout_s
                    .map(|seconds| u64::from(seconds) * 1000),
                retry_count: limits.transient_retries,
            },
        ),
    })
    .map_err(|_| invalid("could not encode xiaoO launcher configuration"))
}
