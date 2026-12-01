use crate::*;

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
    allow: Option<BTreeSet<String>>,
    deny: Option<BTreeSet<String>>,
}

impl ToolPolicy {
    fn validate(&self) -> Result<(), RuntimeError> {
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
            policy.validate()?;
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
            tools: policy.map(|policy| policy.select(&Self::builtins(coding))),
        })
    }

    fn builtins(coding: bool) -> BTreeSet<String> {
        if coding {
            TOOLS.iter().map(|name| (*name).into()).collect()
        } else {
            BTreeSet::new()
        }
    }

    pub fn ceiling(&self, coding: bool) -> BTreeSet<String> {
        self.tools.clone().unwrap_or_else(|| Self::builtins(coding))
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MessagePolicy {
    tools_enabled: Option<bool>,
    tool_policy: Option<ToolPolicy>,
}

pub(crate) fn turn_tools(
    ext: &RuntimeExtensions,
    ceiling: &BTreeSet<String>,
) -> Result<Option<BTreeSet<String>>, RuntimeError> {
    let Some(value) = ext.get(EXT_NAMESPACE) else {
        return Ok(None);
    };
    let options: MessagePolicy = serde_json::from_value(value.clone())
        .map_err(|_| invalid("invalid ext.xiaoo message policy"))?;
    if let Some(policy) = &options.tool_policy {
        policy.validate()?;
        if policy
            .allow
            .as_ref()
            .is_some_and(|allow| !allow.is_subset(ceiling))
        {
            return Err(unsupported("xiaoo_message_tool_outside_role"));
        }
    }
    if options.tools_enabled == Some(false) {
        return Ok(Some(BTreeSet::new()));
    }
    Ok(options.tool_policy.map(|policy| policy.select(ceiling)))
}
