use platform_contracts_agent::RuntimeError;
use platform_deployment::limits::AgentLimits;
use serde::Serialize;

pub(crate) fn launch_config(limits: AgentLimits) -> Result<String, RuntimeError> {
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
    struct Config {
        delegation: Delegation,
        limits: Option<Limits>,
    }
    toml::to_string(&Config {
        delegation: Delegation {
            permission: "ask",
            exclusive_writer: true,
            allow_interaction: false,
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
    .map_err(|_| RuntimeError::InvalidRequest {
        code: "invalid_request".into(),
        message: "could not encode xiaoO launcher configuration".into(),
    })
}
