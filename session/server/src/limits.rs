use platform_deployment::limits::{parse_transient_retries, AgentLimits, TRANSIENT_RETRIES_ENV};
use std::{ffi::OsString, time::Duration};

pub const TURN_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_TURN_TIMEOUT_SECS";
pub const INTERACTION_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_INTERACTION_TIMEOUT_SECS";
pub const HTTP_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_HTTP_TIMEOUT_SECS";
pub const STARTUP_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_STARTUP_TIMEOUT_SECS";
pub const FEEDBACK_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_FEEDBACK_TIMEOUT_SECS";
const AGENT_STEPS_VAR: &str = "XGOVERNOR_SESSION_AGENT_TURN_REQUESTS";
const AGENT_MODEL_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_AGENT_MODEL_TIMEOUT_SECS";
const AGENT_COMMAND_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_AGENT_COMMAND_TIMEOUT_SECS";
pub(crate) const HTTP_CONCURRENCY_VAR: &str = "XGOVERNOR_SESSION_HTTP_MAX_CONCURRENT_REQUESTS";
pub(crate) const HTTP_BODY_VAR: &str = "XGOVERNOR_SESSION_HTTP_REQUEST_BODY_BYTES";
pub const MODEL_TIMEOUT_VAR: &str = "XGOVERNOR_SESSION_MODEL_TIMEOUT_SECS";

#[derive(Clone, Copy, Default)]
pub struct SessionLimits {
    pub turn: Option<Duration>,
    pub interaction: Option<Duration>,
    pub http: Option<Duration>,
    pub http_concurrency: Option<usize>,
    pub http_body_bytes: Option<usize>,
    pub startup: Option<Duration>,
    pub feedback: Option<Duration>,
    pub model: Option<Duration>,
    pub agent: AgentLimits,
}

impl SessionLimits {
    pub fn from_environment(get: impl Fn(&str) -> Option<OsString>) -> Result<Self, String> {
        let timeout = |name| {
            positive_number::<u64>(&get, name).map(|seconds| seconds.map(Duration::from_secs))
        };
        let agent = AgentLimits {
            steps: positive_number(&get, AGENT_STEPS_VAR)?,
            model_timeout_s: positive_number(&get, AGENT_MODEL_TIMEOUT_VAR)?,
            command_timeout_s: positive_number(&get, AGENT_COMMAND_TIMEOUT_VAR)?,
            transient_retries: parse_transient_retries(get(TRANSIENT_RETRIES_ENV))?,
            ..Default::default()
        }
        .with_tool_environment(&get)?;
        let http_concurrency = positive_number::<usize>(&get, HTTP_CONCURRENCY_VAR)?;
        if http_concurrency.is_some_and(|limit| limit > tokio::sync::Semaphore::MAX_PERMITS) {
            return Err(format!(
                "{HTTP_CONCURRENCY_VAR} is larger than the supported permit count"
            ));
        }
        Ok(Self {
            agent,
            http_concurrency,
            http_body_bytes: positive_number(&get, HTTP_BODY_VAR)?,
            turn: timeout(TURN_TIMEOUT_VAR)?,
            interaction: timeout(INTERACTION_TIMEOUT_VAR)?,
            http: timeout(HTTP_TIMEOUT_VAR)?,
            startup: timeout(STARTUP_TIMEOUT_VAR)?,
            feedback: timeout(FEEDBACK_TIMEOUT_VAR)?,
            model: timeout(MODEL_TIMEOUT_VAR)?,
        })
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_environment(|name| std::env::var_os(name))
    }
}

fn positive_number<T: std::str::FromStr + Default + PartialEq>(
    get: impl Fn(&str) -> Option<OsString>,
    name: &str,
) -> Result<Option<T>, String> {
    let Some(value) = get(name) else {
        return Ok(None);
    };
    value
        .to_str()
        .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse::<T>().ok())
        .filter(|value| *value != T::default())
        .map(Some)
        .ok_or_else(|| format!("{name} must be a positive integer"))
}

pub struct SessionMaintenanceLimits {
    pub lease_stale: Duration,
    pub orphan_threshold: Duration,
    pub orphan_interval: Duration,
    pub reclaim_interval: Duration,
    pub stream_entry_ttl: Duration,
}

impl SessionMaintenanceLimits {
    pub fn from_env() -> Self {
        let mut lease_stale = configured_duration_secs("XGOVERNOR_LEASE_STALE_SECS", 45);
        let orphan_threshold = configured_duration_secs("XGOVERNOR_ORPHAN_THRESHOLD_SECS", 1_800);
        if lease_stale > orphan_threshold {
            tracing::warn!(
                lease_stale_secs = lease_stale.as_secs(),
                orphan_threshold_secs = orphan_threshold.as_secs(),
                "lease stale window exceeds orphan threshold; clamping lease stale window to the orphan threshold"
            );
            lease_stale = orphan_threshold;
        }
        Self {
            lease_stale,
            orphan_threshold,
            orphan_interval: configured_duration_secs("XGOVERNOR_ORPHAN_REAPER_INTERVAL_SECS", 600),
            reclaim_interval: configured_duration_secs(
                "XGOVERNOR_RECLAIM_SWEEP_INTERVAL_SECS",
                300,
            ),
            stream_entry_ttl: configured_duration_secs("XGOVERNOR_STREAM_ENTRY_TTL_SECS", 30),
        }
    }
}

fn configured_duration_secs(name: &str, default_secs: u64) -> Duration {
    match std::env::var(name) {
        Ok(value) => match value.parse::<u64>() {
            Ok(secs) if secs > 0 => Duration::from_secs(secs),
            _ => {
                tracing::warn!(variable = name, value = %value, default_secs, "invalid positive duration; using default");
                Duration::from_secs(default_secs)
            }
        },
        Err(_) => Duration::from_secs(default_secs),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deployment_reads_shared_agent_limits_and_rejects_invalid_retries() {
        let limits = SessionLimits::from_environment(|name| {
            Some(OsString::from(match name {
                AGENT_STEPS_VAR => "2",
                TURN_TIMEOUT_VAR => "10",
                AGENT_MODEL_TIMEOUT_VAR => "3",
                AGENT_COMMAND_TIMEOUT_VAR => "4",
                TRANSIENT_RETRIES_ENV => "0",
                _ => return None,
            }))
        })
        .unwrap();
        assert_eq!(limits.agent.steps, Some(2));
        assert_eq!(limits.turn, Some(Duration::from_secs(10)));
        assert_eq!(limits.agent.model_timeout(), Some(Duration::from_secs(3)));
        assert_eq!(limits.agent.command_timeout_ms(None), Some(4000));
        assert_eq!(limits.agent.retries(), 0);
        for invalid in ["-1", "1.5", "abc", "4294967296"] {
            let error = SessionLimits::from_environment(|name| {
                (name == TRANSIENT_RETRIES_ENV).then(|| OsString::from(invalid))
            })
            .err()
            .unwrap();
            assert!(error.contains(TRANSIENT_RETRIES_ENV));
        }
    }
}
