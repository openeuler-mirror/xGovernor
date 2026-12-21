use serde::{Deserialize, Serialize};
use std::time::Duration;

pub const DEFAULT_TRANSIENT_RETRIES: u32 = 3;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgentLimits {
    pub output_tokens: Option<u32>,
    pub turn_timeout_s: Option<u32>,
    pub model_timeout_s: Option<u32>,
    pub command_timeout_s: Option<u32>,
    pub transient_retries: Option<u32>,
    pub tool_output_bytes: Option<usize>,
    pub read_lines: Option<usize>,
    pub search_entries: Option<usize>,
    pub terminal_output_bytes: Option<usize>,
}

impl AgentLimits {
    pub fn tightened_by(self, requested: Self) -> Self {
        Self {
            output_tokens: min_limit(self.output_tokens, requested.output_tokens),
            turn_timeout_s: min_limit(self.turn_timeout_s, requested.turn_timeout_s),
            model_timeout_s: min_limit(self.model_timeout_s, requested.model_timeout_s),
            command_timeout_s: min_limit(self.command_timeout_s, requested.command_timeout_s),
            transient_retries: min_limit(self.transient_retries, requested.transient_retries),
            tool_output_bytes: min_limit(self.tool_output_bytes, requested.tool_output_bytes),
            read_lines: min_limit(self.read_lines, requested.read_lines),
            search_entries: min_limit(self.search_entries, requested.search_entries),
            terminal_output_bytes: min_limit(
                self.terminal_output_bytes,
                requested.terminal_output_bytes,
            ),
        }
    }

    pub fn validate(self) -> Result<Self, &'static str> {
        if [
            self.output_tokens,
            self.turn_timeout_s,
            self.model_timeout_s,
            self.command_timeout_s,
        ]
        .contains(&Some(0))
        {
            return Err("Agent work limits must be positive");
        }
        for (name, value) in [
            ("tool_output_bytes", self.tool_output_bytes),
            ("read_lines", self.read_lines),
            ("search_entries", self.search_entries),
            ("terminal_output_bytes", self.terminal_output_bytes),
        ] {
            if value == Some(0) {
                return Err(name);
            }
        }
        Ok(self)
    }

    pub fn terminal_output_limit(self) -> (&'static str, Option<usize>) {
        let limit = min_limit(self.tool_output_bytes, self.terminal_output_bytes);
        if self.terminal_output_bytes.is_some() && self.terminal_output_bytes == limit {
            ("terminal_output_bytes", limit)
        } else {
            ("tool_output_bytes", limit)
        }
    }

    pub fn with_tool_environment(
        mut self,
        get: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Self, String> {
        for (name, slot) in [
            (
                "XGOVERNOR_AGENT_TOOL_OUTPUT_BYTES",
                &mut self.tool_output_bytes,
            ),
            ("XGOVERNOR_AGENT_READ_LINES", &mut self.read_lines),
            ("XGOVERNOR_AGENT_SEARCH_ENTRIES", &mut self.search_entries),
            (
                "XGOVERNOR_AGENT_TERMINAL_OUTPUT_BYTES",
                &mut self.terminal_output_bytes,
            ),
        ] {
            if let Some(value) = get(name) {
                let parsed = value
                    .to_str()
                    .and_then(|text| text.parse::<usize>().ok())
                    .filter(|value| *value > 0)
                    .ok_or_else(|| format!("{name} must be a positive integer"))?;
                *slot = min_limit(*slot, Some(parsed));
            }
        }
        Ok(self)
    }

    pub fn model_timeout(self) -> Option<Duration> {
        self.model_timeout_s
            .map(|seconds| Duration::from_secs(seconds.into()))
    }

    pub fn command_timeout_ms(self, requested: Option<u64>) -> Option<u64> {
        min_limit(
            requested.filter(|value| *value != 0),
            self.command_timeout_s
                .map(|seconds| u64::from(seconds) * 1000),
        )
    }

    pub fn with_retry_environment(mut self) -> Result<Self, String> {
        let configured = parse_transient_retries(std::env::var_os(TRANSIENT_RETRIES_ENV))?;
        self.transient_retries = min_limit(self.transient_retries, configured);
        Ok(self)
    }

    pub fn retries(self) -> u32 {
        self.transient_retries.unwrap_or(DEFAULT_TRANSIENT_RETRIES)
    }
}

pub fn min_limit<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    left.into_iter().chain(right).min()
}

pub const TRANSIENT_RETRIES_ENV: &str = "XGOVERNOR_TRANSIENT_RETRIES";
pub const E2B_TIMEOUT_ENV: &str = "XGOVERNOR_E2B_TIMEOUT_SECS";
pub const E2B_REFRESH_ENV: &str = "XGOVERNOR_E2B_ACTIVITY_REFRESH_SECS";
pub const E2B_MAX_SANDBOXES_ENV: &str = "XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL";
pub const GIT_CLONE_TIMEOUT_ENV: &str = "XGOVERNOR_GIT_CLONE_TIMEOUT_MS";
pub const DEFAULT_E2B_TIMEOUT_SECS: u64 = 3600;
pub const DEFAULT_E2B_REFRESH_SECS: u64 = 60;
pub const DEFAULT_E2B_MAX_SANDBOXES: u32 = 1024;

pub fn optional_env_number<T: std::str::FromStr>(name: &str) -> Result<Option<T>, String> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map(Some)
            .map_err(|_| format!("invalid {name}")),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(format!("invalid {name}")),
    }
}

pub fn git_clone_timeout_ms() -> Result<Option<u64>, String> {
    positive_env_number(GIT_CLONE_TIMEOUT_ENV)
}

pub fn positive_env_number(name: &str) -> Result<Option<u64>, String> {
    let value = optional_env_number(name)?;
    if value == Some(0) {
        return Err(format!("{name} must be positive"));
    }
    Ok(value)
}

pub fn parse_transient_retries(value: Option<std::ffi::OsString>) -> Result<Option<u32>, String> {
    value
        .map(|value| {
            value
                .to_str()
                .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| format!("{TRANSIENT_RETRIES_ENV} must be a nonnegative integer"))
        })
        .transpose()
}

pub fn retry_count() -> Result<u32, String> {
    Ok(AgentLimits::default().with_retry_environment()?.retries())
}

pub fn e2b_lenient_cleanup() -> bool {
    matches!(
        std::env::var("XGOVERNOR_E2B_LENIENT_CLEANUP").as_deref(),
        Ok("1") | Ok("true")
    )
}

pub fn e2b_max_sandboxes() -> Result<usize, String> {
    let limit: u32 =
        optional_env_number(E2B_MAX_SANDBOXES_ENV)?.unwrap_or(DEFAULT_E2B_MAX_SANDBOXES);
    if limit == 0 {
        return Err(format!("{E2B_MAX_SANDBOXES_ENV} must be positive"));
    }
    Ok(limit as usize)
}

pub fn e2b_lease_seconds() -> u64 {
    positive_env_number(E2B_TIMEOUT_ENV)
        .unwrap_or_else(|message| {
            eprintln!("{message}; using the default E2B sandbox lease");
            None
        })
        .unwrap_or(DEFAULT_E2B_TIMEOUT_SECS)
}

pub fn e2b_create_timeout_ms() -> Result<Option<u64>, String> {
    optional_env_number("XGOVERNOR_E2B_CREATE_TIMEOUT_MS").map(|value| value.filter(|ms| *ms != 0))
}

pub fn e2b_snapshot_timeout_ms() -> Result<Option<u64>, String> {
    optional_env_number("XGOVERNOR_E2B_SNAPSHOT_TIMEOUT_MS")
        .map(|value| value.filter(|ms| *ms != 0))
}

pub fn e2b_refresh_interval() -> Duration {
    let seconds = positive_env_number(E2B_REFRESH_ENV)
        .unwrap_or_else(|message| {
            eprintln!("{message}; using the default E2B refresh interval");
            None
        })
        .unwrap_or(DEFAULT_E2B_REFRESH_SECS);
    Duration::from_secs(seconds)
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BootstrapLimits {
    pub max_entries: Option<u64>,
    pub max_file_bytes: Option<u64>,
    pub max_total_bytes: Option<u64>,
}

impl BootstrapLimits {
    pub fn from_env() -> Result<Self, String> {
        Ok(Self {
            max_entries: positive_env_number("XGOVERNOR_E2B_BOOTSTRAP_MAX_ENTRIES")?,
            max_file_bytes: positive_env_number("XGOVERNOR_E2B_BOOTSTRAP_MAX_FILE_BYTES")?,
            max_total_bytes: positive_env_number("XGOVERNOR_E2B_BOOTSTRAP_MAX_TOTAL_BYTES")?,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct DockerLimits {
    pub snapshot_enabled: bool,
    pub snapshot_max_count: usize,
    pub snapshot_max_bytes: u64,
    pub snapshot_timeout_ms: Option<u64>,
    pub cpus: u32,
    pub memory_mb: u64,
    pub pids: u32,
    pub max_containers: usize,
    pub timeout_ms: Option<u64>,
    pub max_timeout_ms: Option<u64>,
    pub file_bytes: Option<usize>,
    pub output_bytes: Option<usize>,
    pub search_entries: Option<usize>,
    pub disk_bytes: u64,
    pub reserve_bytes: u64,
    pub monitor_ms: u64,
    pub resource_ttl_secs: u64,
    pub snapshot_ttl_secs: u64,
    pub cgroup_parent: Option<String>,
}
impl Default for DockerLimits {
    fn default() -> Self {
        Self {
            snapshot_enabled: false,
            snapshot_max_count: 16,
            snapshot_max_bytes: 8 * 1024 * 1024 * 1024,
            snapshot_timeout_ms: None,
            cpus: 1,
            memory_mb: 1024,
            pids: 128,
            max_containers: 2,
            timeout_ms: None,
            max_timeout_ms: None,
            file_bytes: None,
            output_bytes: None,
            search_entries: None,
            disk_bytes: 2 * 1024 * 1024 * 1024,
            reserve_bytes: 5 * 1024 * 1024 * 1024,
            monitor_ms: 5000,
            resource_ttl_secs: 86_400,
            snapshot_ttl_secs: 86_400,
            cgroup_parent: None,
        }
    }
}

/// Per-backend overrides. Missing fields inherit the corresponding host setting.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct DockerLimitOverrides {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_max_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_max_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_timeout_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pids: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_containers: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_timeout_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_file_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_entries: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reserve_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub monitor_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_ttl_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_ttl_secs: Option<u64>,
}

impl DockerLimits {
    pub fn from_env() -> Result<Self, String> {
        Self::from_env_with_overrides(&DockerLimitOverrides::default())
    }

    pub fn from_env_with_overrides(settings: &DockerLimitOverrides) -> Result<Self, String> {
        let mut limits = Self::default();
        // Resolve each value before validation so a shadowed environment variable
        // cannot invalidate a file setting or a related timeout.
        macro_rules! resolve {
            ($field:ident, $suffix:literal) => {
                match settings.$field {
                    Some(value) => Some(value),
                    None => optional_env_number(concat!("XGOVERNOR_DOCKER_", $suffix))?,
                }
            };
        }
        limits.snapshot_max_count =
            resolve!(snapshot_max_count, "SNAPSHOT_MAX_COUNT").unwrap_or(limits.snapshot_max_count);
        limits.snapshot_max_bytes =
            resolve!(snapshot_max_bytes, "SNAPSHOT_MAX_BYTES").unwrap_or(limits.snapshot_max_bytes);
        limits.snapshot_timeout_ms = resolve!(snapshot_timeout_ms, "SNAPSHOT_TIMEOUT_MS");
        limits.cpus = resolve!(cpus, "CPUS").unwrap_or(limits.cpus);
        limits.memory_mb = resolve!(memory_mb, "MEMORY_MB").unwrap_or(limits.memory_mb);
        limits.pids = resolve!(pids, "PIDS").unwrap_or(limits.pids);
        limits.max_containers =
            resolve!(max_containers, "MAX_CONTAINERS").unwrap_or(limits.max_containers);
        limits.timeout_ms = resolve!(timeout_ms, "TIMEOUT_MS");
        limits.max_timeout_ms = resolve!(max_timeout_ms, "MAX_TIMEOUT_MS");
        limits.file_bytes = resolve!(tool_file_bytes, "TOOL_FILE_BYTES");
        limits.output_bytes = resolve!(output_bytes, "OUTPUT_BYTES");
        limits.search_entries = resolve!(search_entries, "SEARCH_ENTRIES");
        limits.disk_bytes = resolve!(disk_bytes, "DISK_BYTES").unwrap_or(limits.disk_bytes);
        limits.reserve_bytes =
            resolve!(reserve_bytes, "RESERVE_BYTES").unwrap_or(limits.reserve_bytes);
        limits.monitor_ms = resolve!(monitor_ms, "MONITOR_MS").unwrap_or(limits.monitor_ms);
        limits.resource_ttl_secs =
            resolve!(resource_ttl_secs, "RESOURCE_TTL_SECS").unwrap_or(limits.resource_ttl_secs);
        limits.snapshot_ttl_secs =
            resolve!(snapshot_ttl_secs, "SNAPSHOT_TTL_SECS").unwrap_or(limits.snapshot_ttl_secs);
        limits.cgroup_parent = std::env::var("XGOVERNOR_DOCKER_CGROUP_PARENT").ok();
        limits.snapshot_enabled = match std::env::var("XGOVERNOR_DOCKER_SNAPSHOT_ENABLED")
            .ok()
            .as_deref()
        {
            None | Some("0") => false,
            Some("1") => true,
            _ => return Err("SNAPSHOT_ENABLED must be 0 or 1".into()),
        };
        limits.validate()?;
        Ok(limits)
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        let l = self;
        if l.snapshot_max_count == 0
            || l.snapshot_max_count > 100_000
            || l.snapshot_max_bytes == 0
            || l.snapshot_timeout_ms == Some(0)
            || l.cpus == 0
            || l.cpus > 1024
            || l.memory_mb < 16
            || l.memory_mb > 1_048_576
            || l.pids < 8
            || l.max_containers == 0
            || l.max_containers > 1000
            || l.timeout_ms == Some(0)
            || l.max_timeout_ms == Some(0)
            || l.timeout_ms
                .zip(l.max_timeout_ms)
                .is_some_and(|(timeout, max)| timeout > max)
            || l.file_bytes == Some(0)
            || l.output_bytes == Some(0)
            || l.search_entries
                .is_some_and(|limit| !(1..=100_000).contains(&limit))
            || l.disk_bytes == 0
            || l.reserve_bytes == 0
            || !(100..=60_000).contains(&l.monitor_ms)
            || !(1..=604_800).contains(&l.resource_ttl_secs)
            || !(1..=604_800).contains(&l.snapshot_ttl_secs)
            || l.cgroup_parent.as_deref().is_some_and(str::is_empty)
        {
            return Err("invalid Docker resource or operation limits");
        }
        Ok(())
    }
}
