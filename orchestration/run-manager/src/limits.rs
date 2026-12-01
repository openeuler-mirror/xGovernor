use platform_deployment::limits::{min_limit, AgentLimits};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub agent_turn_requests: Option<u32>,
    pub agent_turn_timeout_s: Option<u32>,
    pub model_request_timeout_s: Option<u32>,
    pub command_timeout_s: Option<u32>,
    pub git_clone_timeout_ms: Option<u64>,
    pub e2b_bootstrap: platform_deployment::limits::BootstrapLimits,
    pub transient_retries: Option<u32>,
    pub host_operation_timeout_ms: Option<u64>,
    pub evaluation_timeout_s: Option<u64>,
    pub task_operation_timeout_ms: Option<u64>,
    pub candidate_file_max_bytes: Option<u64>,
    pub candidate_file_max_chars: Option<u64>,
    pub candidate_max_chars: Option<u64>,
    pub selection_model_timeout_ms: Option<u64>,
    pub selection_max_chars: Option<u64>,
    pub recording_max_bytes: Option<u64>,
    pub workspace: orchestration_workspace_pack::limits::WorkspaceLimits,
    pub goal_max_bytes: Option<usize>,
    pub context_max_bytes: Option<usize>,
}

impl Limits {
    pub fn agent(&self) -> AgentLimits {
        AgentLimits {
            steps: self.agent_turn_requests,
            turn_timeout_s: self.agent_turn_timeout_s,
            model_timeout_s: self.model_request_timeout_s,
            command_timeout_s: self.command_timeout_s,
            transient_retries: self.transient_retries,
            ..Default::default()
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        self.agent().validate()?;
        self.workspace.validate()?;
        if [
            self.host_operation_timeout_ms,
            self.recording_max_bytes,
            self.git_clone_timeout_ms,
            self.e2b_bootstrap.max_entries,
            self.e2b_bootstrap.max_file_bytes,
            self.e2b_bootstrap.max_total_bytes,
            self.evaluation_timeout_s,
            self.task_operation_timeout_ms,
            self.candidate_file_max_bytes,
            self.candidate_file_max_chars,
            self.candidate_max_chars,
            self.selection_model_timeout_ms,
            self.selection_max_chars,
        ]
        .contains(&Some(0))
            || self.goal_max_bytes == Some(0)
            || self.context_max_bytes == Some(0)
        {
            return Err("Host, evaluation and run size limits must be positive");
        }
        Ok(())
    }

    pub fn apply_environment(&mut self) -> Result<(), String> {
        use platform_deployment::limits::{parse_transient_retries, TRANSIENT_RETRIES_ENV};
        let retries = parse_transient_retries(std::env::var_os(TRANSIENT_RETRIES_ENV))?;
        self.transient_retries = self.transient_retries.or(retries);
        self.validate().map_err(|error| error.to_string())
    }

    pub fn configure_worker(&self, command: &mut std::process::Command) {
        use platform_deployment::limits::{GIT_CLONE_TIMEOUT_ENV, TRANSIENT_RETRIES_ENV};
        let limits = self.e2b_bootstrap;
        for (name, value) in [
            (TRANSIENT_RETRIES_ENV, self.transient_retries.map(u64::from)),
            (GIT_CLONE_TIMEOUT_ENV, self.git_clone_timeout_ms),
            ("XGOVERNOR_E2B_BOOTSTRAP_MAX_ENTRIES", limits.max_entries),
            (
                "XGOVERNOR_E2B_BOOTSTRAP_MAX_FILE_BYTES",
                limits.max_file_bytes,
            ),
            (
                "XGOVERNOR_E2B_BOOTSTRAP_MAX_TOTAL_BYTES",
                limits.max_total_bytes,
            ),
        ] {
            if let Some(value) = value {
                command.env(name, value.to_string());
            }
        }
    }

    pub fn validate_run_input(
        &self,
        request: &orchestration_contract::run::StartRequest,
    ) -> Result<(), orchestration_contract::run::RunError> {
        use orchestration_contract::run::{RunError, RunErrorCode};
        for (name, limit, actual) in [
            ("goal_max_bytes", self.goal_max_bytes, request.goal.len()),
            (
                "context_max_bytes",
                self.context_max_bytes,
                request.content.len(),
            ),
        ] {
            if let Some(limit) = limit.filter(|&limit| actual > limit) {
                return Err(RunError::new(
                    RunErrorCode::InvalidRequest,
                    format!("{name}={limit} bytes, actual={actual} bytes"),
                ));
            }
        }
        Ok(())
    }

    pub fn configure_algorithm(&self, command: &mut tokio::process::Command) {
        for (name, value) in [
            (
                "XGOVERNOR_HOST_OPERATION_TIMEOUT_MS",
                self.host_operation_timeout_ms,
            ),
            (
                "XGOVERNOR_EVALUATION_TIMEOUT_SECS",
                self.evaluation_timeout_s,
            ),
            (
                "XGOVERNOR_TASK_OPERATION_TIMEOUT_MS",
                self.task_operation_timeout_ms,
            ),
            (
                "XGOVERNOR_CANDIDATE_FILE_MAX_BYTES",
                self.candidate_file_max_bytes,
            ),
            (
                "XGOVERNOR_CANDIDATE_FILE_MAX_CHARS",
                self.candidate_file_max_chars,
            ),
            ("XGOVERNOR_CANDIDATE_MAX_CHARS", self.candidate_max_chars),
            (
                "XGOVERNOR_SELECTION_MODEL_TIMEOUT_MS",
                self.selection_model_timeout_ms,
            ),
            ("XGOVERNOR_SELECTION_MAX_CHARS", self.selection_max_chars),
            (
                "XGOVERNOR_TRANSIENT_RETRIES",
                self.transient_retries.map(u64::from),
            ),
        ] {
            if let Some(value) = value {
                command.env(name, value.to_string());
            }
        }
        if let Some(value) = std::env::var_os("XIAOO_MCTS_TOKEN_FUSE_LIMIT") {
            command.env("XIAOO_MCTS_TOKEN_FUSE_LIMIT", value);
        }
    }

    pub fn operation_timeout_ms(
        &self,
        method: &str,
        job_timeout_ms: Option<u64>,
        remaining_ms: Option<u64>,
    ) -> Option<u64> {
        let limit = match method {
            "host.agent_turn" | "host.exec" => job_timeout_ms,
            _ => self.host_operation_timeout_ms,
        };
        min_limit(limit, remaining_ms).map(|limit| limit.max(1))
    }
}
