mod policy;
mod wire;

use async_trait::async_trait;
use platform_contracts_agent::{ExecutableIdentity, ExecutableProbe, RuntimeError, RuntimeUsage};
use platform_deployment::limits::AgentLimits;
use std::{
    path::{Path, PathBuf},
    time::Instant,
};
use wire::{Wire, EXPORT, IMPORT};

pub struct XiaooRuntime {
    executable: PathBuf,
    limits: AgentLimits,
}

impl Default for XiaooRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl XiaooRuntime {
    pub fn new() -> Self {
        Self::with_executable(
            std::env::var_os("XGOVERNOR_XIAOO_ACP")
                .map(PathBuf::from)
                .or_else(|| platform_agent_support::process::launcher_executable("xiaoo".as_ref()))
                .unwrap_or_else(|| PathBuf::from("xiaoo")),
        )
    }

    pub fn with_executable(executable: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            limits: AgentLimits::default(),
        }
    }

    pub fn with_limits(mut self, limits: AgentLimits) -> Self {
        self.limits = limits;
        self
    }
}

async fn private_acp_config(config: &str) -> Result<tempfile::TempDir, RuntimeError> {
    let root = platform_agent_support::process::private_tempdir("xiaoo-acp-", None)
        .map_err(|_| unavailable("cannot create private ACP runtime directory"))?;
    platform_agent_support::process::write_private_file(
        &root.path().join("acp.toml"),
        config.as_bytes(),
    )
    .await
    .map_err(|_| unavailable("cannot prepare ACP launcher configuration"))?;
    Ok(root)
}

#[async_trait]
impl platform_agent_acp::AcpAgent for XiaooRuntime {
    fn kind(&self) -> &str {
        "xiaoo"
    }

    fn probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Ok(self)
    }

    fn state_transfer(&self) -> Option<platform_agent_acp::AcpStateTransfer> {
        Some(platform_agent_acp::AcpStateTransfer::Extension {
            export: EXPORT,
            import: IMPORT,
        })
    }

    async fn prepare(
        &self,
        _: &Path,
        _: &str,
        _: &str,
    ) -> Result<platform_agent_acp::AcpCommand, RuntimeError> {
        let launch = Wire::launcher(self).await?;
        let config = policy::launch_config(self.limits)?;
        let root = private_acp_config(&config).await?;
        Ok(Box::new(move || launch(root.path())))
    }

    fn model_error(data: &serde_json::Value) -> platform_agent_acp::ModelError<'_> {
        let model = &data["modelError"];
        platform_agent_acp::ModelError {
            status: model["httpStatus"].as_u64(),
            timeout: model["timedOut"] == true,
            request: model["requestId"].as_str(),
            retryable: model["retryable"].as_bool(),
        }
    }

    fn reported_usage(
        reply: &platform_agent_acp::schema::PromptResponse,
    ) -> Option<(RuntimeUsage, bool)> {
        let usage = platform_agent_acp::TurnUsage::from_prompt(reply, Some(wire::USAGE));
        Some((usage.counts(), usage.complete))
    }
}

#[async_trait]
impl ExecutableProbe for XiaooRuntime {
    fn executable_path(&self) -> &Path {
        &self.executable
    }

    async fn probe_executable(
        &self,
        deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        let config = policy::launch_config(AgentLimits::default())?;
        let root = private_acp_config(&config).await?;
        let mut wire = Wire::spawn(self, root.path()).await?;
        platform_agent_support::process::run_probe(
            &mut wire,
            deadline,
            Wire::initialize,
            Wire::finish_probe,
        )
        .await?
        .map_err(|_| RuntimeError::DeadlineExceeded {
            message: "xiaoO ACP executable probe timed out".into(),
        })?
    }
}

fn unavailable(message: &str) -> RuntimeError {
    RuntimeError::WorkerUnavailable {
        message: message.into(),
        retryable: false,
    }
}
