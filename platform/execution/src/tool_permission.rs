use platform_contracts_agent::{
    PermissionDecision, RuntimeError, RuntimeTurnRequest, ToolCategory, ToolEffect, ToolPermission,
    ToolPolicy,
};
use serde::Deserialize;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

pub struct PermissionQuery {
    pub run_id: String,
    pub branch_id: String,
    pub job_id: String,
    pub permission: ToolPermission,
    pub reply: oneshot::Sender<PermissionDecision>,
}

#[derive(Clone)]
pub struct PermissionBroker {
    pub sender: mpsc::Sender<PermissionQuery>,
    pub timeout: Option<Duration>,
}

tokio::task_local! {
    pub static PERMISSION_BROKER: Option<PermissionBroker>;
}

#[derive(Clone)]
pub struct ToolPolicyContext {
    run_id: String,
    branch_id: String,
    job_id: String,
    policy: ToolPolicy,
    broker: Option<PermissionBroker>,
}

impl ToolPolicyContext {
    pub fn from_turn(request: &RuntimeTurnRequest) -> Result<Self, RuntimeError> {
        #[derive(Default, Deserialize)]
        struct Config {
            run_id: String,
            policy: ToolPolicy,
        }
        let config: Config = request
            .ext
            .get("tool_policy")
            .map(Config::deserialize)
            .transpose()
            .map_err(|error| RuntimeError::InvalidRequest {
                code: "invalid_tool_policy".into(),
                message: error.to_string(),
            })?
            .unwrap_or_default();
        Ok(Self {
            run_id: config.run_id,
            branch_id: request.runtime_id.clone(),
            job_id: request.turn_id.clone(),
            policy: config.policy,
            broker: PERMISSION_BROKER.try_with(Clone::clone).ok().flatten(),
        })
    }

    pub async fn decide(&self, permission: ToolPermission) -> PermissionDecision {
        let effect = match permission.category {
            ToolCategory::Read => self.policy.read,
            ToolCategory::Write => self.policy.write,
            ToolCategory::Exec => self.policy.exec,
        };
        match effect {
            ToolEffect::Allow => PermissionDecision::Allow,
            ToolEffect::Deny => PermissionDecision::Reject,
            ToolEffect::Ask => self.ask(permission).await,
        }
    }

    async fn ask(&self, permission: ToolPermission) -> PermissionDecision {
        let Some(broker) = &self.broker else {
            return PermissionDecision::Reject;
        };
        let (reply, decision) = oneshot::channel();
        let query = PermissionQuery {
            run_id: self.run_id.clone(),
            branch_id: self.branch_id.clone(),
            job_id: self.job_id.clone(),
            permission,
            reply,
        };
        match crate::with_timeout(broker.timeout, async {
            broker.sender.send(query).await.ok()?;
            decision.await.ok()
        })
        .await
        {
            Ok(decision) => decision.unwrap_or(PermissionDecision::Reject),
            Err(_) => {
                tracing::debug!(job_id = self.job_id, "algorithm tool permission timed out");
                PermissionDecision::Reject
            }
        }
    }
}
