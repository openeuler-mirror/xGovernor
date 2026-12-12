use super::*;

pub(super) struct XiaooStart {
    pub runtime_id: String,
    pub workspace: RuntimeWorkspace,
    pub binding: DeploymentBinding,
    pub snapshot: Option<Snapshot>,
    pub coding: bool,
    pub options: SessionOptions,
    pub config: String,
}

impl PreparedAgentStart for XiaooStart {}
impl VerifiedAgentState for Snapshot {}

impl XiaooStart {
    pub(super) fn prepare(
        request: &RuntimeStartRequest,
        snapshot: Option<Snapshot>,
        limits: AgentLimits,
    ) -> Result<Self, RuntimeError> {
        let limits = limits
            .validate()
            .map_err(invalid)?
            .with_tool_environment(|name| std::env::var_os(name))
            .map_err(|error| invalid(&error))?;
        verify_binding(Some(&request.binding), &request.binding)
            .map_err(|_| configuration_conflict())?;
        if let Some(saved) = &snapshot {
            verify_binding(saved.binding.as_ref(), &request.binding)
                .map_err(|_| configuration_conflict())?;
        }
        let settings = Settings::read(&request.ext)?;
        if let Some(policy) = &settings.tool_policy {
            policy.validate_categories()?;
        }
        if settings.tools_denied() && snapshot.as_ref().is_some_and(|state| state.coding) {
            return Err(unsupported("xiaoo_checkpoint_tool_policy_conflict"));
        }
        let coding = snapshot
            .as_ref()
            .map_or(!settings.tools_denied(), |state| state.coding);
        let options = match &snapshot {
            Some(saved) => saved.options.clone(),
            None => SessionOptions::new(&settings, coding)?,
        };
        let config = policy::launch_config(
            options.role.as_ref(),
            coding,
            options.interactive,
            limits,
            "preauthorized",
        )?;
        if snapshot.is_none() && request.workspace.metadata.get("url").is_some() && !coding {
            return Err(unsupported("xiaoo_git_workspace"));
        }
        Ok(Self {
            runtime_id: request.runtime_id.clone(),
            workspace: request.workspace.clone(),
            binding: request.binding.clone(),
            snapshot,
            coding,
            options,
            config,
        })
    }
}

fn invalid_material() -> RuntimeError {
    invalid("xiaoO received foreign startup material").into()
}

pub(super) struct XiaooDriver<'a>(pub &'a XiaooRuntime);

#[async_trait]
impl ExecutableProbe for XiaooDriver<'_> {
    fn executable_path(&self) -> &Path {
        self.0.executable_path()
    }

    async fn probe_executable(
        &self,
        deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        self.0.probe_executable(deadline).await
    }
}

#[async_trait]
impl AgentDriver for XiaooDriver<'_> {
    fn runtime_kind(&self) -> &str {
        EXT_NAMESPACE
    }

    fn capabilities(&self) -> RuntimeCapabilities {
        let mut features = AgentRuntime::capabilities(self.0);
        features.extend([
            RuntimeCapability::Interaction,
            RuntimeCapability::RecentTurnTexts,
        ]);
        RuntimeCapabilities {
            features,
            cancel_reuse: CancelReuse::AfterConfirmedCleanup,
            checkpoint: CheckpointCapability::Inline,
        }
    }

    async fn prepare_start(
        &self,
        request: &AdmissionRequest<'_>,
        restore: Option<Box<dyn VerifiedAgentState>>,
        _deadline: Instant,
    ) -> Result<PreparedAdmission, RuntimeError> {
        let snapshot = restore
            .map(|state| {
                (state as Box<dyn std::any::Any + Send + Sync>)
                    .downcast::<Snapshot>()
                    .map(|state| *state)
                    .map_err(|_| invalid_material())
            })
            .transpose()?;
        if snapshot.is_some() != request.start.state.is_some() {
            return Err(invalid_material());
        }
        let material = XiaooStart::prepare(request.start, snapshot, self.0.limits)?;
        if material.coding
            && (request.start.workspace.access != RuntimeWorkspaceAccess::ReadWrite
                || request.start.binding.version == 1
                    && !matches!(
                        request.start.binding.backend.as_str(),
                        E2B_BACKEND_ID | DOCKER_BACKEND_ID | WORKTREE_BACKEND_ID
                    ))
        {
            return Err(unsupported("xiaoo_isolated_tool_delegation"));
        }
        let mut features = AgentDriver::capabilities(self);
        if !(material.coding && material.options.interactive) {
            features.features.remove(&RuntimeCapability::Interaction);
        }
        Ok(PreparedAdmission {
            features,
            model_probe: ModelProbeTarget::AgentManaged,
            probe_key: None,
            material: Box::new(material),
        })
    }

    async fn verify_restore_state(
        &self,
        request: &AdmissionRequest<'_>,
        state: &RuntimeStateSnapshot,
        _deadline: Instant,
    ) -> Result<Box<dyn VerifiedAgentState>, RuntimeError> {
        let snapshot = Snapshot::decode(state)?;
        verify_binding(snapshot.binding.as_ref(), &request.start.binding)
            .map_err(|_| configuration_conflict())?;
        let root = if snapshot.coding {
            request.start.workspace.root.as_str()
        } else {
            "/workspace"
        };
        if snapshot.logical_root != root || !snapshot.conversation["messages"].is_array() {
            return Err(state_error("invalid xiaoO checkpoint root or history"));
        }
        Ok(Box::new(snapshot))
    }

    async fn start(
        &self,
        material: Box<dyn PreparedAgentStart>,
        context: DriverExecutionContext,
    ) -> Result<(), RuntimeError> {
        let prepared = (material as Box<dyn std::any::Any + Send + Sync>)
            .downcast::<XiaooStart>()
            .map_err(|_| invalid_material())?;
        let id = prepared.runtime_id.clone();
        platform_agent_support::validate_start_credential(
            &*context.credential,
            &id,
            context.generation,
        )?;
        if self.0.sessions.read().await.contains_key(&id) {
            return Err(RuntimeError::Conflict {
                code: "runtime_exists".into(),
                message: "xiaoO runtime ID already in use".into(),
            });
        }
        let session = self
            .0
            .launch_prepared(*prepared, context.operation_backend)
            .await?;
        self.0.sessions.write().await.insert(id, Arc::new(session));
        Ok(())
    }

    async fn attach(
        &self,
        runtime_id: &str,
        context: DriverExecutionContext,
    ) -> Result<(), RuntimeError> {
        platform_agent_support::validate_start_credential(
            &*context.credential,
            runtime_id,
            context.generation,
        )?;
        AgentRuntime::attach(
            self.0,
            runtime_id,
            RuntimeExecutionContext {
                operation_backend: context.operation_backend,
                network_policy: context.network_policy,
            },
        )
        .await
    }

    async fn check_alive(&self, runtime_id: &str) -> Result<bool, RuntimeError> {
        AgentRuntime::check_alive(self.0, runtime_id).await
    }

    async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
        match AgentRuntime::stop(self.0, runtime_id).await {
            Err(RuntimeError::NotFound { .. }) => Ok(()),
            result => result,
        }
    }

    async fn answer_interaction(
        &self,
        request: RuntimeInteractionRequest,
    ) -> Result<(), RuntimeError> {
        AgentRuntime::answer_interaction(self.0, request).await
    }

    async fn recent_turn_texts(
        &self,
        runtime_id: &str,
        limit: usize,
    ) -> Result<Vec<RecentTurnText>, RuntimeError> {
        AgentRuntime::recent_turn_texts(self.0, runtime_id, limit).await
    }

    async fn export_state(&self, runtime_id: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        AgentRuntime::export_state(self.0, runtime_id).await
    }

    async fn export_checkpoint_state(
        &self,
        runtime_id: &str,
    ) -> Result<RuntimeStateSnapshot, RuntimeError> {
        AgentRuntime::export_state(self.0, runtime_id).await
    }
}
