use super::*;

pub(super) struct XiaooStart {
    pub runtime_id: String,
    pub workspace: RuntimeWorkspace,
    pub binding: DeploymentBinding,
    pub snapshot: Option<Snapshot>,
    pub selected: ResolvedModel,
    pub coding: bool,
    pub options: SessionOptions,
    pub config: String,
    pub credentials: Credentials,
    probe_config: String,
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
        let selected = request
            .model
            .clone()
            .ok_or_else(|| invalid("xiaoO requires a deployment model profile"))?;
        let model = Model::from_deployment(&selected)?;
        let settings = Settings::read(&request.ext)?;
        if settings.tools_enabled == Some(false)
            && snapshot.as_ref().is_some_and(|state| state.coding)
        {
            return Err(unsupported("xiaoo_checkpoint_tool_policy_conflict"));
        }
        let coding = snapshot
            .as_ref()
            .map_or(settings.tools_enabled != Some(false), |state| state.coding);
        let options = match &snapshot {
            Some(saved) => saved.options.clone(),
            None => SessionOptions::new(&settings, coding)?,
        };
        let (config, credentials) = model::launch_config(
            &model,
            &options.reasoning,
            options.role.as_ref(),
            coding,
            options.interactive,
            limits,
        )?;
        let (probe_config, _) = model::launch_config(
            &model,
            &options.reasoning,
            None,
            false,
            false,
            AgentLimits {
                steps: None,
                ..limits
            },
        )?;
        if snapshot
            .as_ref()
            .is_some_and(|state| model::protected(&state.conversation, &credentials))
        {
            return Err(state_error(
                "portable conversation contains a configured credential",
            ));
        }
        if snapshot.is_none() && request.workspace.metadata.get("url").is_some() && !coding {
            return Err(unsupported("xiaoo_git_workspace"));
        }
        Ok(Self {
            runtime_id: request.runtime_id.clone(),
            workspace: request.workspace.clone(),
            binding: request.binding.clone(),
            snapshot,
            selected,
            coding,
            options,
            config,
            credentials,
            probe_config,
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
        let identity = self.0.probe_executable(deadline).await?;
        wire::verify_executable_identity(&identity)?;
        Ok(identity)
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
            RuntimeCapability::ModelDescription,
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
                        E2B_BACKEND_ID | DOCKER_BACKEND_ID
                    ))
        {
            return Err(unsupported("xiaoo_isolated_tool_delegation"));
        }
        let mut features = AgentDriver::capabilities(self);
        if !(material.coding && material.options.interactive) {
            features.features.remove(&RuntimeCapability::Interaction);
        }
        let model = &material.selected;
        let probe_key = platform_agent_support::model_probe_key(
            &material.binding,
            (&model.api_base, &model.model, model.api),
            ("xiaoo", &material.probe_config),
            ("deployment", model.credential.as_bytes()),
        );
        Ok(PreparedAdmission {
            features,
            model_probe: ModelProbeTarget::Configured,
            probe_key,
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

    async fn probe_model(
        &self,
        material: &dyn PreparedAgentStart,
        deadline: Instant,
    ) -> ModelProbeResult {
        let result = async {
            let material = (material as &dyn std::any::Any)
                .downcast_ref::<XiaooStart>()
                .ok_or_else(invalid_material)?;
            let root = private_acp_config(&material.probe_config).await?;
            let mut wire = Wire::spawn(self.0, root.path(), &material.credentials).await?;
            let result = platform_agent_support::process::run_probe(
                &mut wire,
                deadline,
                async |wire| {
                    wire.initialize(false, false).await?;
                    wire.probe().await
                },
                Wire::finish_probe,
            )
            .await?;
            result.map_err(|_| RuntimeError::DeadlineExceeded {
                message: "xiaoO model probe timed out".into(),
            })?
        }
        .await;
        match result {
            Ok(()) => ModelProbeResult::Verified,
            Err(error) => ModelProbeResult::Rejected {
                kind: ProbeRejection::Unclassified,
                error,
            },
        }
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

    async fn describe_llm(
        &self,
        runtime_id: &str,
    ) -> Result<Option<ResolvedLlmDescriptor>, RuntimeError> {
        AgentRuntime::describe_llm(self.0, runtime_id).await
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acp_limits_are_omitted_or_mapped_from_the_deployment() {
        let mut model = ResolvedModel {
            profile: "solver".into(),
            revision: 1,
            provider: "deepseek".into(),
            model: "example".into(),
            api: LlmApi::OpenaiCompletions,
            api_base: "https://models.invalid/v1".into(),
            capabilities: None,
            credential: ModelCredential::new(b"test-model-credential".to_vec()),
        };
        let start = |model: &ResolvedModel, ext| RuntimeStartRequest {
            runtime_id: "solver".into(),
            conversation_id: "solver".into(),
            sender_id: "test".into(),
            workspace: RuntimeWorkspace {
                workspace_id: "branch".into(),
                root: "/workspace".into(),
                access: RuntimeWorkspaceAccess::ReadWrite,
                revision: None,
                metadata: Value::Null,
            },
            state: None,
            model: Some(model.clone()),
            binding: platform_deployment::model::deployment_binding(
                Some(model),
                "e2b",
                None,
                &Value::Null,
            ),
            ext,
        };
        let prepared = XiaooStart::prepare(
            &start(&model, Default::default()),
            None,
            AgentLimits::default(),
        )
        .unwrap();
        let config: Value = toml::from_str(&prepared.config).unwrap();
        assert!(config["models"]["active"].get("max_tokens").is_none());
        assert!(config["roles"].get("session").is_none());
        assert!(config.get("limits").is_none());
        assert!(config["delegation"].get("bash_timeout_ms").is_none());

        model.capabilities = Some(LlmCapabilities {
            max_tokens: Some(4096),
            ..Default::default()
        });
        let request = start(&model, [("xiaoo".into(), json!({"max_turns":8}))].into());
        let prepared = XiaooStart::prepare(
            &request,
            None,
            AgentLimits {
                steps: Some(5),
                model_timeout_s: Some(10),
                command_timeout_s: Some(20),
                transient_retries: Some(0),
                ..Default::default()
            },
        )
        .unwrap();
        let config: Value = toml::from_str(&prepared.config).unwrap();
        assert_eq!(config["models"]["active"]["max_tokens"], 4096);
        assert_eq!(config["roles"]["session"]["max_turns"], 5);
        assert_eq!(prepared.options.role.unwrap().max_turns, Some(8));
        assert_eq!(
            config["limits"],
            json!({"llm_attempt_timeout_ms":10000,"retry_count":0})
        );
        assert!(config["delegation"].get("bash_timeout_ms").is_none());
        assert!(config["delegation"].get("grep_timeout_ms").is_none());
        assert_eq!(
            Model::from_deployment(&model)
                .unwrap()
                .descriptor()
                .capabilities
                .unwrap()
                .max_tokens,
            Some(4096)
        );
    }
}
