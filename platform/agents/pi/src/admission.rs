use super::*;
use platform_agent_support::{
    process::{private_tempdir, run_probe, ProcessGroup},
    validate_start_credential,
};
use platform_contracts_agent::*;
use std::{any::Any, process::Stdio, time::Instant};

pub(super) struct PiDriver<'a>(pub &'a PiRuntime);
struct PiStart {
    request: RuntimeStartRequest,
    restore: Option<PiPersistedState>,
    model: Option<PiLlmConfig>,
}
impl PreparedAgentStart for PiStart {}
impl VerifiedAgentState for PiPersistedState {}

fn invalid(message: &str) -> RuntimeError {
    RuntimeError::InvalidRequest {
        code: "pi_admission".into(),
        message: message.into(),
    }
}

#[async_trait]
impl ExecutableProbe for PiDriver<'_> {
    fn executable_path(&self) -> &Path {
        &self.0.pi_executable
    }

    async fn probe_executable(
        &self,
        deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        let runtime = self.0;
        for path in [
            runtime.worker_executable.clone(),
            runtime.extension_dir.join("index.ts"),
            runtime.extension_dir.join("probe.ts"),
        ] {
            if !path.is_absolute() || !path.is_file() {
                return Err(invalid(
                    "Pi worker and extension files must come from a trusted installation",
                ));
            }
        }
        let root = private_tempdir("pi-install-", None)
            .map_err(|_| invalid("Cannot prepare Pi install probe"))?;
        let mut command = worker::isolated_pi_command(
            self.executable_path(),
            root.path(),
            runtime.node_bin.as_ref().map(|p| p.path()),
        )
        .map_err(|_| invalid("Cannot configure Pi install probe"))?;
        command
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = ControlledChild::spawn(&mut command, ProcessGroup::Own)
            .map_err(|_| invalid("Cannot start Pi install probe"))?;
        use tokio::io::AsyncReadExt;
        let mut output = Vec::new();
        let version = run_probe(
            &mut child,
            deadline,
            async |child| {
                let output_pipe = child.stdout.take().expect("piped version output");
                output_pipe.take(257).read_to_end(&mut output).await?;
                child.wait().await
            },
            ControlledChild::reap_probe,
        )
        .await?;
        if version.is_err() {
            return Err(RuntimeError::DeadlineExceeded {
                message: "Pi version probe timed out".into(),
            });
        }
        if !matches!(version, Ok(Ok(status)) if status.success()) || output.len() > 256 {
            return Err(invalid("Pi version probe failed"));
        }
        if output.strip_suffix(b"\n") != Some(version::SUPPORTED_VERSION.as_bytes()) {
            return Err(invalid("Unsupported Pi version"));
        }
        let config = worker::PiWorkerConfig {
            limits: Default::default(),
            runtime_id: "install-probe".into(),
            executable: runtime.pi_executable.clone(),
            extension_dir: runtime.extension_dir.clone(),
            node_bin: runtime.node_bin.as_ref().map(|p| p.path().into()),
            session_dir: root.path().into(),
            resume_session_file: None,
            bridge_url: runtime.bridge.base_url(),
            // The extension requires a token. This one is never registered.
            bridge_token: Uuid::new_v4().to_string(),
            workspace_root: root.path().to_string_lossy().into(),
            llm: None,
        };
        let (mut child, _, _) =
            worker::spawn_worker_process(&runtime.worker_executable, &config, Some(deadline))
                .await?;
        child.reap_probe(deadline).await?;
        Ok(ExecutableIdentity {
            version: version::SUPPORTED_VERSION.into(),
            build_commit: None,
        })
    }
}

#[async_trait]
impl AgentDriver for PiDriver<'_> {
    fn runtime_kind(&self) -> &str {
        "pi"
    }

    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            features: self
                .0
                .capabilities()
                .into_iter()
                .chain([
                    RuntimeCapability::ModelDescription,
                    RuntimeCapability::RecentTurnTexts,
                ])
                .collect(),
            cancel_reuse: CancelReuse::AfterConfirmedCleanup,
            checkpoint: CheckpointCapability::AdapterResources,
        }
    }

    async fn verify_restore_state(
        &self,
        request: &AdmissionRequest<'_>,
        state: &RuntimeStateSnapshot,
        _: Instant,
    ) -> Result<Box<dyn VerifiedAgentState>, RuntimeError> {
        let state = PiPersistedState::from_opaque(state)?;
        verify_pi_binding(state.binding.as_ref(), &request.start.binding)?;
        match &state.checkpoint {
            Some(snapshot) if request.restore_mode == Some(RestoreMode::InheritHistory) => {
                snapshot.role.validate()?;
                if state.binding.is_some()
                    && (snapshot.llm_config.is_some() || snapshot.llm_config_ref.is_some())
                {
                    return Err(invalid(
                        "Managed Pi checkpoint contains private model configuration",
                    ));
                }
            }
            None if request.restore_mode == Some(RestoreMode::Resume) => {
                let dir = self
                    .0
                    .live_session_dir(&request.start.runtime_id, &state)
                    .await?;
                if state.binding.is_some() {
                    PiRuntime::verify_live_model_state(&dir).await?;
                }
            }
            _ => return Err(invalid("Pi restore mode does not match its state")),
        }
        Ok(Box::new(state))
    }

    async fn prepare_start(
        &self,
        request: &AdmissionRequest<'_>,
        state: Option<Box<dyn VerifiedAgentState>>,
        _: Instant,
    ) -> Result<PreparedAdmission, RuntimeError> {
        if request.purpose == AdmissionPurpose::ReplaceWorker {
            return Err(RuntimeError::UnsupportedCapability {
                capability: "replace_worker".into(),
            });
        }
        let start = request.start;
        session_directory::validate_runtime_id(&start.runtime_id)?;
        if start.state.is_none() {
            read_pi_runtime_ext(&start.ext)?;
        }
        let state = state
            .map(|state| {
                (state as Box<dyn Any + Send + Sync>)
                    .downcast::<PiPersistedState>()
                    .map(|state| *state)
                    .map_err(|_| invalid("Foreign Pi restore state"))
            })
            .transpose()?;
        let mut model = deployment_model(start.model.as_ref())?;
        if model.is_none() && start.binding.version == 0 {
            if let Some(state) = &state {
                model = match &state.checkpoint {
                    Some(snapshot) if snapshot.llm_config_ref.is_some() => {
                        let bytes = session_directory::checkpoint_credentials::read(
                            &self.0.pi_session_root,
                            snapshot.llm_config_ref.as_deref().unwrap(),
                        )
                        .map_err(|_| invalid("Pi checkpoint credential unavailable"))?;
                        Some(
                            serde_json::from_slice(&bytes).map_err(|_| {
                                invalid("Invalid Pi checkpoint model configuration")
                            })?,
                        )
                    }
                    Some(snapshot) => snapshot.llm_config.clone(),
                    None => {
                        load_llm_config(&self.0.live_session_dir(&start.runtime_id, state).await?)
                            .await?
                    }
                };
                if let Some(config) = model.as_mut() {
                    if let Some(name) = config.credential_source.strip_prefix("env:") {
                        config.api_key = Some(
                            std::env::var(name)
                                .map_err(|_| invalid("Pi model credential unavailable"))?,
                        );
                    }
                }
            }
        }
        let target = if model.is_some() {
            ModelProbeTarget::Configured
        } else {
            ModelProbeTarget::Unconfigured
        };
        let probe_key = model.as_ref().and_then(|model| {
            let endpoint = model.api_base.as_deref()?;
            let protocol = model.api.unwrap_or(LlmApi::OpenaiCompletions);
            let credential = model.api_key.as_deref()?.as_bytes();
            platform_agent_support::model_probe_key(
                &start.binding,
                (endpoint, &model.model, protocol),
                (
                    "pi",
                    &model.provider,
                    &model.capabilities,
                    &self.0.extension_dir,
                ),
                (&model.credential_source, credential),
            )
        });
        let mut request_start = start.clone();
        request_start.model = None;
        Ok(PreparedAdmission {
            features: self.capabilities(),
            model_probe: target,
            probe_key,
            material: Box::new(PiStart {
                request: request_start,
                restore: state,
                model,
            }),
        })
    }

    async fn probe_model(
        &self,
        material: &dyn PreparedAgentStart,
        deadline: Instant,
    ) -> ModelProbeResult {
        let reject = |kind, error| ModelProbeResult::Rejected { kind, error };
        let Some(model) = (material as &dyn Any)
            .downcast_ref::<PiStart>()
            .and_then(|start| start.model.as_ref())
        else {
            return reject(
                ProbeRejection::Configuration,
                invalid("No configured Pi model to probe"),
            );
        };
        let runtime = self.0;
        let Err(error) = worker::probe_llm(
            &runtime.pi_executable,
            &runtime.extension_dir,
            runtime.node_bin.as_ref().map(|dir| dir.path()),
            model,
            deadline,
        )
        .await
        else {
            return ModelProbeResult::Verified;
        };
        if let RuntimeError::InvalidRequest { code, .. } = &error {
            let transient = |kind| ModelProbeResult::Transient {
                kind,
                retry_after: None,
                error: error.clone(),
            };
            return match code.as_str() {
                "llm_auth" => reject(ProbeRejection::Authentication, error),
                "llm_model" => reject(ProbeRejection::ModelUnavailable, error),
                "llm_config" => reject(ProbeRejection::Configuration, error),
                "llm_connection" => transient(ProbeTransient::Connection),
                "llm_timeout" => transient(ProbeTransient::Deadline),
                "llm_rate_limit" => transient(ProbeTransient::RateLimited),
                "llm_unavailable" => transient(ProbeTransient::ProviderUnavailable),
                _ => reject(ProbeRejection::Unclassified, error),
            };
        }
        reject(ProbeRejection::Unclassified, error)
    }

    async fn start(
        &self,
        material: Box<dyn PreparedAgentStart>,
        context: DriverExecutionContext,
    ) -> Result<(), RuntimeError> {
        let material = (material as Box<dyn Any + Send + Sync>)
            .downcast::<PiStart>()
            .map_err(|_| invalid("Foreign Pi startup material"))?;
        let id = &material.request.runtime_id;
        validate_start_credential(&*context.credential, id, context.generation)?;
        self.0
            .start_prepared(
                material.request,
                context.operation_backend,
                material.restore,
                material.model,
                true,
            )
            .await?;
        Ok(())
    }
}
