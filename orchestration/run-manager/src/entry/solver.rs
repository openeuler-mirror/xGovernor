use std::{
    ffi::OsStr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use orchestration_contract::run::{RunError, RunErrorCode};
use platform_agent_acp::{AcpRuntime, TerminalLimits, ToolLimits};
use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::{AgentRuntime, ExecutionFailureKind, RuntimeError};
use platform_execution::{
    admit_executable, AdmittedExecutable, VersionRequirement, EXECUTABLE_PROBE_TIMEOUT,
};
use xg_opencode_acp::{OpenCodeAgent, MIN_OPENCODE_VERSION};

use crate::{config::*, Result};

fn executable(kind: SolverAgentKind, path: Option<&OsStr>) -> Option<PathBuf> {
    path.into_iter()
        .flat_map(std::env::split_paths)
        .map(|directory| directory.join(kind.command()))
        .find(|path| {
            path.metadata()
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
        .and_then(|path| std::path::absolute(path).ok())
}

fn select(
    explicit: Option<SolverAgentKind>,
    configured: Option<SolverAgentKind>,
    path: Option<&OsStr>,
) -> Result<(SolverAgentKind, PathBuf)> {
    if let Some(kind) = explicit.or(configured) {
        return executable(kind, path)
            .map(|path| (kind, path))
            .ok_or_else(|| {
                RunError::new(
                    RunErrorCode::BackendUnavailable,
                    format!(
                        "{} was not found on PATH. Install it or run xg-go setup.",
                        kind.label()
                    ),
                )
                .into()
            });
    }
    [SolverAgentKind::Opencode, SolverAgentKind::Xiaoo]
        .into_iter()
        .find_map(|kind| executable(kind, path).map(|path| (kind, path)))
        .ok_or_else(|| {
            RunError::new(
                RunErrorCode::BackendUnavailable,
                "Install OpenCode or xiaoO on PATH, or run xg-go setup.",
            )
            .into()
        })
}

pub(super) async fn admit(
    explicit: Option<SolverAgentKind>,
    configured: Option<SolverAgentKind>,
    path: Option<&OsStr>,
) -> Result<SolverIdentity> {
    let (kind, executable) = select(explicit, configured, path)?;
    let mut identity = SolverIdentity {
        kind,
        executable,
        version: None,
        build_commit: None,
    };
    let admitted = admit_installation(&identity).await?;
    identity.executable = admitted.path;
    if kind == SolverAgentKind::Opencode {
        identity.version = Some(admitted.identity.version);
        identity.build_commit = admitted.identity.build_commit;
    }
    Ok(identity)
}

// Reaping a run without a recorded solver does not launch a process.
pub(super) fn cleanup_identity() -> SolverIdentity {
    SolverIdentity {
        kind: SolverAgentKind::Opencode,
        executable: "opencode".into(),
        version: None,
        build_commit: None,
    }
}

pub(super) async fn verify(identity: &SolverIdentity) -> Result<()> {
    if identity.kind == SolverAgentKind::Opencode
        && identity.version.as_deref().is_some_and(|version| {
            !VersionRequirement::AtLeast(MIN_OPENCODE_VERSION.into()).satisfied_by(version)
                || identity.build_commit.is_some()
        })
    {
        return Err(RunError::new(
            RunErrorCode::BackendUnavailable,
            "Recorded OpenCode version or build commit is unsupported",
        )
        .into());
    }
    admit_installation(identity).await?;
    Ok(())
}

async fn admit_installation(identity: &SolverIdentity) -> Result<AdmittedExecutable> {
    let adapter = runtime(identity, None, &Default::default(), None);
    let probe = adapter
        .executable_probe()
        .map_err(|error| RunError::new(RunErrorCode::BackendUnavailable, format!("{error:?}")))?;
    let admitted = admit_executable(probe, None, Instant::now() + EXECUTABLE_PROBE_TIMEOUT)
        .await
        .map_err(|error| {
            let mut message = error.message;
            if error.kind == ExecutionFailureKind::NotFound {
                message.push_str(match identity.kind {
                    SolverAgentKind::Opencode => {
                        ". Install OpenCode on PATH (check with command -v opencode)"
                    }
                    SolverAgentKind::Xiaoo => {
                        ". Install xiaoO with ACP support on PATH (check with command -v xiaoo)"
                    }
                });
            }
            RunError::new(RunErrorCode::BackendUnavailable, message)
        })?;
    Ok(admitted)
}

fn agent_error(input: String) -> String {
    // A provider may echo a bare credential without its field name.
    let secrets: Vec<_> = std::env::vars_os()
        .filter(|(name, _)| {
            let name = name.to_string_lossy().to_ascii_lowercase();
            ["key", "token", "secret", "auth", "pass", "credential"]
                .iter()
                .any(|part| name.contains(part))
        })
        .filter_map(|(_, value)| value.into_string().ok())
        .collect();
    crate::redaction::text(input, &secrets)
}

pub(super) fn runtime(
    identity: &SolverIdentity,
    run_directory: Option<&Path>,
    limits: &crate::limits::Limits,
    run: Option<&orchestration_contract::run::RunConfig>,
) -> Arc<dyn AgentRuntime> {
    let limits = limits.agent();
    let effective = limits.with_tool_environment(|name| std::env::var_os(name));
    let search_entries = effective.as_ref().ok().and_then(|l| l.search_entries);
    let tools = effective
        .map(|limits| ToolLimits {
            terminal: TerminalLimits {
                timeout_ms: limits.command_timeout_ms(None),
                output: limits.terminal_output_limit(),
            },
            read_lines: limits.read_lines,
            tool_output_bytes: limits.tool_output_bytes,
        })
        .map_err(|message| RuntimeError::InvalidRequest {
            code: "invalid_tool_limits".into(),
            message,
        });
    match identity.kind {
        SolverAgentKind::Opencode => {
            let models = run
                .map(|run| &run.algorithm)
                .filter(|algorithm| {
                    orchestration_contract::algorithm(&algorithm.namespace).is_some()
                })
                .and_then(|algorithm| algorithm.parameters.get("roles"))
                .and_then(|v| v.as_object())
                .into_iter()
                .flat_map(|r| r.values())
                .filter_map(|role| role["model"].as_str());
            let mut agent = OpenCodeAgent::new(&identity.executable)
                .with_role_models(models)
                .with_search_entries(search_entries);
            if let Some(model) = run.and_then(|run| run.opencode_model.as_ref()) {
                agent = agent.with_model(&model.provider_id, &model.id, model.variant.as_deref());
            }
            let agent = match run_directory {
                Some(directory) => agent.with_run_directory(directory),
                None => agent,
            };
            Arc::new(AcpRuntime::for_solver(agent, tools, agent_error))
        }
        SolverAgentKind::Xiaoo => {
            let agent = XiaooRuntime::with_executable(&identity.executable).with_limits(limits);
            Arc::new(AcpRuntime::for_solver(agent, tools, agent_error))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[test]
    fn selection_prefers_override_then_config_then_available_default() -> Result<()> {
        use SolverAgentKind::{Opencode, Xiaoo};

        let directory = tempfile::tempdir()?;
        let path = Some(directory.path().as_os_str());
        let opencode = directory.path().join("opencode");
        let xiaoo = directory.path().join("xiaoo");
        write_fixture(&opencode)?;
        write_fixture(&xiaoo)?;
        assert_eq!(select(Some(Xiaoo), Some(Opencode), path)?.0, Xiaoo);
        assert_eq!(select(Some(Opencode), Some(Xiaoo), path)?.0, Opencode);
        assert_eq!(select(None, Some(Xiaoo), path)?.0, Xiaoo);
        assert_eq!(select(None, None, path)?.0, Opencode);
        fs::remove_file(opencode)?;
        assert_eq!(select(None, None, path)?.0, Xiaoo);
        for (explicit, configured) in [(Some(Opencode), Some(Xiaoo)), (None, Some(Opencode))] {
            let error = select(explicit, configured, path).unwrap_err();
            assert_eq!(
                error.downcast_ref::<RunError>().map(|e| e.code),
                Some(RunErrorCode::BackendUnavailable)
            );
        }
        fs::remove_file(xiaoo)?;
        let error = select(None, None, path).unwrap_err();
        assert_eq!(
            error.downcast_ref::<RunError>().map(|e| e.code),
            Some(RunErrorCode::BackendUnavailable)
        );
        Ok(())
    }

    #[tokio::test]
    async fn executable_admission_checks_both_solvers() -> Result<()> {
        use crate::entry::tests::ACP_PROBE;
        use std::{os::unix::fs::symlink, time::Duration};
        use SolverAgentKind::{Opencode, Xiaoo};

        let root = tempfile::tempdir()?;
        let path = root.path();
        let wrapper = path.join("xg-opencode-acp");
        write_fixture(&wrapper)?;
        for kind in [Opencode, Xiaoo] {
            let executable = path.join(kind.command());
            let identity = SolverIdentity {
                kind,
                executable: executable.clone(),
                version: None,
                build_commit: None,
            };
            let error = verify(&identity).await.unwrap_err().to_string();
            assert!(
                error.contains(&format!("command -v {}", kind.command())),
                "{error}"
            );

            let probe = |program: &Path| -> Box<dyn AgentRuntime> {
                match kind {
                    Opencode => Box::new(AcpRuntime::new(
                        OpenCodeAgent::new(program).with_wrapper(wrapper.clone()),
                    )),
                    Xiaoo => Box::new(AcpRuntime::new(XiaooRuntime::with_executable(program))),
                }
            };
            let relative = probe(Path::new(kind.command()));
            let deadline = || Instant::now() + EXECUTABLE_PROBE_TIMEOUT;
            let error = admit_executable(relative.executable_probe().unwrap(), None, deadline())
                .await
                .unwrap_err();
            assert_eq!(error.kind, ExecutionFailureKind::InvalidRequest);

            let target = path.join(format!("{}-bin", kind.command()));
            write_fixture(&target)?;
            symlink(&target, &executable)?;
            let runtime = probe(&executable);
            let probe = runtime.executable_probe().unwrap();
            fs::write(&target, "#!/bin/sh\nexec sleep 30\n")?;
            let error = admit_executable(probe, None, Instant::now() + Duration::from_secs(1))
                .await
                .unwrap_err();
            assert_eq!(
                error.kind,
                ExecutionFailureKind::DeadlineExceeded,
                "{kind:?}"
            );

            let (bad, good, rejection) = match kind {
                Opencode => (
                    "#!/bin/sh\necho 'opencode v2.2.6'\n".into(),
                    "#!/bin/sh\necho 'opencode v2.4.0'\n".into(),
                    ExecutionFailureKind::BindingConflict,
                ),
                Xiaoo => (
                    ACP_PROBE.replace("MODE", "controlled-text"),
                    ACP_PROBE.replace("MODE", "controlled-coding"),
                    ExecutionFailureKind::WorkerUnavailable,
                ),
            };
            fs::write(&target, bad)?;
            assert_eq!(
                admit_executable(probe, None, deadline())
                    .await
                    .unwrap_err()
                    .kind,
                rejection
            );
            assert!(admit(Some(kind), None, Some(path.as_os_str()))
                .await
                .is_err());
            fs::write(&target, good)?;
            let admitted = admit_executable(probe, None, deadline()).await.unwrap();
            assert_eq!(admitted.path, target.canonicalize()?);
            assert_eq!(
                admitted.identity.version,
                if kind == Opencode { "2.4.0" } else { "" }
            );
            assert_eq!(admitted.identity.build_commit, None);
        }
        Ok(())
    }

    fn write_fixture(path: &Path) -> Result<()> {
        fs::write(path, "#!/bin/sh\n")?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        Ok(())
    }
}
