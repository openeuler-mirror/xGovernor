use std::{
    ffi::OsStr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use orchestration_contract::run::{RunError, RunErrorCode};
use platform_agent_acp::AcpRuntime;
use platform_agent_opencode::{OpenCodeRuntime, MIN_OPENCODE_VERSION};
use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::{AgentRuntime, ExecutionFailureKind, RuntimeExtensions};
use platform_execution::{
    admit_executable, AdmittedExecutable, ExecutableRequirement, VersionRequirement,
    EXECUTABLE_PROBE_TIMEOUT,
};
use serde_json::json;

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
    let admitted = admit_installation(&identity, supported_installation(kind).as_ref()).await?;
    identity.executable = admitted.path;
    if kind == SolverAgentKind::Opencode {
        identity.version = Some(admitted.identity.version);
        identity.build_commit = admitted.identity.build_commit;
    }
    Ok(identity)
}

pub(super) fn legacy(backend: &BackendDescriptor) -> Result<SolverIdentity> {
    let executable = match (&backend.e2b, &backend.docker) {
        (Some(e2b), None) => &e2b.opencode_executable,
        (None, Some(docker)) => &docker.opencode_executable,
        _ => return Err("run has no recorded solver".into()),
    };
    Ok(legacy_opencode(executable))
}

pub(super) fn legacy_opencode(executable: &Path) -> SolverIdentity {
    SolverIdentity {
        kind: SolverAgentKind::Opencode,
        executable: executable.into(),
        version: None,
        build_commit: None,
    }
}

pub(super) async fn verify(identity: &SolverIdentity) -> Result<()> {
    let expected = supported_installation(identity.kind);
    if expected.as_ref().is_some_and(|expected| {
        identity.version.as_deref().is_some_and(|version| {
            !expected.version.satisfied_by(version)
                || identity.build_commit != expected.build_commit
        })
    }) {
        return Err(RunError::new(
            RunErrorCode::BackendUnavailable,
            "Recorded solver version or build commit is unsupported",
        )
        .into());
    }
    admit_installation(identity, expected.as_ref()).await?;
    Ok(())
}

fn supported_installation(kind: SolverAgentKind) -> Option<ExecutableRequirement> {
    (kind == SolverAgentKind::Opencode).then(|| ExecutableRequirement {
        version: VersionRequirement::AtLeast(MIN_OPENCODE_VERSION.into()),
        build_commit: None,
    })
}

async fn admit_installation(
    identity: &SolverIdentity,
    expected: Option<&ExecutableRequirement>,
) -> Result<AdmittedExecutable> {
    let adapter = runtime(identity, None, &Default::default(), None);
    let probe = adapter
        .executable_probe()
        .map_err(|error| RunError::new(RunErrorCode::BackendUnavailable, format!("{error:?}")))?;
    let admitted = admit_executable(probe, expected, Instant::now() + EXECUTABLE_PROBE_TIMEOUT)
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

pub(super) fn runtime(
    identity: &SolverIdentity,
    run_directory: Option<&Path>,
    limits: &crate::limits::Limits,
    run: Option<&orchestration_contract::run::RunConfig>,
) -> Arc<dyn AgentRuntime> {
    match identity.kind {
        SolverAgentKind::Opencode => {
            let models = run
                .map(|run| &run.algorithm)
                .filter(|algorithm| algorithm.namespace == "mcts")
                .and_then(|algorithm| algorithm.parameters.get("roles"))
                .and_then(|v| v.as_object())
                .into_iter()
                .flat_map(|r| r.values())
                .filter_map(|role| role["model"].as_str());
            let mut agent = OpenCodeRuntime::new(&identity.executable)
                .with_limits(limits.agent())
                .with_role_models(models);
            if let Some(model) = run.and_then(|run| run.opencode_model.as_ref()) {
                agent = agent.with_model(&model.provider_id, &model.id, model.variant.as_deref());
            }
            Arc::new(AcpRuntime::new(match run_directory {
                Some(directory) => agent.with_run_directory(directory),
                None => agent,
            }))
        }
        SolverAgentKind::Xiaoo => Arc::new(AcpRuntime::new(
            XiaooRuntime::with_caller_deadline(&identity.executable).with_limits(limits.agent()),
        )),
    }
}

pub(super) fn bootstrap(kind: SolverAgentKind) -> RuntimeExtensions {
    let mut extensions = RuntimeExtensions::default();
    if kind == SolverAgentKind::Xiaoo {
        let options = json!({
                "system_prompt": "Work only in the remote sandbox through the provided tools. Paths are sandbox paths. No user interaction or background execution is available.",
                "allow_interaction": false,
        });
        extensions.insert("xiaoo".into(), options);
    }
    extensions
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt, time::Duration};

    #[test]
    fn selection_prefers_override_then_config_then_available_default() -> Result<()> {
        use SolverAgentKind::{Opencode, Xiaoo};

        let directory = tempfile::tempdir()?;
        let path = Some(directory.path().as_os_str());
        let opencode = directory.path().join("opencode");
        let xiaoo = directory.path().join("xiaoo");
        write_fixture(&opencode, Opencode, "2.4.0", true)?;
        write_fixture(&xiaoo, Xiaoo, "9.9.9", true)?;
        assert_eq!(select(Some(Xiaoo), Some(Opencode), path)?.0, Xiaoo);
        assert_eq!(select(Some(Opencode), Some(Xiaoo), path)?.0, Opencode);
        assert_eq!(select(None, Some(Xiaoo), path)?.0, Xiaoo);
        assert_eq!(select(None, None, path)?.0, Opencode);
        fs::remove_file(opencode)?;
        assert_eq!(select(None, None, path)?.0, Xiaoo);
        for (explicit, configured) in [(Some(Opencode), Some(Xiaoo)), (None, Some(Opencode))] {
            let error = select(explicit, configured, path).unwrap_err();
            assert!(error.to_string().contains("OpenCode was not found on PATH"));
        }
        fs::remove_file(xiaoo)?;
        let error = select(None, None, path).unwrap_err();
        assert!(error.to_string().contains("Install OpenCode or xiaoO"));
        Ok(())
    }

    #[tokio::test]
    async fn executable_admission_rejects_invalid_installations_for_both_solvers() -> Result<()> {
        let root = tempfile::tempdir()?;
        let executable = root.path().join("solver");
        for kind in [SolverAgentKind::Opencode, SolverAgentKind::Xiaoo] {
            let expected = supported_installation(kind);
            let mut identity = legacy_opencode(Path::new("relative"));
            identity.kind = kind;
            for (path, rejection) in [
                (Path::new("relative"), ExecutionFailureKind::InvalidRequest),
                (&root.path().join("missing"), ExecutionFailureKind::NotFound),
                (&executable, ExecutionFailureKind::BindingConflict),
            ] {
                if rejection == ExecutionFailureKind::BindingConflict {
                    write_fixture(&executable, kind, "1.0.0", false)?;
                }
                identity.executable = path.into();
                let adapter = runtime(&identity, None, &Default::default(), None);
                let error = admit_executable(
                    adapter.executable_probe().unwrap(),
                    expected.as_ref(),
                    Instant::now() + EXECUTABLE_PROBE_TIMEOUT,
                )
                .await
                .unwrap_err();
                let rejection = if kind == SolverAgentKind::Xiaoo
                    && rejection == ExecutionFailureKind::BindingConflict
                {
                    ExecutionFailureKind::WorkerUnavailable
                } else {
                    rejection
                };
                assert_eq!(error.kind, rejection, "{kind:?}: {error:?}");
            }

            let missing = SolverIdentity {
                executable: root.path().join("missing"),
                ..identity.clone()
            };
            let error = verify(&missing).await.unwrap_err().to_string();
            let command = match kind {
                SolverAgentKind::Opencode => "command -v opencode",
                SolverAgentKind::Xiaoo => "command -v xiaoo",
            };
            assert!(error.contains(command), "{error}");
            let adapter = runtime(&identity, None, &Default::default(), None);
            let probe = adapter.executable_probe().unwrap();
            fs::write(&executable, "#!/bin/sh\nexec sleep 30\n")?;
            let error = admit_executable(
                probe,
                expected.as_ref(),
                Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind,
                ExecutionFailureKind::DeadlineExceeded,
                "{kind:?}"
            );

            let version = match kind {
                SolverAgentKind::Opencode => {
                    identity.version = Some(MIN_OPENCODE_VERSION.into());
                    "2.4.0"
                }
                SolverAgentKind::Xiaoo => "9.9.9",
            };
            write_fixture(&executable, kind, version, true)?;
            verify(&identity).await?;
            let admitted = admit_installation(&identity, expected.as_ref()).await?;
            assert_eq!(admitted.path, executable.canonicalize()?);
            assert_eq!(
                admitted.identity.version,
                if kind == SolverAgentKind::Xiaoo {
                    ""
                } else {
                    version
                }
            );
            assert_eq!(admitted.identity.build_commit, None);
        }
        Ok(())
    }

    fn write_fixture(
        path: &Path,
        kind: SolverAgentKind,
        version: &str,
        compatible: bool,
    ) -> Result<()> {
        let script = match kind {
            SolverAgentKind::Opencode => format!("#!/bin/sh\nprintf 'opencode v{version}\\n'\n"),
            SolverAgentKind::Xiaoo => {
                let response = json!({
                    "jsonrpc": "2.0", "id": 1,
                    "result": {
                        "protocolVersion": 1,
                        "agentInfo": {"name": "xiaoo", "version": version},
                        "agentCapabilities": {"loadSession": true, "_meta": {
                            "org.openeuler.xiaoo/acp": {
                                "mode": if compatible { "controlled-coding" } else { "controlled-text" },
                                "state": {"format": "xiaoo-acp-conversation", "readVersions": [1], "writeVersions": [1]}
                            }
                        }}
                    }
                });
                format!("#!/bin/sh\nread -r request\nprintf '%s\\n' '{response}'\n")
            }
        };
        fs::write(path, script)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        Ok(())
    }
}
