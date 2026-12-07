use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use orchestration_contract::run::{BackendKind, RunError, RunErrorCode};
use platform_agent_opencode::{OpenCodeRuntime, MIN_OPENCODE_VERSION};
use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::{AgentRuntime, ExecutionFailureKind, RuntimeExtensions};
use platform_execution::{
    admit_executable, AdmittedExecutable, ExecutableRequirement, VersionRequirement,
    EXECUTABLE_PROBE_TIMEOUT,
};
use serde_json::json;

use crate::{config::*, Result};

pub(super) fn configured_solver(
    backend: &BackendDescriptor,
    legacy: bool,
) -> Result<(SolverAgentKind, &Path)> {
    let (settings, opencode) = match (&backend.e2b, &backend.docker) {
        (Some(e2b), None) => (&e2b.solver_agent, e2b.opencode_executable.as_path()),
        (None, Some(docker)) => (&docker.solver_agent, docker.opencode_executable.as_path()),
        _ => return Err("own backend requires matching E2B or Docker configuration".into()),
    };
    Ok(match settings.as_ref().filter(|_| !legacy) {
        Some(solver) => (solver.kind, &solver.executable),
        None => (SolverAgentKind::Opencode, opencode),
    })
}

fn local_opencode() -> Result<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path)
        .filter(|directory| directory.is_absolute())
        .map(|directory| directory.join("opencode"))
        .find(|path| {
            path.metadata()
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
        .ok_or_else(|| {
            RunError::new(
                RunErrorCode::BackendUnavailable,
                "install OpenCode and add it to PATH",
            )
            .into()
        })
}

pub(super) async fn admit(backend: &BackendDescriptor) -> Result<SolverIdentity> {
    let (kind, executable) = if backend.kind == BackendKind::Worktree {
        (SolverAgentKind::Opencode, local_opencode()?)
    } else {
        let (kind, path) = configured_solver(backend, false)?;
        (kind, path.into())
    };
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
    let (_, executable) = configured_solver(backend, true)?;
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
    let adapter = runtime(identity, None, &Default::default());
    let probe = adapter
        .executable_probe()
        .map_err(|error| RunError::new(RunErrorCode::BackendUnavailable, format!("{error:?}")))?;
    let admitted = admit_executable(probe, expected, Instant::now() + EXECUTABLE_PROBE_TIMEOUT)
        .await
        .map_err(|error| {
            let mut message = error.message;
            if error.kind == ExecutionFailureKind::NotFound {
                message.push_str(match identity.kind {
                    SolverAgentKind::Opencode =>
                        ". Install OpenCode and configure the absolute path from command -v opencode",
                    SolverAgentKind::Xiaoo =>
                        ". Install xiaoO with ACP support and configure the absolute path from command -v xiaoo",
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
) -> Arc<dyn AgentRuntime> {
    match identity.kind {
        SolverAgentKind::Opencode => {
            let agent = OpenCodeRuntime::new(&identity.executable).with_limits(limits.agent());
            Arc::new(match run_directory {
                Some(directory) => agent.with_run_directory(directory),
                None => agent,
            })
        }
        SolverAgentKind::Xiaoo => Arc::new(
            XiaooRuntime::with_caller_deadline(&identity.executable).with_limits(limits.agent()),
        ),
    }
}

pub(super) fn bootstrap(kind: SolverAgentKind) -> RuntimeExtensions {
    let mut extensions = RuntimeExtensions::default();
    if kind == SolverAgentKind::Xiaoo {
        let options = json!({
                "system_prompt": "Work only in the remote sandbox through the provided tools. Paths are sandbox paths. No user interaction or background execution is available.",
                "tools_enabled": true,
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
                let adapter = runtime(&identity, None, &Default::default());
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
            let adapter = runtime(&identity, None, &Default::default());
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
