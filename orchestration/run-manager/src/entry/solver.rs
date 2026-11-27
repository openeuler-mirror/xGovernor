use std::{path::Path, sync::Arc};

use orchestration_contract::run::{RunError, RunErrorCode};
use platform_agent_opencode::{probe_version, OpenCodeRuntime};
use platform_agent_xiaoo::{XiaooRuntime, SUPPORTED_BUILD_COMMIT, SUPPORTED_VERSION};
use platform_contracts_agent::{AgentRuntime, RuntimeExtensions};
use serde_json::json;

use crate::{config::*, Result};

fn configured_solver(
    backend: &BackendDescriptor,
    legacy: bool,
) -> Result<(SolverAgentKind, &Path, &'static str)> {
    let (settings, opencode, kind) = match (&backend.e2b, &backend.docker) {
        (Some(e2b), None) => (&e2b.solver_agent, e2b.opencode_executable.as_path(), "e2b"),
        (None, Some(docker)) => (
            &docker.solver_agent,
            docker.opencode_executable.as_path(),
            "docker",
        ),
        _ => return Err("own backend requires matching E2B or Docker configuration".into()),
    };
    Ok(match settings.as_ref().filter(|_| !legacy) {
        Some(solver) => (solver.kind, &solver.executable, kind),
        None => (SolverAgentKind::Opencode, opencode, kind),
    })
}

pub(super) async fn admit(backend: &BackendDescriptor) -> Result<SolverIdentity> {
    let (kind, path, backend_kind) = configured_solver(backend, false)?;
    let name = match kind {
        SolverAgentKind::Opencode => "OpenCode",
        SolverAgentKind::Xiaoo => "xiaoO",
    };
    if !path.is_absolute() {
        return Err(format!("{name} executable must be absolute").into());
    }
    if !path.is_file() {
        let hint = match kind {
            SolverAgentKind::Opencode => format!(
                "Install OpenCode and set backends[].{backend_kind}.opencode_executable to the absolute path from command -v opencode"
            ),
            SolverAgentKind::Xiaoo => format!(
                "Install xiaoO and set backends[].{backend_kind}.solver_agent.executable to its absolute path"
            ),
        };
        return Err(format!(
            "{name} executable {} was not found as a file. {hint}",
            path.display()
        )
        .into());
    }
    let executable = path.canonicalize()?;
    let mut identity = SolverIdentity {
        kind,
        executable,
        version: None,
        build_commit: None,
    };
    match kind {
        SolverAgentKind::Opencode => {
            identity.version = Some(
                admitted_opencode_version(&identity.executable)
                    .await?
                    .into(),
            );
        }
        SolverAgentKind::Xiaoo => {
            identity.version = Some(SUPPORTED_VERSION.into());
            identity.build_commit = Some(SUPPORTED_BUILD_COMMIT.into());
            verify(&identity).await?;
        }
    }
    Ok(identity)
}

pub(super) fn legacy(backend: &BackendDescriptor) -> Result<SolverIdentity> {
    let (_, executable, _) = configured_solver(backend, true)?;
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
    match identity.kind {
        SolverAgentKind::Opencode => {
            if let Some(version) = &identity.version {
                if admitted_opencode_version(&identity.executable).await? != version {
                    return Err(RunError::new(
                        RunErrorCode::BackendUnavailable,
                        "OpenCode executable no longer reports the admitted version",
                    )
                    .into());
                }
            }
        }
        SolverAgentKind::Xiaoo => {
            if identity.version.as_deref() != Some(SUPPORTED_VERSION)
                || identity.build_commit.as_deref() != Some(SUPPORTED_BUILD_COMMIT)
            {
                return Err(RunError::new(
                    RunErrorCode::BackendUnavailable,
                    "recorded xiaoO build is not supported by this adapter",
                )
                .into());
            }
            XiaooRuntime::with_executable(&identity.executable)
                .probe_controlled_executable()
                .await
                .map_err(|error| {
                    RunError::new(
                        RunErrorCode::BackendUnavailable,
                        format!("xiaoO controlled ACP preflight failed: {error:?}"),
                    )
                })?;
        }
    }
    Ok(())
}

pub(super) fn runtime(
    identity: &SolverIdentity,
    run_directory: Option<&Path>,
) -> Arc<dyn AgentRuntime> {
    match identity.kind {
        SolverAgentKind::Opencode => {
            let agent = OpenCodeRuntime::new(&identity.executable);
            Arc::new(match run_directory {
                Some(directory) => agent.with_run_directory(directory),
                None => agent,
            })
        }
        SolverAgentKind::Xiaoo => {
            Arc::new(XiaooRuntime::with_caller_deadline(&identity.executable))
        }
    }
}

pub(super) fn bootstrap(kind: SolverAgentKind) -> RuntimeExtensions {
    let mut extensions = RuntimeExtensions::default();
    if kind == SolverAgentKind::Xiaoo {
        extensions.insert(
            "xiaoo".into(),
            json!({
                "system_prompt": "Work only in the remote sandbox through the provided tools. Paths are sandbox paths. No user interaction or background execution is available.",
                "max_turns": 30,
                "tools_enabled": true,
                "allow_interaction": false,
            }),
        );
    }
    extensions
}

async fn admitted_opencode_version(executable: &Path) -> Result<&'static str> {
    probe_version(executable).await.map_err(|error| {
        RunError::new(RunErrorCode::BackendUnavailable, format!("{error:?}")).into()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[tokio::test]
    async fn admission_reports_opencode_probe_failures() -> Result<()> {
        let root = tempfile::tempdir()?;
        let executable = root.path().join("opencode");
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":root.path(), "algorithms_dir":root.path(), "models":{},
            "backends":[{"kind":"e2b", "driver":"own", "e2b":{
                "api_url":"https://example.invalid", "domain":"example.invalid",
                "envd_scheme":"https", "timeout_secs":60,
                "credential_ref":"env:UNUSED", "opencode_executable":executable
            }}]
        }))?;
        for (body, mode, message) in [
            ("echo opencode v1.0.0", 0o700, "version mismatch"),
            ("exit 0", 0o600, "Cannot launch OpenCode version probe"),
            ("exec sleep 30", 0o700, "version probe timed out"),
        ] {
            fs::write(&executable, format!("#!/bin/sh\n{body}\n"))?;
            fs::set_permissions(&executable, fs::Permissions::from_mode(mode))?;
            let error = admit(&config.backends[0]).await.unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        fs::write(
            &executable,
            format!(
                "#!/bin/sh\nprintf 'opencode v%s\\n' {}\n",
                platform_agent_opencode::OPENCODE_VERSION
            ),
        )?;
        assert_eq!(
            admit(&config.backends[0]).await?.version.as_deref(),
            Some(platform_agent_opencode::OPENCODE_VERSION)
        );
        Ok(())
    }
}
