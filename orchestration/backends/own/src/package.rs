use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_workspace_pack::{
    validate_package, Confirmation, Manifest, EXTRACT_SCRIPT, MAX_ARCHIVE_BYTES,
};
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest as OperationExecRequest,
        filesystem::{WriteBytesRequest, WriteMode},
    },
    BackendPath,
};
use serde_json::json;

use super::*;

impl OwnBackend {
    pub(super) fn supports_workspace_packages(&self) -> bool {
        self.0.environment == Environment::E2b
            && self.0.grants.contains(&Capability::PrepareWorkspacePackage)
    }

    pub(super) async fn prepare_package(&self, r: PrepareRootRequest) -> BackendResult<Snapshot> {
        if !self.supports_workspace_packages() {
            return Err(error(
                ErrorCode::Unsupported,
                "workspace package preparation is unavailable",
            ));
        }
        let WorkspaceSource::Package {
            content_base64,
            manifest,
            confirmation,
        } = r.root.workspace
        else {
            unreachable!()
        };
        let invalid = || {
            error(
                ErrorCode::InvalidParams,
                "workspace package does not match its confirmed manifest",
            )
        };
        if content_base64.len() as u64 > MAX_ARCHIVE_BYTES.div_ceil(3) * 4 {
            return Err(invalid());
        }
        let archive = STANDARD.decode(content_base64).map_err(|_| invalid())?;
        let manifest: Manifest = serde_json::from_value(manifest).map_err(|_| invalid())?;
        if manifest.target.provider != "e2b" || manifest.target.configuration_fingerprint.is_empty()
        {
            return Err(invalid());
        }
        let confirmation = Confirmation {
            binding_sha256: confirmation,
        };
        validate_package(&archive, &manifest, &confirmation).map_err(|_| invalid())?;
        let EnvironmentRef::Template(template) = r.root.environment else {
            return Err(error(
                ErrorCode::Unsupported,
                "workspace packages require a template",
            ));
        };
        if template.trim().is_empty() {
            return Err(error(ErrorCode::InvalidParams, "template required"));
        }

        // Keep only identifiers and digests in the mutation journal.
        let arguments = json!({
            "plugin_id": r.context.call.plugin_id,
            "run_id": r.context.call.run_id,
            "working_directory": r.root.working_directory,
            "template": template,
            "network_policy": r.root.network_policy,
            "digest": manifest.archive_sha256,
            "confirmation": confirmation.binding_sha256,
        });
        let b = self.clone();
        let timeout = r.context.call.timeout_ms;
        match self
            .mutation(&r.context, "host.prepare_root", &arguments, async move {
                let branch = id();
                b.0.store.put(
                    "branch",
                    &branch,
                    &BranchRecord {
                        released: false,
                        output: String::new(),
                        root: true,
                    },
                )?;
                let root = r.root.working_directory;
                b.0.app.open(&b.0.owner, session::SessionOpenRequest {
                    runtime_id: Some(branch.clone()),
                    runtime_kind: None,
                    conversation_id: branch.clone(),
                    sender_id: b.0.owner.principal.clone(),
                    workspace: session::WorkspaceSpec::DaemonDefault,
                    deployment: session::DeploymentProfile {
                        options: json!({"provider_options":{
                            "template_id": template,
                            "workspace_root": root,
                            "allow_internet_access": b.0.policy == NetworkPolicy::AllowInternet,
                        }}),
                        ..Default::default()
                    },
                    requested_capabilities: Default::default(),
                    llm: b.0.llm.clone(),
                    ext: b.0.bootstrap.clone(),
                    lease: b.0.lease.clone(),
                }).await.map_err(internal)?;

                if let Err(failure) = b
                    .upload_package(&branch, &root, archive, manifest.archive_sha256, timeout)
                    .await
                {
                    b.stop_branch(&branch).await?;
                    return Err(MutationFailure::Definite(failure));
                }
                let snapshot = b.save_snapshot(&branch).await;
                b.stop_branch(&branch).await?;
                Ok(MutationResult::PrepareRoot(snapshot?))
            })
            .await?
        {
            MutationResult::PrepareRoot(snapshot) => Ok(snapshot),
            _ => Err(internal("invalid prepared workspace result")),
        }
    }

    async fn upload_package(
        &self,
        branch: &str,
        root: &str,
        archive: Vec<u8>,
        digest: String,
        timeout: u64,
    ) -> BackendResult<()> {
        let backend = self.0.manager.backend_for(branch).map_err(internal)?;
        let stage = format!("/tmp/.xg-workspace-{branch}");
        let run = |command: &str, args: Vec<String>| {
            backend.exec().exec(OperationExecRequest {
                command: command.into(),
                args,
                cwd: Some(BackendPath("/tmp".into())),
                timeout_ms: Some(timeout),
                ..Default::default()
            })
        };
        let created = run("mkdir", vec!["-m".into(), "700".into(), stage.clone()])
            .await
            .map_err(internal)?;
        if created.exit_code != Some(0) || created.timed_out {
            return Err(internal("could not create workspace upload staging"));
        }
        let upload = async {
            let archive_path = format!("{stage}/workspace.tar");
            backend
                .files()
                .write_bytes(WriteBytesRequest {
                    path: BackendPath(archive_path.clone()),
                    content: archive,
                    mode: WriteMode::Create,
                })
                .await
                .map_err(internal)?;
            // E2B creates the configured root on open. Only its empty placeholder
            // may be removed before the extractor publishes a fresh directory.
            let extract = run(
                "sh",
                vec![
                    "-c".into(),
                    "if [ -e \"$3\" ]; then rmdir -- \"$3\" || exit; fi; exec python3 -c \"$@\""
                        .into(),
                    "workspace-extract".into(),
                    EXTRACT_SCRIPT.into(),
                    archive_path,
                    root.into(),
                    digest,
                ],
            )
            .await
            .map_err(internal)?;
            if extract.exit_code != Some(0) || extract.timed_out {
                return Err(internal("sandbox workspace extraction failed"));
            }
            Ok(())
        }
        .await;
        let removed = run("rm", vec!["-rf".into(), "--".into(), stage])
            .await
            .map_err(internal)?;
        if removed.exit_code != Some(0) || removed.timed_out {
            return Err(internal("could not remove workspace upload staging"));
        }
        upload
    }
}
