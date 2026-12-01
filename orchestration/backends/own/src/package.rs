use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_workspace_pack::{
    validate_with_limits, BackendTarget, Confirmation, Manifest, EXTRACT_SCRIPT,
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

/// Trusted, worker-verified authorization for one local workspace package.
#[derive(Clone)]
pub struct WorkspaceUpload {
    pub api_base: String,
    pub domain: String,
    pub envd_scheme: String,
    pub template: String,
    pub working_directory: String,
    pub policy: NetworkPolicy,
    pub target: BackendTarget,
    pub archive_sha256: String,
    pub manifest_sha256: String,
}

impl OwnBackend {
    pub(super) fn supports_workspace_packages(&self) -> bool {
        self.0.environment == Environment::E2b
            && self.0.grants.contains(&Capability::PrepareWorkspacePackage)
    }

    pub fn accept_workspace_upload(&self, upload: WorkspaceUpload) -> BackendResult<()> {
        if !self.supports_workspace_packages() {
            return Err(error(
                ErrorCode::Unsupported,
                "workspace package preparation is unavailable",
            ));
        }
        self.0.workspace_upload.set(upload).map_err(|_| {
            error(
                ErrorCode::InvalidParams,
                "workspace upload authorization is already set",
            )
        })
    }

    pub(super) async fn prepare_package(
        &self,
        r: PrepareRootRequest,
        deadline: Option<Instant>,
    ) -> BackendResult<Snapshot> {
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
        let expected = self.0.workspace_upload.get().ok_or_else(invalid)?;
        let EnvironmentRef::Template(template) = r.root.environment else {
            return Err(invalid());
        };
        let selection = json!({"template_id": template});
        let options = self.provider_options(&r.root.working_directory, &selection)?;
        if template != expected.template
            || r.root.working_directory != expected.working_directory
            || r.root.network_policy != expected.policy
            || options["template_id"].as_str() != Some(expected.template.as_str())
            || options["workspace_root"].as_str() != Some(expected.working_directory.as_str())
            || options["api_base"].as_str() != Some(expected.api_base.as_str())
            || options["domain"].as_str() != Some(expected.domain.as_str())
            || options["envd_scheme"].as_str() != Some(expected.envd_scheme.as_str())
            || options["allow_internet_access"].as_bool()
                != Some(expected.policy == NetworkPolicy::AllowInternet)
            || !options["network"].is_null()
            || options["api_key"]
                .as_str()
                .is_none_or(|key| key.trim().is_empty())
            || confirmation != expected.manifest_sha256
            || self.1.archive_max_bytes.is_some_and(|limit| {
                content_base64.len() as u64 > limit.div_ceil(3).saturating_mul(4)
            })
        {
            return Err(invalid());
        }
        let archive = STANDARD.decode(content_base64).map_err(|_| invalid())?;
        let manifest: Manifest = serde_json::from_value(manifest).map_err(|_| invalid())?;
        if manifest.target != expected.target || manifest.archive_sha256 != expected.archive_sha256
        {
            return Err(invalid());
        }
        let confirmation = Confirmation {
            binding_sha256: confirmation,
        };
        validate_with_limits(&archive, &manifest, &confirmation, self.1).map_err(|_| invalid())?;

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
                let root = r.root.working_directory;
                b.provision_root_inner(&branch, &root, selection, b.0.llm.clone(), deadline)
                    .await?;

                if let Err(failure) = b
                    .upload_package(&branch, &root, archive, manifest.archive_sha256, timeout)
                    .await
                {
                    b.stop_branch(&branch).await?;
                    return Err(MutationFailure::Definite(failure));
                }
                let snapshot = b
                    .capture_prepared_root(&branch, b.save_snapshot(&branch))
                    .await;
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
        timeout: Option<u64>,
    ) -> BackendResult<()> {
        let backend = self.0.manager.backend_for(branch).map_err(internal)?;
        let stage = format!("/tmp/.xg-workspace-{branch}");
        let run = |command: &str, args: Vec<String>| {
            backend.exec().exec(OperationExecRequest {
                command: command.into(),
                args,
                cwd: Some(BackendPath("/tmp".into())),
                timeout_ms: timeout,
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
                    serde_json::to_string(&self.1).map_err(internal)?,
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
