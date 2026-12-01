use platform_contracts_sandbox::{ProviderEndpoint, ProviderInstance, ProviderSnapshot};
use platform_execution::SnapshotManifest;
use serde::{Deserialize, Serialize};

pub(crate) const SOURCE_METADATA: &str = "run_checkpoint_source";

/// Source facts captured with the filesystem checkpoint. They are private
/// session data and cannot be supplied through a checkpoint request.
#[derive(Serialize, Deserialize)]
pub struct E2bCheckpointSource {
    pub instance_id: String,
    pub allow_internet: bool,
    pub api_url: String,
    pub domain: String,
    pub envd_scheme: String,
    pub credential_env: String,
}

impl E2bCheckpointSource {
    pub(crate) fn recorded(
        instance: &ProviderInstance,
        snapshot: &ProviderSnapshot,
        owner: &str,
        source_requires_private_options: bool,
    ) -> Option<Self> {
        if instance.backend_id.0 != "e2b"
            || snapshot.provider.0 != "e2b"
            || snapshot.source_instance_id.as_ref() != Some(&instance.instance_id)
            || instance.metadata["owner_ref"].as_str() != Some(owner)
            || source_requires_private_options
            || instance.metadata["provider_options"]["api_key_configured"].as_bool() == Some(true)
        {
            return None;
        }
        let options = &instance.metadata["provider_options"];
        let ProviderEndpoint::Handle { value } = instance.endpoint.as_ref()? else {
            return None;
        };
        let host = value["envd_host"].as_str()?;
        let port = value["envd_port"].as_u64()?;
        let domain = host.strip_prefix(&format!("{port}-{}.", instance.instance_id.0))?;
        let api_base = options["api_base"]
            .as_str()
            .map(str::trim)
            .filter(|url| !url.is_empty());
        if api_base.is_some_and(|url| !crate::provider_options::safe_api_base(url)) {
            return None;
        }
        let api_url = api_base
            .map(str::to_owned)
            .unwrap_or_else(|| format!("https://api.{domain}"));
        // Older provider records do not store the resolved API URL. The
        // conventional API endpoint follows the recorded sandbox domain.
        // An alternate API must be explicit in the original provider options.
        if options["api_base"]
            .as_str()
            .is_none_or(|url| url.trim().is_empty())
            && std::env::var("E2B_API_URL")
                .ok()
                .is_some_and(|url| !url.trim().is_empty() && url.trim_end_matches('/') != api_url)
        {
            return None;
        }
        let env = options["api_key_env"]
            .as_str()
            .filter(|name| !name.trim().is_empty())
            .unwrap_or("E2B_API_KEY");
        Some(Self {
            instance_id: instance.instance_id.0.clone(),
            allow_internet: options["allow_internet_access"].as_bool()?,
            api_url,
            domain: domain.into(),
            envd_scheme: value["envd_scheme"].as_str()?.into(),
            credential_env: env.into(),
        })
    }
}

pub struct PinnedRunCheckpoint {
    pub attempt_id: String,
    pub source: E2bCheckpointSource,
    pub manifest: SnapshotManifest,
}
