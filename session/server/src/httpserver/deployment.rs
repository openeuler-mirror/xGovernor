use super::json::UniqueJson;
use platform_contracts_agent::{
    DeploymentBinding, LlmApi, LlmCapabilities, ModelCredential, ResolvedModel,
};
use platform_sandbox::docker::DockerProviderOptions;
use platform_sandbox::quota::ProviderDeployment;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use serde_path_to_error::Segment;
use session_contract::SessionWireError;
use session_core::{SessionDeploymentPolicy, SessionDomainError};
use std::collections::{BTreeMap, HashSet};
use std::io::Read;
use std::net::IpAddr;
use std::path::Path;

const MODELS_VAR: &str = "XGOVERNOR_SESSION_MODELS";
const TEMPLATES_VAR: &str = "XGOVERNOR_E2B_TEMPLATES";
const DOCKER_TEMPLATES_VAR: &str = "XGOVERNOR_DOCKER_TEMPLATES";
const CATALOG_LIMIT: u64 = 1024 * 1024;
const CREDENTIAL_LIMIT: u64 = 64 * 1024;

pub struct SessionDeployment {
    models: Result<ModelCatalog, String>,
    templates: Result<Vec<String>, &'static str>,
    docker_templates: Result<Option<DockerTemplateCatalog>, &'static str>,
}

impl SessionDeployment {
    pub fn from_env() -> Self {
        let model_path = std::env::var_os(MODELS_VAR);
        let models = Self::load_models(model_path.as_deref().map(Path::new));
        let templates = match std::env::var(TEMPLATES_VAR) {
            Ok(value) => parse_templates(&value),
            Err(std::env::VarError::NotPresent) => Ok(Vec::new()),
            Err(std::env::VarError::NotUnicode(_)) => Err(TEMPLATE_ERROR),
        };
        let docker_templates = std::env::var_os(DOCKER_TEMPLATES_VAR)
            .map(|path| DockerTemplateCatalog::load(Path::new(&path)))
            .transpose();
        Self {
            models,
            templates,
            docker_templates,
        }
    }

    fn load_models(path: Option<&Path>) -> Result<ModelCatalog, String> {
        let models = path
            .ok_or_else(|| {
                format!("Set {MODELS_VAR} to an absolute path to a private model catalog.")
            })
            .and_then(ModelCatalog::load);
        if let Err(message) = &models {
            tracing::warn!("{message}");
        }
        models
    }

    pub fn model_configuration_error(&self) -> Option<&str> {
        self.models.as_ref().err().map(String::as_str)
    }

    #[cfg(test)]
    pub(super) fn for_test_with_model_catalog(path: &Path) -> Self {
        Self {
            models: Self::load_models(Some(path)),
            ..Self::for_test()
        }
    }

    pub fn template_configuration_error(&self) -> Option<&'static str> {
        self.templates.as_ref().err().copied()
    }

    pub fn has_e2b_templates(&self) -> bool {
        self.templates.as_ref().is_ok_and(|names| !names.is_empty())
    }

    pub fn docker_template_configuration_error(&self) -> Option<&'static str> {
        self.docker_templates.as_ref().err().copied()
    }

    pub fn docker_preflight_image(&self) -> Option<&str> {
        self.docker_templates
            .as_ref()
            .ok()?
            .as_ref()?
            .templates
            .values()
            .next()
            .map(|template| template.image.as_str())
    }

    pub(super) fn docker_template(
        &self,
        requested: Option<&str>,
    ) -> Result<&DockerTemplate, SessionWireError> {
        let name = requested.ok_or_else(|| SessionWireError::InvalidRequest {
            message: "A configured Docker template name is required.".into(),
        })?;
        let catalog = self
            .docker_templates
            .as_ref()
            .map_err(|error| unavailable(error))?
            .as_ref()
            .ok_or_else(|| unavailable(DOCKER_TEMPLATE_FILE_ERROR))?;
        catalog.templates.get(name).ok_or_else(profile_unavailable)
    }

    fn backend(
        &self,
        backend: &str,
        template: Option<&str>,
    ) -> Result<(String, Value, Value), SessionWireError> {
        match backend {
            "e2b" => {
                let template = self.e2b_template(template)?;
                let api_url = std::env::var("E2B_API_URL")
                    .ok()
                    .filter(|value| is_https_endpoint(value))
                    .ok_or_else(|| unavailable("Configure an HTTPS E2B API endpoint."))?;
                let domain = std::env::var("E2B_DOMAIN")
                    .ok()
                    .filter(|value| !value.trim().is_empty())
                    .unwrap_or_else(|| "e2b.app".into());
                let domain = domain.trim().trim_end_matches('.');
                let scheme = std::env::var("E2B_ENVD_SCHEME")
                    .ok()
                    .filter(|value| !value.trim().is_empty())
                    .unwrap_or_else(|| "https".into());
                let scheme = scheme.trim().to_ascii_lowercase();
                if domain.is_empty()
                    || domain.contains(['/', '?', '#', '@'])
                    || !matches!(scheme.as_str(), "https" | "http")
                {
                    return Err(unavailable("Configure a valid E2B data-plane endpoint."));
                }
                Ok((
                    template.into(),
                    json!({"kind":backend,"api_url":api_url,"domain":domain,
                           "envd_scheme":scheme,"template_id":template}),
                    json!({"api_base":api_url,"domain":domain,"envd_scheme":scheme,
                           "template_id":template,"allow_internet_access":true}),
                ))
            }
            "docker" => {
                let selected = self.docker_template(template)?;
                let options = selected.provider_options();
                let mut description = options.clone();
                description["kind"] = json!(backend);
                Ok((
                    template.expect("Docker template name is required").into(),
                    description,
                    options,
                ))
            }
            _ => Err(profile_unavailable()),
        }
    }

    pub fn provider_deployments(&self, backend: &str) -> Vec<ProviderDeployment> {
        let names: Vec<&str> = match backend {
            "e2b" => self
                .templates
                .as_ref()
                .ok()
                .into_iter()
                .flatten()
                .map(String::as_str)
                .collect(),
            "docker" => self
                .docker_templates
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .into_iter()
                .flat_map(|catalog| catalog.templates.keys())
                .map(String::as_str)
                .collect(),
            _ => Vec::new(),
        };
        names
            .into_iter()
            .filter_map(|name| {
                let (name, description, options) = self.backend(backend, Some(name)).ok()?;
                Some(ProviderDeployment {
                    binding: DeploymentBinding::from_description(
                        None,
                        backend,
                        Some(&name),
                        &description,
                    ),
                    options,
                })
            })
            .collect()
    }

    pub(super) fn require_models(&self) -> Result<(), SessionWireError> {
        self.model_configuration_error()
            .map_or(Ok(()), |message| Err(unavailable(message)))
    }

    pub(super) fn resolve_model(&self, name: &str) -> Result<ResolvedModel, SessionWireError> {
        let catalog = self.models.as_ref().map_err(|error| unavailable(error))?;
        catalog.resolve(name)
    }

    pub(super) fn e2b_template(&self, requested: Option<&str>) -> Result<&str, SessionWireError> {
        let templates = self
            .templates
            .as_ref()
            .map_err(|error| unavailable(error))?;
        requested
            .map_or_else(
                || templates.first(),
                |name| templates.iter().find(|id| *id == name),
            )
            .map(String::as_str)
            .ok_or_else(profile_unavailable)
    }

    #[cfg(test)]
    pub(super) fn for_test() -> Self {
        Self {
            models: Ok(ModelCatalog {
                models: BTreeMap::new(),
            }),
            templates: Ok(vec!["greeting".into(), "alternate".into()]),
            docker_templates: Ok(Some(DockerTemplateCatalog {
                schema: 1,
                templates: BTreeMap::from([(
                    "isolated".into(),
                    DockerTemplate {
                        image: "example/tool:1".into(),
                        network_mode: DockerTemplateNetwork::None,
                        workspace_root: "/workspace/repo".into(),
                        bootstrap: true,
                    },
                )]),
            })),
        }
    }
}

impl SessionDeploymentPolicy for SessionDeployment {
    fn resolve_model(&self, profile: &str) -> Result<ResolvedModel, SessionDomainError> {
        match SessionDeployment::resolve_model(self, profile) {
            Ok(model) => Ok(model),
            Err(SessionWireError::InvalidRequest { message }) => {
                Err(SessionDomainError::InvalidRequest { message })
            }
            Err(SessionWireError::Unavailable { message }) => {
                Err(SessionDomainError::Unavailable { message })
            }
            Err(_) => Err(SessionDomainError::Unavailable {
                message: "Configured session model is temporarily unavailable.".into(),
            }),
        }
    }

    fn binding(
        &self,
        backend: &str,
        template: Option<&str>,
        profile: Option<&str>,
    ) -> Result<DeploymentBinding, SessionDomainError> {
        let (name, description, _) =
            self.backend(backend, template)
                .map_err(|_| SessionDomainError::Unavailable {
                    message: "Session backend deployment unavailable".into(),
                })?;
        let model = profile
            .map(|profile| {
                self.models
                    .as_ref()
                    .map_err(|message| SessionDomainError::Unavailable {
                        message: message.clone(),
                    })?
                    .models
                    .get(profile)
                    .map(|entry| entry.describe(profile, ModelCredential::new(Vec::new())))
                    .ok_or_else(|| SessionDomainError::InvalidRequest {
                        message: "Requested session profile is not available for this session."
                            .into(),
                    })
            })
            .transpose()?;
        Ok(DeploymentBinding::from_description(
            model.as_ref(),
            backend,
            Some(&name),
            &description,
        ))
    }
}

pub(super) fn unavailable(message: &str) -> SessionWireError {
    SessionWireError::Unavailable {
        message: message.into(),
    }
}

pub(super) fn profile_unavailable() -> SessionWireError {
    SessionWireError::InvalidRequest {
        message: "Requested session profile is not available for this session.".into(),
    }
}

pub(super) fn valid_profile(name: &str) -> bool {
    let mut bytes = name.bytes();
    matches!(bytes.next(), Some(b'a'..=b'z' | b'0'..=b'9'))
        && name.len() <= 64
        && bytes.all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}

const TEMPLATE_ERROR: &str =
    "Set XGOVERNOR_E2B_TEMPLATES to a comma-separated list of unique template names.";

fn parse_templates(value: &str) -> Result<Vec<String>, &'static str> {
    let mut seen = HashSet::new();
    value
        .split(',')
        .map(str::trim)
        .map(|name| {
            if !valid_profile(name) || !seen.insert(name) {
                return Err(TEMPLATE_ERROR);
            }
            Ok(name.to_owned())
        })
        .collect()
}

const DOCKER_TEMPLATE_FILE_ERROR: &str =
    "Set XGOVERNOR_DOCKER_TEMPLATES to an absolute path to a readable 0600 file owned by the service account.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DockerTemplateCatalog {
    schema: u32,
    templates: BTreeMap<String, DockerTemplate>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DockerTemplate {
    image: String,
    network_mode: DockerTemplateNetwork,
    workspace_root: String,
    bootstrap: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum DockerTemplateNetwork {
    None,
    Bridge,
}

impl DockerTemplate {
    pub(super) fn provider_options(&self) -> serde_json::Value {
        serde_json::json!(self)
    }
}

impl DockerTemplateCatalog {
    fn load(path: &Path) -> Result<Self, &'static str> {
        let bytes =
            read_private_file(path, CATALOG_LIMIT).map_err(|_| DOCKER_TEMPLATE_FILE_ERROR)?;
        let UniqueJson(value) = serde_json::from_slice(&bytes).map_err(|_| {
            "Correct the JSON in XGOVERNOR_DOCKER_TEMPLATES, including duplicate keys."
        })?;
        let catalog: Self = serde_json::from_value(value)
            .map_err(|_| "Correct the template fields in XGOVERNOR_DOCKER_TEMPLATES.")?;
        if catalog.schema != 1
            || catalog.templates.is_empty()
            || !catalog.templates.iter().all(|(name, template)| {
                valid_profile(name)
                    && DockerProviderOptions::parse_host(&template.provider_options()).is_ok()
            })
        {
            return Err(
                "Configure schema 1 and valid Docker templates in XGOVERNOR_DOCKER_TEMPLATES.",
            );
        }
        Ok(catalog)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelCatalogFile {
    schema: u32,
    models: BTreeMap<String, Value>,
}

struct ModelCatalog {
    models: BTreeMap<String, ModelEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelEntry {
    #[serde(default = "initial_revision")]
    revision: u32,
    provider: String,
    model: String,
    api: LlmApi,
    api_base: String,
    capabilities: Option<LlmCapabilities>,
    credential_ref: String,
}

fn initial_revision() -> u32 {
    1
}

fn is_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    matches!(bytes.next(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'_'))
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub fn is_https_endpoint(value: &str) -> bool {
    let Some(authority) = value
        .strip_prefix("https://")
        .and_then(|rest| rest.split('/').next())
    else {
        return false;
    };
    !authority.is_empty()
        && !authority.contains('@')
        && !value.contains('\\')
        && !value.chars().any(|c| c.is_whitespace() || c.is_control())
        && reqwest::Url::parse(value).is_ok_and(|url| {
            url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        })
}

fn model_endpoint(value: &str) -> Result<reqwest::Url, &'static str> {
    let (_, rest) = value
        .split_once("://")
        .filter(|(scheme, _)| {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        })
        .ok_or("api_base must be an absolute HTTP or HTTPS URL")?;
    if value.contains('\\') || value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("api_base must not contain backslashes, whitespace or control characters");
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        return Err("api_base must include a host");
    }
    if authority.contains('@') {
        return Err("api_base must not contain userinfo");
    }
    let endpoint = reqwest::Url::parse(value)
        .map_err(|_| "api_base must be a valid HTTP or HTTPS URL with a host")?;
    if endpoint.host_str().is_none() {
        return Err("api_base must include a host");
    }
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        return Err("api_base must not contain userinfo");
    }
    if endpoint.query().is_some() {
        return Err("api_base must not contain a query");
    }
    if endpoint.fragment().is_some() {
        return Err("api_base must not contain a fragment");
    }
    Ok(endpoint)
}

fn uses_non_loopback_http(endpoint: &reqwest::Url) -> bool {
    endpoint.scheme() == "http"
        && endpoint.host_str().is_some_and(|host| {
            host.trim_end_matches('.') != "localhost"
                && !host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.to_canonical().is_loopback())
        })
}

impl ModelEntry {
    fn validate(&self) -> Result<reqwest::Url, String> {
        if self.revision == 0 {
            return Err("revision must be positive".into());
        }
        if self.provider.trim().is_empty() {
            return Err("provider must be nonempty".into());
        }
        if self.model.trim().is_empty() {
            return Err("model must be nonempty".into());
        }
        let endpoint = model_endpoint(&self.api_base)?;
        if let Some(capabilities) = &self.capabilities {
            capabilities.validate()?;
        }
        match self.credential_ref.split_once(':') {
            Some(("env", name)) if is_env_name(name) => {}
            Some(("file", path)) if Path::new(path).is_absolute() => {}
            _ => return Err("credential_ref must name an environment variable or an absolute file path using env:NAME or file:/absolute/path".into()),
        }
        Ok(endpoint)
    }

    fn describe(&self, name: &str, credential: ModelCredential) -> ResolvedModel {
        ResolvedModel {
            profile: name.into(),
            revision: self.revision,
            provider: self.provider.clone(),
            model: self.model.clone(),
            api: self.api,
            api_base: self.api_base.clone(),
            capabilities: self.capabilities.clone(),
            credential,
        }
    }

    fn credential(&self) -> Option<ModelCredential> {
        let secret = match self.credential_ref.split_once(':')? {
            ("env", name) => std::env::var(name).ok()?,
            ("file", path) => {
                String::from_utf8(read_private_file(Path::new(path), CREDENTIAL_LIMIT).ok()?)
                    .ok()?
            }
            _ => return None,
        };
        let mut bytes = secret.into_bytes();
        let end = bytes.iter().rposition(|byte| !byte.is_ascii_whitespace())? + 1;
        let start = bytes.iter().position(|byte| !byte.is_ascii_whitespace())?;
        if start != 0 || end != bytes.len() {
            let len = end - start;
            bytes.copy_within(start..end, 0);
            erase(&mut bytes[len..]);
            bytes.truncate(len);
        }
        Some(ModelCredential::new(bytes))
    }
}

// Platforms that cannot check Unix ownership and permission bits fail closed.
#[cfg(not(unix))]
fn read_private_file(_path: &Path, _limit: u64) -> std::io::Result<Vec<u8>> {
    Err(std::io::ErrorKind::Unsupported.into())
}

#[cfg(unix)]
fn read_private_file(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    use std::os::unix::fs::MetadataExt;

    unsafe extern "C" {
        fn geteuid() -> u32;
    }

    // SAFETY: geteuid has no arguments or memory requirements.
    let uid = unsafe { geteuid() };
    let accepted = |meta: &std::fs::Metadata| {
        meta.is_file() && meta.mode() & 0o7777 == 0o600 && meta.uid() == uid
    };
    if !path.is_absolute() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let expected = std::fs::symlink_metadata(path)?;
    if !accepted(&expected) {
        return Err(std::io::ErrorKind::PermissionDenied.into());
    }
    let file = std::fs::File::open(path)?;
    let opened = file.metadata()?;
    if !accepted(&opened) || (opened.dev(), opened.ino()) != (expected.dev(), expected.ino()) {
        return Err(std::io::ErrorKind::PermissionDenied.into());
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    Ok(bytes)
}

fn model_entry_error(name: &str, rule: &str) -> String {
    format!("Session model '{name}' in {MODELS_VAR} is invalid. {rule}.")
}

fn model_entry_shape_rule(value: &Value, path: &serde_path_to_error::Path) -> String {
    let Some(fields) = value.as_object() else {
        return "The entry must be a JSON object".into();
    };
    let required = ["provider", "model", "api", "api_base", "credential_ref"];
    if let Some(field) = required.iter().find(|field| !fields.contains_key(**field)) {
        return format!("Missing required field {field}");
    }
    let field = match path.iter().next() {
        Some(Segment::Map { key }) => key.as_str(),
        _ => "",
    };
    match field {
        "revision" => "revision must be an unsigned 32-bit integer",
        "provider" => "provider must be a string",
        "model" => "model must be a string",
        "api" => "api must be openai-completions, openai-responses or anthropic-messages",
        "api_base" => "api_base must be a string",
        "credential_ref" => "credential_ref must be a string",
        "capabilities" => "capabilities must use supported fields and value types",
        _ => "The entry must contain only supported fields",
    }
    .into()
}

// The generic JSON visitor reports a duplicate at its containing map. Recover
// only a validated profile key from that map without retaining any entry values.
fn duplicate_model_profile(bytes: &[u8]) -> Option<String> {
    use serde::de::{IgnoredAny, MapAccess, Visitor};

    #[derive(Deserialize)]
    struct Catalog {
        #[serde(deserialize_with = "find_duplicate")]
        models: Option<String>,
    }

    fn find_duplicate<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<String>, D::Error> {
        struct Profiles;
        impl<'de> Visitor<'de> for Profiles {
            type Value = Option<String>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a map of model profiles")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut seen = HashSet::new();
                let mut duplicate = None;
                while let Some((name, _)) = map.next_entry::<String, IgnoredAny>()? {
                    if valid_profile(&name) && !seen.insert(name.clone()) && duplicate.is_none() {
                        duplicate = Some(name);
                    }
                }
                Ok(duplicate)
            }
        }
        deserializer.deserialize_map(Profiles)
    }

    serde_json::from_slice::<Catalog>(bytes).ok()?.models
}

impl ModelCatalog {
    fn load(path: &Path) -> Result<Self, String> {
        let bytes = read_private_file(path, CATALOG_LIMIT).map_err(|_| {
            format!("Make {MODELS_VAR} an absolute path to a readable 0600 file owned by the service account.")
        })?;
        let mut parser = serde_json::Deserializer::from_slice(&bytes);
        let json_rule = "Use valid JSON without duplicate keys";
        let catalog_json_error = || format!("{json_rule} in {MODELS_VAR}.");
        let UniqueJson(value) = serde_path_to_error::deserialize(&mut parser).map_err(|error| {
            let mut path = error.path().iter();
            match (path.next(), path.next()) {
                (Some(Segment::Map { key }), Some(Segment::Map { key: name }))
                    if key == "models" && valid_profile(name) =>
                {
                    model_entry_error(name, json_rule)
                }
                (Some(Segment::Map { key }), None) if key == "models" => {
                    duplicate_model_profile(&bytes).map_or_else(catalog_json_error, |name| {
                        model_entry_error(&name, "The profile name is duplicated in models")
                    })
                }
                _ => catalog_json_error(),
            }
        })?;
        parser.end().map_err(|_| catalog_json_error())?;
        let file: ModelCatalogFile = serde_json::from_value(value).map_err(|_| {
            format!("Give {MODELS_VAR} only an integer schema and a models object.")
        })?;
        if file.schema != 1 {
            return Err(format!("Set schema to 1 in {MODELS_VAR}."));
        }
        if file.models.is_empty() {
            return Err(format!("Define at least one model in {MODELS_VAR}."));
        }
        let mut models = BTreeMap::new();
        for (index, (name, value)) in file.models.into_iter().enumerate() {
            if !valid_profile(&name) {
                let position = index + 1;
                return Err(format!("Model entry {position} in {MODELS_VAR} must have a name matching [a-z0-9][a-z0-9_-]{{0,63}}."));
            }
            let entry: ModelEntry = serde_path_to_error::deserialize(&value).map_err(|error| {
                model_entry_error(&name, &model_entry_shape_rule(&value, error.path()))
            })?;
            let endpoint = entry
                .validate()
                .map_err(|rule| model_entry_error(&name, &rule))?;
            if uses_non_loopback_http(&endpoint) {
                tracing::warn!(profile = %name, "Session model api_base uses HTTP on a non-loopback host.");
            }
            models.insert(name, entry);
        }
        Ok(Self { models })
    }

    fn resolve(&self, name: &str) -> Result<ResolvedModel, SessionWireError> {
        let entry = self.models.get(name).ok_or_else(profile_unavailable)?;
        let credential = entry.credential().ok_or_else(|| {
            unavailable(&model_entry_error(
                name,
                "credential_ref must resolve to a nonempty credential",
            ))
        })?;
        Ok(entry.describe(name, credential))
    }
}

fn erase(bytes: &mut [u8]) {
    for byte in bytes {
        // SAFETY: each byte is exclusively borrowed and valid for writes.
        unsafe { std::ptr::write_volatile(byte, 0) };
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    fn write_private(path: &Path, body: impl AsRef<[u8]>) {
        std::fs::write(path, body).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    fn capture_warnings<T>(operation: impl FnOnce() -> T) -> (T, String) {
        use std::io::{self, Write};
        use std::sync::{Arc, Mutex};

        struct Writer(Arc<Mutex<Vec<u8>>>);

        impl Write for Writer {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let output = Arc::new(Mutex::new(Vec::new()));
        let writer_output = Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || Writer(Arc::clone(&writer_output)))
            .finish();
        let result = tracing::subscriber::with_default(subscriber, operation);
        let warnings = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        (result, warnings)
    }

    #[test]
    fn http_model_profiles_resolve_and_only_non_loopback_endpoints_warn() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        let key = dir.path().join("solver.key");
        write_private(
            &key,
            "credential-canary
",
        );
        let mut models = serde_json::Map::new();
        for (profile, endpoint) in [
            ("lan", "http://models.invalid:8080/private-path-canary"),
            ("ipv4", "http://127.2.3.4:8080/v1"),
            ("ipv6", "http://[::1]:8080/v1"),
            ("mapped", "http://[::ffff:127.0.0.1]/v1"),
            ("localhost", "http://localhost.:8080/v1"),
            ("tls", "https://models.invalid/v1"),
        ] {
            models.insert(
                profile.into(),
                json!({
                    "provider": "openai", "model": "example", "api": "openai-completions",
                    "api_base": endpoint, "credential_ref": format!("file:{}", key.display()),
                }),
            );
        }
        write_private(&path, json!({"schema": 1, "models": models}).to_string());
        let (deployment, warnings) =
            capture_warnings(|| SessionDeployment::for_test_with_model_catalog(&path));
        assert!(deployment.model_configuration_error().is_none());
        let model = deployment.resolve_model("lan").unwrap();
        assert_eq!(
            model.api_base,
            "http://models.invalid:8080/private-path-canary"
        );
        assert_eq!(model.credential.as_bytes(), b"credential-canary");
        for profile in ["ipv4", "ipv6", "mapped", "localhost", "tls"] {
            assert!(deployment.resolve_model(profile).is_ok());
        }
        assert_eq!(warnings.lines().count(), 1, "{warnings}");
        assert!(
            warnings.contains("profile=lan") && warnings.contains("HTTP on a non-loopback host")
        );
        for secret in ["models.invalid", "private-path-canary", "credential-canary"] {
            assert!(!warnings.contains(secret), "{warnings}");
        }
        assert!(!is_https_endpoint(&model.api_base));
    }

    #[test]
    fn invalid_model_entries_log_only_the_profile_and_rule() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        let entry = json!({
            "provider": "openai", "model": "example", "api": "openai-completions",
            "api_base": "https://models.invalid/private-path-canary",
            "credential_ref": "env:CREDENTIAL_REF_CANARY",
        });
        for (field, value, rule) in [
            (
                "api_base",
                json!("http://user:credential-canary@models.invalid/private-path-canary"),
                "api_base must not contain userinfo",
            ),
            (
                "api_base",
                json!("http://@models.invalid/private-path-canary"),
                "api_base must not contain userinfo",
            ),
            (
                "api_base",
                json!("https://models.invalid/private-path-canary?key=credential-canary"),
                "api_base must not contain a query",
            ),
            (
                "api_base",
                json!("https://models.invalid/private-path-canary#credential-canary"),
                "api_base must not contain a fragment",
            ),
            ("api_base", json!(42), "api_base must be a string"),
            (
                "api",
                json!("credential-canary"),
                "api must be openai-completions",
            ),
            ("revision", json!(0), "revision must be positive"),
        ] {
            let mut invalid = entry.clone();
            invalid[field] = value;
            write_private(
                &path,
                json!({"schema": 1, "models": {"solver": invalid}}).to_string(),
            );
            let (deployment, warnings) =
                capture_warnings(|| SessionDeployment::for_test_with_model_catalog(&path));
            let message = deployment.model_configuration_error().unwrap();
            assert!(
                message.contains("'solver'") && message.contains(rule),
                "{message}"
            );
            assert!(warnings.contains(message), "{warnings}");
            assert_eq!(
                deployment.resolve_model("solver").unwrap_err(),
                unavailable(message)
            );
            for secret in [
                "models.invalid",
                "private-path-canary",
                "credential-canary",
                "CREDENTIAL_REF_CANARY",
            ] {
                assert!(!warnings.contains(secret) && !message.contains(secret));
            }
        }
    }

    #[test]
    fn catalog_checks_file_and_defers_credential_reads_until_a_known_selection() {
        let dir = tempfile::tempdir().unwrap();
        let catalog_path = dir.path().join("models.json");
        let credential_path = dir.path().join("solver.key");
        let missing = SessionDeployment {
            models: ModelCatalog::load(&catalog_path),
            templates: Ok(Vec::new()),
            docker_templates: Ok(None),
        };
        assert!(matches!(
            missing.require_models(),
            Err(SessionWireError::Unavailable { message }) if message.contains(MODELS_VAR)
        ));
        let entry = serde_json::json!({
            "provider":"openai", "model":"example", "api":"openai-responses",
            "api_base":"https://models.invalid/v1",
            "credential_ref": format!("file:{}", credential_path.display()),
            "capabilities":{"max_tokens":32}
        });
        let content = serde_json::json!({"schema":1,"models":{"solver":entry}}).to_string();
        write_private(&catalog_path, &content);
        let catalog = ModelCatalog::load(&catalog_path).unwrap();
        assert!(!credential_path.exists());
        assert!(matches!(
            catalog.resolve("unknown"),
            Err(SessionWireError::InvalidRequest { .. })
        ));
        assert!(matches!(
            catalog.resolve("solver"),
            Err(SessionWireError::Unavailable { .. })
        ));

        write_private(&credential_path, "synthetic-key\n");
        let model = catalog.resolve("solver").unwrap();
        assert_eq!(model.profile, "solver");
        assert_eq!(model.revision, 1);
        assert_eq!(model.provider, "openai");
        assert_eq!(model.model, "example");
        assert_eq!(model.api, LlmApi::OpenaiResponses);
        assert_eq!(model.api_base, "https://models.invalid/v1");
        assert_eq!(model.capabilities.unwrap().max_tokens, Some(32));
        assert_eq!(model.credential.as_bytes(), b"synthetic-key");
        assert_eq!(format!("{:?}", model.credential), "[REDACTED]");

        let symlink_path = dir.path().join("linked.json");
        symlink(&catalog_path, &symlink_path).unwrap();
        assert!(ModelCatalog::load(&symlink_path).is_err());
        std::fs::set_permissions(&catalog_path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert!(ModelCatalog::load(&catalog_path).is_err());

        for invalid in [
            content.replace("\"schema\":1", "\"schema\":1,\"schema\":1"),
            content.replace("\"max_tokens\":32", "\"max_tokens\":32,\"unknown\":1"),
            content.replace(
                "https://models.invalid/v1",
                "https://models.invalid/v1?query=1",
            ),
        ] {
            write_private(&catalog_path, invalid);
            assert!(ModelCatalog::load(&catalog_path).is_err());
        }
    }

    #[test]
    fn catalog_duplicates_inside_an_entry_name_the_profile() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        write_private(&path, br#"{"schema":1,"models":{"solver":{"api_base":"credential-canary","api_base":"https://models.invalid"}}}"#);
        let message = ModelCatalog::load(&path).err().unwrap();
        assert!(
            message.contains("'solver'") && message.contains("duplicate keys"),
            "{message}"
        );
        assert!(!message.contains("credential-canary") && !message.contains("models.invalid"));
    }

    #[test]
    fn duplicate_profile_name_is_reported_in_the_log_and_model_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        write_private(
            &path,
            br#"{"schema":1,"models":{"solver":{"api_base":"https://models.invalid/private-path","credential_ref":"env:CREDENTIAL_CANARY"},"solver":{}}}"#,
        );
        let (deployment, warnings) =
            capture_warnings(|| SessionDeployment::for_test_with_model_catalog(&path));
        let message = deployment.model_configuration_error().unwrap();
        assert!(message.contains("'solver'") && message.contains("duplicated in models"));
        assert!(warnings.contains(message));
        assert_eq!(
            deployment.resolve_model("solver").unwrap_err(),
            unavailable(message)
        );
        for secret in ["models.invalid", "private-path", "CREDENTIAL_CANARY"] {
            assert!(!warnings.contains(secret) && !message.contains(secret));
        }
    }

    #[test]
    fn docker_templates_require_private_files_and_strict_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("docker-templates.json");
        let valid = r#"{"schema":1,"templates":{"sandbox":{"image":"example/tool:1","network_mode":"bridge","workspace_root":"/workspace","bootstrap":false}}}"#;
        write_private(&path, valid);
        let catalog = DockerTemplateCatalog::load(&path).unwrap();
        assert_eq!(
            catalog.templates["sandbox"].provider_options(),
            serde_json::json!({"image":"example/tool:1","network_mode":"bridge","workspace_root":"/workspace","bootstrap":false})
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert_eq!(
            DockerTemplateCatalog::load(&path).err(),
            Some(DOCKER_TEMPLATE_FILE_ERROR)
        );
        let linked = dir.path().join("linked.json");
        write_private(&path, valid);
        symlink(&path, &linked).unwrap();
        assert_eq!(
            DockerTemplateCatalog::load(&linked).err(),
            Some(DOCKER_TEMPLATE_FILE_ERROR)
        );

        for invalid in [
            valid.replace(r#""bridge""#, r#""default""#),
            valid.replace(
                r#""bootstrap":false"#,
                r#""bootstrap":false,"bootstrap":true"#,
            ),
            valid.replace(
                r#""bootstrap":false"#,
                r#""bootstrap":false,"unknown":true"#,
            ),
            valid.replace(r#""/workspace""#, r#""workspace""#),
        ] {
            write_private(&path, invalid);
            assert!(DockerTemplateCatalog::load(&path).is_err());
        }
    }

    #[test]
    fn templates_require_unique_names_and_have_a_first_default() {
        let templates = parse_templates("greeting, alternate").unwrap();
        assert_eq!(templates, ["greeting", "alternate"]);
        assert!(parse_templates("greeting,greeting").is_err());
        assert!(parse_templates("greeting,").is_err());
        let mut deployment = SessionDeployment::for_test();
        deployment.templates = Ok(templates);
        assert_eq!(deployment.e2b_template(None).unwrap(), "greeting");
        assert_eq!(
            deployment.e2b_template(Some("alternate")).unwrap(),
            "alternate"
        );
        assert!(deployment.e2b_template(Some("unlisted")).is_err());
    }
}
