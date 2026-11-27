use serde_json::{Map, Value};

const INLINE_E2B_KEY: &str = "provider_inline_key_configured";
const RESTORE_NETWORK_REQUIRED: &str = "provider_restore_network_required";
const RESTORE_API_BASE_REQUIRED: &str = "provider_restore_api_base_required";
const API_BASE_FIELDS: [&str; 4] = ["api_base", "apiBase", "api_url", "apiUrl"];

pub(crate) fn safe_api_base(url: &str) -> bool {
    !url.contains(['@', '?', '#'])
}

/// Options that describe how to restore the provider. Free-form payloads
/// belong to the request that starts the provider.
pub(crate) fn retained_options(options: &Value) -> Value {
    let mut retained = Map::new();
    for key in [
        "api_key_env",
        "domain",
        "sandbox_domain",
        "sandboxDomain",
        "template_id",
        "templateID",
        "template",
        "envd_scheme",
        "envdScheme",
        "home_dir",
        "homeDir",
        "temp_root",
        "tempRoot",
        "default_shell",
        "defaultShell",
        "envd_file_upload",
        "envdFileUpload",
        "username",
        "network_mode",
        "commit",
    ] {
        if options[key].is_string() {
            retained.insert(key.into(), options[key].clone());
        }
    }
    for key in API_BASE_FIELDS {
        if options[key].as_str().is_some_and(safe_api_base) {
            retained.insert(key.into(), options[key].clone());
        }
    }
    for key in ["timeout_secs", "timeout", "envd_port", "envdPort"] {
        if options[key].is_u64() {
            retained.insert(key.into(), options[key].clone());
        }
    }
    for key in [
        "secure",
        "allow_internet_access",
        "allowInternetAccess",
        "auto_pause",
        "autoPause",
        "auto_resume",
        "autoResume",
        "isolate_peers",
        "bootstrap",
        "offline",
    ] {
        if options[key].is_boolean() {
            retained.insert(key.into(), options[key].clone());
        }
    }

    let isolation = &options["isolation"];
    if let Some(kind @ ("workspace" | "unrestricted" | "macos_seatbelt" | "linux_bubblewrap")) =
        isolation["kind"].as_str()
    {
        let mut policy = Map::new();
        policy.insert("kind".into(), Value::String(kind.into()));
        if isolation["allow_network"].is_boolean() {
            policy.insert("allow_network".into(), isolation["allow_network"].clone());
        }
        for key in ["readable_roots", "writable_roots"] {
            if isolation[key]
                .as_array()
                .is_some_and(|roots| roots.iter().all(Value::is_string))
            {
                policy.insert(key.into(), isolation[key].clone());
            }
        }
        retained.insert("isolation".into(), Value::Object(policy));
    }
    Value::Object(retained)
}

pub(crate) fn has_credential(options: &Value, key: &str) -> bool {
    options[key]
        .as_str()
        .is_some_and(|value| !value.trim().is_empty())
}

pub(crate) fn uses_inline_e2b_key(metadata: &Value) -> bool {
    metadata[INLINE_E2B_KEY].as_bool().unwrap_or(false)
        || has_credential(&metadata["provider_options"], "api_key")
}

/// When a restore setting can carry credentials, require a fresh value instead
/// of silently using the provider's default endpoint or network policy.
pub(crate) fn missing_e2b_restore_option(
    metadata: &Value,
    request_options: &Value,
) -> Option<&'static str> {
    let stored = &metadata["provider_options"];
    if (metadata[RESTORE_NETWORK_REQUIRED].as_bool() == Some(true) || !stored["network"].is_null())
        && request_options["network"].is_null()
    {
        return Some("network");
    }
    if (metadata[RESTORE_API_BASE_REQUIRED].as_bool() == Some(true)
        || API_BASE_FIELDS
            .iter()
            .any(|key| stored[*key].as_str().is_some_and(|url| !safe_api_base(url))))
        && !API_BASE_FIELDS
            .iter()
            .any(|key| has_credential(request_options, key))
    {
        return Some("api_base");
    }
    None
}

fn record_restore_requirements(metadata: &mut Value, options: &Value) {
    if !options["network"].is_null() {
        metadata[RESTORE_NETWORK_REQUIRED] = Value::Bool(true);
    }
    if API_BASE_FIELDS.iter().any(|key| {
        options[*key]
            .as_str()
            .is_some_and(|url| !safe_api_base(url))
    }) {
        metadata[RESTORE_API_BASE_REQUIRED] = Value::Bool(true);
    }
}

pub(crate) fn retain_in_metadata(metadata: &mut Value) {
    if metadata.get("provider_options").is_some() {
        let inline_key = uses_inline_e2b_key(metadata);
        let options = metadata["provider_options"].take();
        record_restore_requirements(metadata, &options);
        metadata["provider_options"] = retained_options(&options);
        if inline_key {
            metadata[INLINE_E2B_KEY] = Value::Bool(true);
        }
    }
}

pub(crate) fn record_options(metadata: &mut Value, options: &Value) {
    if !metadata.is_object() {
        *metadata = Value::Object(Map::new());
    }
    let fields = metadata.as_object_mut().unwrap();
    fields.remove(INLINE_E2B_KEY);
    fields.remove(RESTORE_NETWORK_REQUIRED);
    fields.remove(RESTORE_API_BASE_REQUIRED);
    record_restore_requirements(metadata, options);
    if has_credential(options, "api_key") {
        metadata[INLINE_E2B_KEY] = Value::Bool(true);
    }
    metadata["provider_options"] = retained_options(options);
}

pub(crate) fn public_metadata(metadata: &Value) -> Value {
    let mut public = metadata.clone();
    retain_in_metadata(&mut public);
    if let Some(fields) = public.as_object_mut() {
        fields.remove(INLINE_E2B_KEY);
        fields.remove(RESTORE_NETWORK_REQUIRED);
        fields.remove(RESTORE_API_BASE_REQUIRED);
        if let Some(options) = fields
            .get_mut("provider_options")
            .and_then(Value::as_object_mut)
        {
            options.remove("api_key_env");
        }
    }
    public
}
