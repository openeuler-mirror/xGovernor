use super::deployment::{profile_unavailable, valid_profile, SessionDeployment};
use super::json::{decode, invalid_fields};
use serde::Deserialize;
use serde_json::{Map, Value};
use session_contract::{SessionOpenRequest, SessionWireError};

pub(super) fn deployment_only(field: &'static str) -> SessionWireError {
    SessionWireError::InvalidRequest {
        message: format!(
            "Field '{field}' is deployment-only. Select a configured profile by name."
        ),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelSelection {
    profile: String,
}

pub(super) fn take_model(request: &mut Value) -> Result<Option<String>, SessionWireError> {
    let fields = request.as_object_mut().ok_or_else(invalid_fields)?;
    let Some(value) = fields.remove("llm") else {
        return Ok(None);
    };
    let options = value.as_object().ok_or_else(invalid_fields)?;
    for field in [
        "provider",
        "model",
        "api_base",
        "api",
        "capabilities",
        "api_key_env",
        "api_key",
    ] {
        if options.contains_key(field) {
            return Err(deployment_only(field));
        }
    }
    let choice: ModelSelection = decode(value)?;
    if !valid_profile(&choice.profile) {
        return Err(invalid_fields());
    }
    fields.insert("llm".into(), serde_json::json!({"profile": choice.profile}));
    Ok(Some(choice.profile))
}

/// Validate a selected profile for slash-command admission.
pub(super) fn check_model(
    deployment: &SessionDeployment,
    profile: Option<&str>,
) -> Result<(), SessionWireError> {
    if let Some(name) = profile {
        deployment.resolve_model(name)?;
    }
    Ok(())
}

pub(super) fn check_extensions(request: &Value, open: bool) -> Result<(), SessionWireError> {
    let Some(extensions) = request.get("ext") else {
        return Ok(());
    };
    let fields = extensions.as_object().ok_or_else(invalid_fields)?;
    for (namespace, input) in fields {
        if input.get("tool_backend_id").is_some()
            || (input.get("backend_id").is_some()
                && (!open || !matches!(namespace.as_str(), "runtime_pi" | "xiaoo")))
        {
            return Err(deployment_only("backend_id"));
        }
    }
    for (namespace, fields) in [
        (
            "runtime_pi",
            &["executable", "extension_dir", "discovery"][..],
        ),
        (
            "xiaoo",
            &[
                "provider",
                "model",
                "api_base",
                "api_key_env",
                "api_key",
                "model_profiles",
            ][..],
        ),
    ] {
        if let Some(value) = extensions.get(namespace) {
            let options = value.as_object().ok_or_else(invalid_fields)?;
            for field in fields {
                if options.contains_key(*field) {
                    return Err(deployment_only(field));
                }
            }
        }
    }
    Ok(())
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct E2bOptions {
    #[serde(default)]
    timeout_secs: Option<u64>,
}

fn provider_field(key: &str) -> Option<&'static str> {
    Some(match key {
        "timeout_secs" | "timeout" => "timeout_secs",
        "api_key" => "api_key",
        "api_key_env" => "api_key_env",
        "api_base" | "apiBase" | "api_url" | "apiUrl" => "api_base",
        "domain" | "sandbox_domain" | "sandboxDomain" => "domain",
        "template_id" | "templateID" | "template" => "template_id",
        "envd_port" | "envdPort" => "envd_port",
        "envd_scheme" | "envdScheme" => "envd_scheme",
        "workspace_root" | "workspaceRoot" | "remoteWorkspaceRoot" => "workspace_root",
        "home_dir" | "homeDir" => "home_dir",
        "temp_root" | "tempRoot" => "temp_root",
        "default_shell" | "defaultShell" => "default_shell",
        "envd_file_upload" | "envdFileUpload" => "envd_file_upload",
        "allow_internet_access" | "allowInternetAccess" => "allow_internet_access",
        "auto_pause" | "autoPause" => "auto_pause",
        "auto_resume" | "autoResume" => "auto_resume",
        "env_vars" | "envVars" => "env_vars",
        "volume_mounts" | "volumeMounts" => "volume_mounts",
        "secure" => "secure",
        "username" => "username",
        "metadata" => "metadata",
        "network" => "network",
        "mcp" => "mcp",
        "bootstrap" => "bootstrap",
        "image" => "image",
        "network_mode" => "network_mode",
        "isolate_peers" => "isolate_peers",
        _ => return None,
    })
}

fn provider_options(request: &Value) -> Result<Option<&Value>, SessionWireError> {
    let Some(deployment) = request.get("deployment") else {
        return Ok(None);
    };
    let Some(options) = deployment
        .as_object()
        .ok_or_else(invalid_fields)?
        .get("options")
    else {
        return Ok(None);
    };
    let options = options.as_object().ok_or_else(invalid_fields)?;
    if options.keys().any(|name| name != "provider_options") {
        return Err(invalid_fields());
    }
    Ok(options.get("provider_options"))
}

fn normalized_provider_options(options: &Value) -> Result<Map<String, Value>, SessionWireError> {
    let options = options.as_object().ok_or_else(invalid_fields)?;
    let mut normalized = Map::new();
    for (key, value) in options {
        let key = provider_field(key).ok_or_else(invalid_fields)?;
        if normalized.insert(key.to_owned(), value.clone()).is_some() {
            return Err(invalid_fields());
        }
    }
    for key in normalized.keys() {
        if key != "timeout_secs" {
            return Err(deployment_only(
                provider_field(key).expect("normalized provider field"),
            ));
        }
    }
    if normalized
        .get("timeout_secs")
        .is_some_and(|value| value.as_u64().is_none_or(|secs| secs == 0))
    {
        return Err(invalid_fields());
    }
    Ok(normalized)
}

pub(super) fn check_restore_options(request: &Value) -> Result<(), SessionWireError> {
    if request["workspace"]["kind"].as_str() == Some("local_path") {
        return Err(profile_unavailable());
    }
    if let Some(options) = provider_options(request)? {
        normalized_provider_options(options)?;
        return Err(deployment_only("provider_options"));
    }
    Ok(())
}

pub(super) fn open(
    mut body: Value,
    deployment: &SessionDeployment,
) -> Result<(SessionOpenRequest, Option<String>), SessionWireError> {
    let profile = take_model(&mut body)?;
    check_extensions(&body, true)?;
    let template = body
        .as_object_mut()
        .ok_or_else(invalid_fields)?
        .remove("template")
        .map(|value| {
            value
                .as_str()
                .filter(|name| valid_profile(name))
                .map(str::to_owned)
                .ok_or_else(invalid_fields)
        })
        .transpose()?;
    let options = provider_options(&body)?
        .map(normalized_provider_options)
        .transpose()?;
    let mut request: SessionOpenRequest = decode(body)?;
    if matches!(
        request.workspace,
        session_contract::WorkspaceSpec::LocalPath { .. }
    ) {
        return Err(profile_unavailable());
    }

    let runtime = request.runtime_kind.as_deref().unwrap_or("pi");
    let namespace = match runtime {
        "pi" => "runtime_pi",
        "xiaoo" => "xiaoo",
        _ => return Err(profile_unavailable()),
    };
    let backend = request
        .ext
        .get(namespace)
        .and_then(|ext| ext.get("backend_id"));
    if request
        .ext
        .iter()
        .any(|(other, input)| other != namespace && input.get("backend_id").is_some())
    {
        return Err(profile_unavailable());
    }
    match backend {
        Some(value) if value.as_str() == Some("e2b") => {
            let options: E2bOptions = options
                .map(Value::Object)
                .map(decode)
                .transpose()?
                .unwrap_or_default();
            let template = deployment.e2b_template(template.as_deref())?;
            let mut internal = serde_json::json!({"template_id": template});
            if let Some(timeout_secs) = options.timeout_secs {
                internal["timeout_secs"] = timeout_secs.into();
            }
            request.deployment.options =
                serde_json::json!({"template": template, "provider_options": internal});
        }
        Some(value) if value.as_str() == Some("docker") => {
            if options.is_some() {
                return Err(deployment_only("provider_options"));
            }
            let selected = deployment.docker_template(template.as_deref())?;
            request.deployment.options = serde_json::json!({
                "template": template,
                "provider_options": selected.provider_options()
            });
        }
        None if template.is_none() && options.is_none() => {}
        _ => return Err(profile_unavailable()),
    }
    Ok((request, profile))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn selects_only_deployed_templates_and_rebuilds_the_e2b_options() {
        let deployment = SessionDeployment::for_test();
        let base = json!({
            "conversation_id":"conversation", "sender_id":"sender",
            "ext":{"runtime_pi":{"backend_id":"e2b"}}
        });
        let (default, _) = open(base.clone(), &deployment).unwrap();
        assert_eq!(
            default.deployment.options["provider_options"],
            json!({"template_id":"greeting"})
        );

        let mut requested = base.clone();
        requested["template"] = json!("alternate");
        requested["llm"] = json!({"profile":"solver"});
        requested["deployment"] = json!({"options":{"provider_options":{"timeout":120}}});
        let (admitted, profile) = open(requested.clone(), &deployment).unwrap();
        assert_eq!(profile.as_deref(), Some("solver"));
        assert_eq!(admitted.llm.unwrap().profile, "solver");
        assert_eq!(
            admitted.deployment.options["provider_options"],
            json!({"template_id":"alternate","timeout_secs":120})
        );
        requested["template"] = json!("unlisted");
        assert!(open(requested, &deployment).is_err());

        for (options, expected) in [
            (json!({"apiUrl":null}), deployment_only("api_base")),
            (json!({"templateID":null}), deployment_only("template_id")),
            (json!({"bootstrap":null}), deployment_only("bootstrap")),
            (json!({"timeout":90,"timeout_secs":120}), invalid_fields()),
            (json!({"timeout_secs":null}), invalid_fields()),
        ] {
            let mut request = base.clone();
            request["deployment"] = json!({"options":{"provider_options":options}});
            assert_eq!(open(request, &deployment).unwrap_err(), expected);
        }

        let mut docker = base;
        docker["ext"]["runtime_pi"]["backend_id"] = json!("docker");
        assert!(open(docker.clone(), &deployment).is_err());
        docker["template"] = json!("isolated");
        let (admitted, _) = open(docker.clone(), &deployment).unwrap();
        assert_eq!(
            admitted.deployment.options["provider_options"],
            json!({
                "image":"example/tool:1", "network_mode":"none",
                "workspace_root":"/workspace/repo", "bootstrap":true
            })
        );
        docker["template"] = json!("unlisted");
        assert_eq!(
            open(docker.clone(), &deployment).unwrap_err(),
            profile_unavailable()
        );
        docker["template"] = json!("isolated");
        docker["deployment"] = json!({"options":{"provider_options":{}}});
        assert_eq!(
            open(docker, &deployment).unwrap_err(),
            deployment_only("provider_options")
        );
    }
}
