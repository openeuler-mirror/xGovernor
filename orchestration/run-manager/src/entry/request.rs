use orchestration_contract::execution::{Isolation, NetworkPolicy};
use orchestration_contract::run::{RunError, RunErrorCode, StartRequest};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::config::{task_requirements, Configuration};

fn invalid_start(message: &str) -> RunError {
    RunError::new(RunErrorCode::InvalidRequest, message)
}

pub(crate) fn validate_start_request(request: &StartRequest) -> Result<(), RunError> {
    if let Some(model) = &request.config.opencode_model {
        // Provider is also used as an auth CLI argument and a policy resource.
        let valid = |value: &str| {
            !value.is_empty()
                && value.len() <= 256
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.:/@+".contains(&b))
        };
        if !valid(&model.provider_id)
            || model.provider_id.starts_with('-')
            || model.provider_id.contains('/')
            || !valid(&model.id)
            || model
                .variant
                .as_deref()
                .is_some_and(|variant| !valid(variant))
        {
            return Err(invalid_start("invalid OpenCode model selection"));
        }
    }
    if request.start_key.trim().is_empty()
        || request.start_key.len() > 256
        || request.goal.trim().is_empty()
    {
        return Err(invalid_start(
            "a bounded start key and nonempty goal are required",
        ));
    }
    if matches!(&request.code_source, orchestration_contract::run::CodeSource::Task { task, .. }
        if task != "generic")
    {
        return Err(invalid_start("unknown task name"));
    }
    Ok(())
}

pub fn normalize_start_request(
    mut value: Value,
    cli_name: Option<&str>,
    options: Option<Map<String, Value>>,
    deployment: Option<&Configuration>,
) -> Result<StartRequest, RunError> {
    orchestration_query::validate_start_fields(&value)?;
    let fields = value
        .as_object_mut()
        .ok_or_else(|| invalid_start("start request must be an object"))?;
    let prompt_profile = fields.remove("prompt_profile");
    let name = fields
        .remove("algorithm")
        .map(|name| {
            serde_json::from_value::<String>(name)
                .map_err(|_| invalid_start("algorithm must be a string"))
        })
        .transpose()?;
    if matches!((name.as_deref(), cli_name), (Some(raw), Some(cli)) if raw != cli) {
        return Err(invalid_start("--algorithm conflicts with algorithm"));
    }
    let name = name.as_deref().or(cli_name);
    let mut parameters = fields
        .remove("algorithm_parameters")
        .map(|parameters| {
            serde_json::from_value::<Map<String, Value>>(parameters)
                .map_err(|_| invalid_start("algorithm_parameters must be an object"))
        })
        .transpose()?;
    if let Some(options) = options {
        let merged = parameters.get_or_insert_with(Map::new);
        for (key, value) in options {
            if merged.insert(key.clone(), value).is_some() {
                return Err(invalid_start(&format!(
                    "repeated algorithm parameter {key}"
                )));
            }
        }
    }
    let task = value["code_source"]["task"].as_str().unwrap_or("generic");
    let network = deployment
        .and_then(|config| config.task(task))
        .map(|task| task.network)
        .unwrap_or(NetworkPolicy::AllowInternet);
    let isolation = if value["code_source"]["kind"] == "local_repository" {
        Isolation::Workspace
    } else {
        Isolation::Sandbox
    };
    let config = value
        .get_mut("config")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| invalid_start("config must be an object"))?;
    config
        .entry("backend")
        .or_insert_with(|| json!({"selection":"auto"}));
    config
        .entry("network_policy")
        .or_insert_with(|| json!(network));
    let default_requirements = !config.contains_key("requirements");
    config
        .entry("requirements")
        .or_insert_with(|| json!(task_requirements(isolation)));
    if let Some(algorithm) = config.get("algorithm") {
        if name.is_some_and(|name| algorithm["namespace"].as_str() != Some(name)) {
            return Err(invalid_start(
                "algorithm conflicts with config.algorithm.namespace",
            ));
        }
        if parameters
            .is_some_and(|parameters| algorithm["parameters"].as_object() != Some(&parameters))
        {
            return Err(invalid_start(
                "algorithm_parameters conflicts with config.algorithm.parameters",
            ));
        }
    } else {
        let name = name
            .or_else(|| deployment.map(Configuration::default_algorithm))
            .unwrap_or(orchestration_contract::DEFAULT_ALGORITHM);
        let spec = orchestration_contract::algorithm(name);
        config.insert(
            "algorithm".into(),
            json!({
                "namespace": name,
                "version": spec.map_or("1", |s| &s.version),
                "schema": spec.map(|s| s.schema.clone()).unwrap_or_else(|| format!("urn:xgovernor:{name}:run-config:1")),
                "parameters": parameters.unwrap_or_default(),
            }),
        );
    }
    let mut request: StartRequest =
        serde_json::from_value(value).map_err(|_| invalid_start("invalid start request"))?;
    // Only default generic Docker requests to the shared-kernel boundary.
    // Explicit requirements are enforced unchanged by select_backend.
    if default_requirements
        && deployment
            .and_then(|cfg| cfg.generic_docker(&request))
            .is_some()
    {
        request.config.requirements.isolation = Isolation::Container;
    }
    let algorithm = &mut request.config.algorithm;
    if let Some(profile) = prompt_profile {
        if algorithm
            .parameters
            .insert("prompt_profile".into(), profile)
            .is_some()
        {
            return Err(invalid_start("repeated prompt_profile"));
        }
    }
    let configured =
        deployment.and_then(|config| config.algorithm_parameters.get(&algorithm.namespace));
    let mut parameters: BTreeMap<String, Value> = configured
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| invalid_start("algorithm defaults must be an object"))?
        .unwrap_or_default();
    if parameters.contains_key("prompt_profile") {
        return Err(invalid_start(
            "select a named prompt profile per run, not in deployment defaults",
        ));
    }
    let spec = orchestration_contract::algorithm(&algorithm.namespace);
    if algorithm.parameters.contains_key("prompt_profile")
        && !spec.is_some_and(|s| s.prompt_profile)
    {
        return Err(invalid_start("algorithm does not support prompt_profile"));
    }
    if (algorithm.parameters.contains_key("preset") || parameters.contains_key("preset"))
        && !spec.is_some_and(|s| s.preset)
    {
        return Err(invalid_start("algorithm does not support preset"));
    }
    if let Some(spec) = spec {
        if algorithm.version != spec.version || algorithm.schema != spec.schema {
            return Err(invalid_start("algorithm version or schema mismatch"));
        }
        let mut snapshot = None;
        if let Some(profile) = algorithm.parameters.get_mut("prompt_profile") {
            let name = profile
                .as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.chars().count() <= 128
                        && !s.chars().any(|c| c.is_whitespace() || c.is_control())
                })
                .ok_or_else(|| invalid_start("prompt_profile must be a configured name"))?;
            let selected = deployment
                .and_then(|cfg| cfg.prompt_profiles.get(name))
                .ok_or_else(|| invalid_start(&format!("unknown prompt profile: {name}")))?;
            let data = selected
                .snapshot(name)
                .map_err(|message| invalid_start(&message))?;
            *profile = crate::config::profile_metadata(&data);
            snapshot = Some(data);
        }
        let python = deployment
            .map(|config| config.python_executable.as_path())
            .unwrap_or_else(|| Path::new("python3"));
        algorithm.parameters = managed_parameters(
            spec,
            python,
            &parameters,
            &algorithm.parameters,
            snapshot.as_ref(),
        )?;
    } else {
        parameters.append(&mut algorithm.parameters);
        algorithm.parameters = parameters;
    }

    validate_start_request(&request)?;
    if let Some(deployment) = deployment {
        deployment.limits.validate_run_input(&request)?;
    }
    Ok(request)
}

/// Use the installed algorithm's schema and validator before admission.
fn managed_parameters(
    spec: &orchestration_contract::Algorithm,
    python: &Path,
    configured: &BTreeMap<String, Value>,
    overrides: &BTreeMap<String, Value>,
    snapshot: Option<&Value>,
) -> Result<BTreeMap<String, Value>, RunError> {
    let unavailable = || {
        invalid_start(&format!(
            "could not run the {} parameter validator",
            spec.module
        ))
    };
    let mut child = Command::new(python)
        .args(["-I", "-B", "-m", &spec.module])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| unavailable())?;
    let layers = [configured, overrides];
    let stdin = child.stdin.take().unwrap();
    let sent = match snapshot {
        Some(data) => serde_json::to_writer(stdin, &json!({"layers": layers, "snapshot":data})),
        None => serde_json::to_writer(stdin, &layers),
    };
    let output = child.wait_with_output().map_err(|_| unavailable())?;
    if sent.is_err() || !output.status.success() {
        return Err(unavailable());
    }
    let result: Value = serde_json::from_slice(&output.stdout).map_err(|_| unavailable())?;
    if let Value::String(message) = result {
        return Err(invalid_start(&message));
    }
    if let Some(roles) = result["roles"].as_object() {
        if let Some(role) = roles.keys().find(|role| !spec.roles.contains(role)) {
            return Err(invalid_start(&format!("unsupported role: {role}")));
        }
    }
    serde_json::from_value(result).map_err(|_| unavailable())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn write_algorithm_parameter_config(root: &Path, parameters: Value) -> PathBuf {
        let path = root.join("config.json");
        let config = json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms",
            "python_executable":std::env::var("XGOVERNOR_TEST_PYTHON")
                .unwrap_or_else(|_| "python3".into()),
            "algorithm_parameters":parameters,
        });
        std::fs::write(&path, config.to_string()).unwrap();
        path
    }

    #[test]
    fn installed_early_stop_defaults_survive_presets_and_allow_run_overrides() {
        let config: Configuration =
            serde_json::from_str(include_str!("../../../cli/examples/config.json")).unwrap();
        let start = |parameters: Value| {
            normalize_start_request(
                json!({
                    "start_key":"key", "goal":"fix", "content":"",
                    "code_source":{"kind":"local_repository","path":"."},
                    "config":{}, "approval":{}, "algorithm_parameters":parameters,
                }),
                None,
                None,
                Some(&config),
            )
            .unwrap()
            .config
            .algorithm
            .parameters
        };
        for preset in ["Low", "Medium", "High", "Custom"] {
            let params = start(json!({"preset":preset}));
            assert_eq!(params["early_stop"], true);
            assert_eq!(params["early_stop_patience"], 3);
        }
        assert_eq!(start(json!({}))["early_stop"], true);
        let params = start(json!({"preset":"High", "early_stop":false, "early_stop_patience":2}));
        assert_eq!(params["early_stop"], false);
        assert_eq!(params["early_stop_patience"], 2);
    }

    #[test]
    fn invalid_parameters_reject_start() {
        let mut request = json!({
            "start_key":"key", "goal":"fix", "content":"",
            "code_source":{"kind":"local_repository","path":"."},
            "config":{}, "approval":{},
        });
        for (parameters, key) in [
            (json!({"roles":{"solver-init":{"model":" "}}}), "model"),
            (json!({"branching":0}), "branching"),
            (json!({"max_iters":0}), "max_iters"),
            (json!({"max_iters":true}), "max_iters"),
            (json!({"branching":"3"}), "branching"),
        ] {
            request["algorithm_parameters"] = parameters;
            let error = normalize_start_request(request.clone(), None, None, None).unwrap_err();
            assert_eq!(error.code, RunErrorCode::InvalidRequest);
            assert!(error.message.contains(key), "{error}");
        }
    }

    #[test]
    fn configured_algorithm_defaults_are_between_built_in_and_run_parameters() {
        let root = tempfile::tempdir().unwrap();
        let config = Configuration::load(&write_algorithm_parameter_config(
            root.path(),
            json!({
                "mcts":{"branching":5,"max_concurrent":4},
                "unused":{"max_iters":0},
            }),
        ))
        .unwrap();
        let mut raw = json!({
            "start_key":"key", "goal":"fix", "content":"",
            "code_source":{"kind":"local_repository","path":"."},
            "config":{}, "approval":{},
        });
        let overrides = json!({"max_concurrent":2});
        let request = normalize_start_request(
            raw.clone(),
            None,
            overrides.as_object().cloned(),
            Some(&config),
        )
        .unwrap();
        let parameters = &request.config.algorithm.parameters;
        assert_eq!(parameters["max_iters"], 3);
        assert_eq!(parameters["branching"], 5);
        assert_eq!(parameters["max_concurrent"], 2);

        raw["algorithm_parameters"] = overrides.clone();
        assert_eq!(
            normalize_start_request(raw.clone(), None, None, Some(&config)).unwrap(),
            request
        );
        raw.as_object_mut().unwrap().remove("algorithm_parameters");
        raw["config"]["algorithm"] = json!({
            "namespace":"mcts", "version":"1", "schema":"urn:xgovernor:mcts:run-config:1",
            "parameters":overrides,
        });
        assert_eq!(
            normalize_start_request(raw, None, None, Some(&config)).unwrap(),
            request
        );
    }

    #[test]
    fn admission_and_managed_execution_use_the_same_defaults() {
        let root = tempfile::tempdir().unwrap();
        let config =
            Configuration::load(&write_algorithm_parameter_config(root.path(), json!({}))).unwrap();
        let request = normalize_start_request(
            json!({
                "start_key":"key", "goal":"fix", "content":"",
                "code_source":{"kind":"local_repository","path":"."},
                "config":{}, "approval":{},
            }),
            None,
            None,
            Some(&config),
        )
        .unwrap();
        let check = concat!(
            "import json\n",
            "from xgovernor_mcts.bridge.managed import DEFAULTS, SCHEMA, validate_parameters\n",
            "required = {k: DEFAULTS[k] for k in SCHEMA['required']}\n",
            "print(json.dumps(validate_parameters(required)))",
        );
        let output = Command::new(&config.python_executable)
            .args(["-I", "-B", "-c", check])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let runtime: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(json!(request.config.algorithm.parameters), runtime);
    }
}

#[test]
fn sample_defaults_and_explicit_selection_use_only_the_chosen_parameters() {
    use super::command::Command;
    let dir = tempfile::tempdir().unwrap();
    let profile = "字".repeat(128);
    let mut deployment: Configuration = serde_json::from_value(json!({
        "runs_dir":"runs", "algorithms_dir":"algorithms", "algorithm":"bon",
        "algorithm_parameters":{"bon":{"n":4},"mcts":false},
        "prompt_profiles":{profile.clone():{"directory":dir.path()}}
    }))
    .unwrap();
    let file = dir.path().join("turn_solver_step.txt");
    std::fs::write(&file, "check {{feedback}}").unwrap();
    let start = |config: &Configuration, text: &str| {
        Command::parse(text, false).and_then(|cmd| cmd.request(config, None))
    };
    let request = start(&deployment, "fix").unwrap().0;
    assert_eq!(request.config.algorithm.namespace, "bon");
    assert_eq!(request.config.algorithm.parameters["n"], 4);
    assert_eq!(request.config.algorithm.parameters["max_concurrent"], 3);
    let text = format!("--param n=1 --prompt-profile {profile} -- fix");
    let request = start(&deployment, &text).unwrap().0;
    assert_eq!(request.config.algorithm.parameters["n"], 1);
    assert_eq!(
        request.config.algorithm.parameters["prompt_profile"]["turns"],
        json!(["solver-step"])
    );
    for bad in [
        "--preset Low fix",
        "--param branching=2 fix",
        "--param n=0 fix",
        "--param n=1 --param n=2 fix",
    ] {
        assert!(start(&deployment, bad).is_err());
    }
    let mut raw = json!(request);
    raw["config"]["algorithm"]["schema"] = json!("urn:xgovernor:mcts:run-config:1");
    raw["config"]["algorithm"]["parameters"] = json!({});
    assert!(normalize_start_request(raw, None, None, Some(&deployment)).is_err());
    deployment.algorithm_parameters.clear();
    assert_eq!(
        start(&deployment, "-a mcts fix")
            .unwrap()
            .0
            .config
            .algorithm
            .namespace,
        "mcts"
    );
    deployment.python_executable = dir.path().join("missing");
    assert!(start(&deployment, "fix").is_err());
    assert_eq!(
        start(&deployment, "-a external fix")
            .unwrap()
            .0
            .config
            .algorithm
            .namespace,
        "external"
    );
}
