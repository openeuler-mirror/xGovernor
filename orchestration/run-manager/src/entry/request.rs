use orchestration_contract::execution::Isolation;
use orchestration_contract::run::{CodeSource, RunError, RunErrorCode, StartRequest};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

use crate::config::{task_registration, Configuration, TaskRegistration};

fn invalid_start(message: &str) -> RunError {
    RunError::new(RunErrorCode::InvalidRequest, message)
}

pub(crate) fn validate_start_request(request: &StartRequest) -> Result<(), RunError> {
    if request.start_key.trim().is_empty()
        || request.start_key.len() > 256
        || request.goal.trim().is_empty()
    {
        return Err(invalid_start(
            "a bounded start key and nonempty goal are required",
        ));
    }
    if matches!(&request.code_source, orchestration_contract::run::CodeSource::Task { task, .. }
        if task_registration(task).is_none())
    {
        return Err(invalid_start("unknown task name"));
    }
    Ok(())
}

pub fn normalize_start_request(
    mut value: Value,
    cli_name: Option<&str>,
    parameters: Option<Map<String, Value>>,
    deployment: Option<&Configuration>,
) -> Result<StartRequest, RunError> {
    orchestration_mcp::validate_start_fields(&value)?;
    let fields = value
        .as_object_mut()
        .ok_or_else(|| invalid_start("start request must be an object"))?;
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
    let parameters = fields
        .remove("algorithm_parameters")
        .map(|parameters| {
            serde_json::from_value::<Map<String, Value>>(parameters)
                .map_err(|_| invalid_start("algorithm_parameters must be an object"))
        })
        .transpose()?
        .or(parameters);
    let task = value["code_source"]["task"].as_str().unwrap_or("generic");
    let registration = task_registration(task).ok_or_else(|| invalid_start("unknown task name"))?;
    let network = deployment
        .and_then(|config| config.task(task))
        .map(|task| task.network)
        .unwrap_or(registration.network);
    let defaults = mcts_parameters(registration, &value["code_source"]["reference"]);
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
    config
        .entry("requirements")
        .or_insert_with(|| json!(registration.requirements(isolation)));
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
        let name = name.unwrap_or("mcts");
        config.insert(
            "algorithm".into(),
            json!({
                "namespace": name,
                "version": "1",
                "schema": format!("urn:xgovernor:{name}:run-config:1"),
                "parameters": parameters.unwrap_or_default(),
            }),
        );
    }
    let mut request: StartRequest =
        serde_json::from_value(value).map_err(|_| invalid_start("invalid start request"))?;
    let algorithm = &mut request.config.algorithm;
    let mut effective = BTreeMap::new();
    if algorithm.namespace == "mcts" {
        effective.extend(defaults);
    }
    if let Some(configured) =
        deployment.and_then(|config| config.algorithm_parameters.get(&algorithm.namespace))
    {
        effective.extend(configured.clone());
    }
    effective.append(&mut algorithm.parameters);
    algorithm.parameters = effective;

    if algorithm.namespace == "mcts" {
        let parameters = &mut algorithm.parameters;
        if let (CodeSource::Task { reference, .. }, "sweverified") =
            (&request.code_source, registration.mode)
        {
            let task = parameters.entry("task".into()).or_insert_with(
                || json!({"mode":"sweverified","arguments":{"instance_id":reference}}),
            );
            if task["mode"] != "sweverified"
                || task["arguments"]["instance_id"].as_str() != Some(reference)
            {
                return Err(invalid_start(
                    "SWE-bench code source requires sweverified mode and a matching instance_id",
                ));
            }
        } else if parameters
            .get("task")
            .is_some_and(|task| task["mode"] == "sweverified")
        {
            return Err(invalid_start(
                "sweverified mode requires a SWE-bench code source",
            ));
        }
    }
    validate_start_request(&request)?;
    if let Some(deployment) = deployment {
        deployment.limits.validate_run_input(&request)?;
    }
    Ok(request)
}

fn mcts_parameters(task: &TaskRegistration, reference: &Value) -> Map<String, Value> {
    let mut spec = json!({"mode": task.mode});
    if let Some(argument) = task.reference_argument {
        spec["arguments"] = json!({(argument): reference});
    }
    Map::from_iter([
        ("max_iters".into(), json!(3)),
        ("branching".into(), json!(3)),
        ("max_concurrent".into(), json!(3)),
        ("task".into(), spec),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestration_contract::{execution::NetworkPolicy, run::BackendSelection};
    use std::path::{Path, PathBuf};
    use std::process::Command;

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
    fn invalid_configured_algorithm_defaults_are_rejected_at_algorithm_start() {
        let root = tempfile::tempdir().unwrap();
        let path = write_algorithm_parameter_config(root.path(), json!({"mcts":{"max_iters":0}}));
        let config = Configuration::load(&path).unwrap();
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
        let runtime = root.path().join("runtime.json");
        std::fs::write(&runtime, json!({"request":request}).to_string()).unwrap();
        let output = Command::new(&config.python_executable)
            .args([
                "-B",
                "-c",
                "from xgovernor_mcts.bridge.managed import main; main()",
            ])
            .current_dir(root.path())
            .env("XGOVERNOR_TASK_RUNTIME", runtime)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "MCTS accepted max_iters=0");
        assert!(
            error.contains("ValidationError") && error.contains("max_iters"),
            "{error}"
        );
    }

    #[test]
    fn omitted_mcts_parameters_use_the_default_search_scale() {
        let request = normalize_start_request(
            json!({
                "start_key":"key", "goal":"fix", "content":"",
                "code_source":{"kind":"local_repository","path":"."},
                "config":{}, "approval":{},
            }),
            None,
            None,
            None,
        )
        .unwrap();
        let parameters = request.config.algorithm.parameters;
        assert_eq!(parameters["max_iters"], 3);
        assert_eq!(parameters["branching"], 3);
        assert_eq!(parameters["max_concurrent"], 3);
    }

    #[test]
    fn omitted_request_fields_use_task_defaults_and_invalid_requests_have_stable_codes() {
        let raw = json!({
            "start_key":"key", "goal":"fix", "content":"",
            "code_source":{"kind":"task","task":"swe-bench","reference":"dataset__repo-1"},
            "config":{}, "approval":{},
        });
        let mut deployment: Configuration = serde_json::from_value(json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms", "models":{},
        }))
        .unwrap();
        fn normalize(raw: Value, deployment: &Configuration) -> Result<StartRequest, RunError> {
            normalize_start_request(raw, None, None, Some(deployment))
        }
        let request = normalize(raw.clone(), &deployment).unwrap();
        assert_eq!(request.config.backend, BackendSelection::Auto);
        assert_eq!(request.config.algorithm.namespace, "mcts");
        assert_eq!(
            request.config.algorithm.parameters["task"]["mode"],
            "sweverified"
        );
        assert_eq!(request.config.network_policy, NetworkPolicy::AllowInternet);
        let mut generic = raw.clone();
        generic["code_source"] = json!({"kind":"local_repository","path":"."});
        assert_eq!(
            normalize(generic, &deployment)
                .unwrap()
                .config
                .network_policy,
            NetworkPolicy::AllowInternet
        );
        let mut explicit = raw.clone();
        explicit["config"]["network_policy"] = json!("offline");
        assert_eq!(
            normalize(explicit, &deployment)
                .unwrap()
                .config
                .network_policy,
            NetworkPolicy::Offline
        );

        assert!(normalize(
            {
                let mut large = raw.clone();
                large["goal"] = json!("x".repeat(16 * 1024 + 1));
                large
            },
            &deployment
        )
        .is_ok());
        deployment.limits.goal_max_bytes = Some(16 * 1024);
        deployment.limits.context_max_bytes = Some(64 * 1024);
        for (field, limit) in [
            ("start_key", 256),
            ("goal", 16 * 1024),
            ("content", 64 * 1024),
        ] {
            let mut invalid = raw.clone();
            invalid[field] = json!("x".repeat(limit + 1));
            assert_eq!(
                normalize(invalid, &deployment).unwrap_err().code,
                RunErrorCode::InvalidRequest
            );
        }
        for task in [
            json!({"mode":"generic"}),
            json!({"mode":"sweverified","arguments":{"instance_id":"another-instance"}}),
        ] {
            let mut conflicting = raw.clone();
            conflicting["algorithm_parameters"] = json!({"task":task});
            assert_eq!(
                normalize(conflicting, &deployment).unwrap_err().code,
                RunErrorCode::InvalidRequest
            );
        }
        let mut unknown = raw.clone();
        unknown["code_source"]["task"] = json!("unregistered");
        assert_eq!(
            normalize(unknown, &deployment).unwrap_err().code,
            RunErrorCode::InvalidRequest
        );
    }
}
