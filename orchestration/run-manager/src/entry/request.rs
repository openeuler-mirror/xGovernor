use orchestration_contract::execution::Isolation;
use orchestration_contract::run::{CodeSource, RunError, RunErrorCode, StartRequest};
use serde_json::{json, Map, Value};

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
        let mut defaults = if name == "mcts" { defaults } else { Map::new() };
        defaults.extend(parameters.into_iter().flatten());
        config.insert(
            "algorithm".into(),
            json!({
                "namespace": name,
                "version": "1",
                "schema": format!("urn:xgovernor:{name}:run-config:1"),
                "parameters": defaults,
            }),
        );
    }
    let mut request: StartRequest =
        serde_json::from_value(value).map_err(|_| invalid_start("invalid start request"))?;
    let algorithm = &mut request.config.algorithm;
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
