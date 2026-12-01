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
    if request.config.budget != request.approval.budget {
        return Err(RunError::new(
            RunErrorCode::BudgetApprovalMismatch,
            "budget approval does not match requested limits",
        ));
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
    if let Some(defaults) = deployment
        .and_then(|d| d.defaults.as_ref())
        .and_then(|d| d.budget.as_ref())
    {
        let defaults = json!(defaults);
        for section in ["config", "approval"] {
            if let Some(fields) = value.get_mut(section).and_then(Value::as_object_mut) {
                if let Some(budget) = fields
                    .entry("budget")
                    .or_insert_with(|| json!({}))
                    .as_object_mut()
                {
                    for (key, default) in defaults.as_object().expect("budget object") {
                        budget.entry(key).or_insert_with(|| default.clone());
                    }
                }
            }
        }
    }
    let task = value["code_source"]["task"].as_str().unwrap_or("generic");
    let registration = task_registration(task).ok_or_else(|| invalid_start("unknown task name"))?;
    let network = deployment
        .and_then(|config| config.task(task))
        .map(|task| task.network)
        .unwrap_or(registration.network);
    let defaults = mcts_parameters(registration, &value["code_source"]["reference"]);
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
        .or_insert_with(|| json!(registration.requirements()));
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
        ("max_iters".into(), json!(1)),
        ("branching".into(), json!(2)),
        ("max_concurrent".into(), json!(1)),
        ("task".into(), spec),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestration_contract::{execution::NetworkPolicy, run::BackendSelection};

    #[test]
    fn omitted_request_fields_use_task_defaults_and_invalid_requests_have_stable_codes() {
        let budget = json!({"max_tokens":100,"max_time_ms":1000});
        let raw = json!({
            "start_key":"key", "goal":"fix", "content":"",
            "code_source":{"kind":"task","task":"swe-bench","reference":"dataset__repo-1"},
            "config":{"budget":budget}, "approval":{"budget":budget},
        });
        let mut deployment: Configuration = serde_json::from_value(json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms", "models":{},
        }))
        .unwrap();
        fn normalize(raw: Value, deployment: &Configuration) -> Result<StartRequest, RunError> {
            normalize_start_request(raw, None, None, Some(deployment))
        }
        let mut unlimited = raw.clone();
        unlimited["config"] = json!({"budget":{"max_tokens":null}});
        unlimited["approval"] = json!({});
        let unlimited = normalize(unlimited, &deployment).unwrap();
        assert_eq!(unlimited.config.budget, Default::default());
        let request = normalize(raw.clone(), &deployment).unwrap();
        assert_eq!(request.config.backend, BackendSelection::Auto);
        assert_eq!(request.config.algorithm.namespace, "mcts");
        assert_eq!(
            request.config.algorithm.parameters["task"]["mode"],
            "sweverified"
        );
        assert_eq!(request.config.network_policy, NetworkPolicy::Offline);
        deployment.tasks.get_mut("swe_bench").unwrap().network = NetworkPolicy::AllowInternet;
        assert_eq!(
            normalize(raw.clone(), &deployment)
                .unwrap()
                .config
                .network_policy,
            NetworkPolicy::AllowInternet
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
        deployment.defaults =
            serde_json::from_value(json!({"budget":{"max_tokens":200,"max_time_ms":3000}}))
                .unwrap();
        let mut partial = raw.clone();
        partial["config"] = json!({"budget":{"max_tokens":0}});
        partial["approval"] = partial["config"].clone();
        let effective = normalize(partial, &deployment).unwrap().config.budget;
        assert_eq!(effective.max_tokens, Some(0));
        assert_eq!(effective.max_time_ms, Some(3000));
        let mut omitted = raw.clone();
        omitted["config"] = json!({});
        omitted["approval"] = json!({});
        assert_eq!(
            normalize(omitted, &deployment)
                .unwrap()
                .config
                .budget
                .max_tokens,
            Some(200)
        );
        let mut unknown = raw.clone();
        unknown["code_source"]["task"] = json!("unregistered");
        assert_eq!(
            normalize(unknown, &deployment).unwrap_err().code,
            RunErrorCode::InvalidRequest
        );
        let mut invalid = raw;
        invalid["approval"]["budget"]["max_tokens"] = json!(99);
        assert_eq!(
            normalize(invalid, &deployment).unwrap_err().code,
            RunErrorCode::BudgetApprovalMismatch
        );
    }
}
