//! Translate text commands to the existing run operations.
use super::normalize_start_request;
use crate::{
    config::{Configuration, SolverAgentKind},
    Result,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use orchestration_contract::run::*;
use orchestration_query::{self as query, Query, RunAction, RunClient};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

pub struct Command {
    pub action: Option<RunAction>,
    text: String,
    options: Map<String, Value>,
    parameters: Map<String, Value>,
    fields: Map<String, Value>,
}

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    query::invalid(message).into()
}

impl Command {
    pub fn solver_override(
        &self,
        explicit: Option<SolverAgentKind>,
    ) -> Result<Option<SolverAgentKind>> {
        match (explicit, self.options.get("agent").and_then(Value::as_str)) {
            (Some(_), Some(_)) => Err(invalid("repeated option --agent")),
            (None, Some(value)) => value.parse().map(Some).map_err(invalid),
            (kind, None) => Ok(kind),
        }
    }

    pub fn parse(text: &str, force_start: bool) -> Result<Self> {
        let cmd = Self::parse_words(text.split_whitespace().collect(), force_start, Some(text))?;
        if cmd.action == Some(RunAction::Follow) {
            return Err(invalid("Use run_follow with the run ID to follow a run."));
        }
        Ok(cmd)
    }

    pub fn words(words: Vec<String>, force_start: bool) -> Result<Self> {
        Self::parse_words(
            words.iter().map(String::as_str).collect(),
            force_start,
            None,
        )
    }

    fn parse_words(
        mut words: Vec<&str>,
        force_start: bool,
        original: Option<&str>,
    ) -> Result<Self> {
        let action = words
            .first()
            .filter(|_| !force_start)
            .and_then(|word| query::action(word));
        let mut allowed = if let Some(action) = action {
            words.remove(0);
            query::schema(action)["properties"].take()
        } else {
            json!({"algorithm":null,"repo":null,"task":null,"ref":null,
                "confirm":null,"goal":null,"content":null,"preset":null,"prompt_profile":null})
        };
        if force_start && original.is_none() {
            allowed["agent"] = Value::Null;
        }
        let (mut options, mut parameters, mut text) = (Map::new(), Map::new(), Vec::new());
        let mut words = words.into_iter();
        while let Some(word) = words.next() {
            if word == "--" {
                let mut tail: Vec<_> = words.collect();
                if original.is_some() && action.is_none() {
                    if let [.., "--confirm", token] = tail.as_slice() {
                        if options.insert("confirm".into(), json!(token)).is_some() {
                            return Err(invalid("repeated option --confirm"));
                        }
                        tail.truncate(tail.len() - 2);
                    }
                }
                text.extend(tail);
                break;
            }
            let (word, inline) = match word.split_once('=') {
                Some((name, value))
                    if (action.is_some() && name.starts_with("--"))
                        || name == "--prompt-profile" =>
                {
                    (name, Some(value))
                }
                _ => (word, None),
            };
            let inline_preset = word.strip_prefix("--preset=");
            let key = match word {
                _ if inline_preset.is_some() => "preset".into(),
                "-a" => "algorithm".into(),
                "--after" => "after_sequence".into(),
                _ if word.starts_with("--") => word[2..].replace('-', "_"),
                _ => {
                    text.push(word);
                    continue;
                }
            };
            let param = key == "param" && action.is_none();
            if (action.is_some() || original.is_some())
                && (word.contains('_')
                    || matches!(key.as_str(), "goal" | "content")
                    || (!param && allowed.get(&key).is_none()))
            {
                return Err(invalid(format!(
                    "unknown option {word}; use -- to separate the goal from options"
                )));
            }
            let value = inline
                .or(inline_preset)
                .or_else(|| words.next())
                .ok_or_else(|| invalid(format!("{word} requires a value")))?;
            if param {
                let (key, value) = value
                    .split_once('=')
                    .filter(|(key, _)| !key.is_empty())
                    .ok_or_else(|| invalid("--param expects KEY=VALUE"))?;
                if parameters.contains_key(key) {
                    return Err(invalid(format!("repeated algorithm parameter {key}")));
                }
                let value = match serde_json::from_str(value) {
                    Ok(query::UniqueJson(value)) => value,
                    Err(error) if error.is_data() => {
                        return Err(invalid(format!("invalid --param {key}: {error}")));
                    }
                    Err(_) => Value::String(value.into()),
                };
                parameters.insert(key.into(), value);
                continue;
            }
            if key == "run_id" || allowed.get(&key).is_none() || options.contains_key(&key) {
                return Err(invalid(format!("unknown or repeated option {word}")));
            }
            let value = match key.as_str() {
                "after_sequence" | "limit" => {
                    json!(value
                        .parse::<u64>()
                        .map_err(|_| invalid(format!("invalid {word}")))?)
                }
                _ => json!(value),
            };
            options.insert(key, value);
        }
        Ok(Self {
            action,
            text: goal_text(original, &text),
            options,
            parameters,
            fields: Map::new(),
        })
    }

    pub fn with_fields(mut self, fields: Map<String, Value>) -> Result<Self> {
        if self.action.is_some() && !fields.is_empty() {
            return Err(invalid("queries accept only command text"));
        }
        self.fields = fields;
        Ok(self)
    }

    pub fn file(value: Value) -> Result<Self> {
        let Value::Object(mut fields) = value else {
            return Err(invalid("expected a request object"));
        };
        let Some(Value::String(goal)) = fields.remove("goal") else {
            return Err(invalid("expected a goal"));
        };
        for name in ["start_key", "content", "code_source", "config"] {
            if !fields.contains_key(name) {
                return Err(invalid(format!("missing {name}")));
            }
        }
        let mut command = Self::words(vec![], true)?;
        command.text = goal;
        command.with_fields(fields)
    }

    pub fn has_confirmation(&self) -> bool {
        self.options.get("confirm").is_some_and(Value::is_string)
    }

    pub fn set_confirmation(&mut self, token: String) -> Result<()> {
        if self.has_confirmation() {
            return Err(invalid("repeated option --confirm"));
        }
        self.options.insert("confirm".into(), Value::String(token));
        Ok(())
    }

    pub fn into_query(mut self) -> Result<Query> {
        if !self.text.is_empty() {
            self.options.insert("run_id".into(), self.text.into());
        }
        Ok(Query::parse(
            self.action.ok_or_else(|| invalid("expected query"))?,
            Value::Object(self.options),
        )?)
    }

    pub async fn query(self, client: &impl RunClient) -> Result<Value> {
        Ok(self.into_query()?.execute(client, false).await?)
    }

    pub fn request(
        self,
        config: &Configuration,
        hint: Option<&str>,
    ) -> Result<(StartRequest, Option<String>)> {
        let options = Value::Object(self.options);
        let mut fields = self.fields;
        if fields.contains_key("approval") {
            return Err(invalid("use --confirm with the preview token"));
        }
        let repo = options["repo"].as_str();
        let task = options["task"].as_str();
        let reference = options["ref"].as_str();
        let code_source = match (repo, task, reference) {
            _ if fields.contains_key("code_source") => {
                let code = fields.remove("code_source").unwrap();
                if repo.or(task).or(reference).is_some()
                    || !matches!(code["kind"].as_str(), Some("local_repository" | "task"))
                {
                    return Err(invalid("invalid or conflicting code source"));
                }
                code
            }
            (None, Some(task), Some(reference)) => {
                json!({"kind":"task","task":task,"reference":reference})
            }
            (repo, None, None) => json!(CodeSource::LocalRepository {
                path: std::path::absolute(repo.unwrap_or("."))?
            }),
            _ => return Err(invalid("use --repo or --task NAME --ref REF")),
        };
        let algorithm = options["algorithm"].as_str();
        if matches!((hint, algorithm), (Some(a), Some(b)) if a != b) {
            return Err(invalid("--algorithm conflicts with algorithm"));
        }
        let mut parameters = self.parameters;
        if let Some(profile) = options.get("prompt_profile") {
            if fields
                .insert("prompt_profile".into(), profile.clone())
                .is_some()
            {
                return Err(invalid("repeated prompt_profile"));
            }
        }
        if let Some(preset) = options["preset"].as_str() {
            if parameters.insert("preset".into(), json!(preset)).is_some() {
                return Err(invalid("repeated algorithm parameter preset"));
            }
        }
        let token = options["confirm"].as_str();
        if !fields.contains_key("start_key") {
            let key = match token {
                None => uuid::Uuid::new_v4().to_string(),
                Some(token) => token
                    .split_once('.')
                    .filter(|(encoded, _)| encoded.len() <= 344)
                    .and_then(|(encoded, _)| URL_SAFE_NO_PAD.decode(encoded).ok())
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .ok_or_else(|| invalid("invalid confirmation token"))?,
            };
            fields.insert("start_key".into(), json!(key));
        }
        fields.insert(
            "goal".into(),
            json!(options["goal"].as_str().unwrap_or(&self.text)),
        );
        fields
            .entry("content")
            .or_insert_with(|| json!(options["content"].as_str().unwrap_or("")));
        fields.insert("code_source".into(), code_source);
        fields.entry("config").or_insert_with(|| json!({}));
        fields.insert("approval".into(), json!({}));
        let request = normalize_start_request(
            Value::Object(fields),
            algorithm.or(hint),
            (!parameters.is_empty()).then_some(parameters),
            Some(config),
        )?;
        Ok((request, token.map(str::to_owned)))
    }
}

fn goal_text(original: Option<&str>, words: &[&str]) -> String {
    let Some(original) = original else {
        return words.join(" ");
    };
    let mut goal = String::new();
    let mut previous_end = None;
    for word in words {
        let start = word.as_ptr() as usize - original.as_ptr() as usize;
        if let Some(end) = previous_end {
            // Preserve the whitespace before this word, even across a removed option.
            let gap = &original[end..start];
            goal.push_str(&gap[gap.trim_end_matches(char::is_whitespace).len()..]);
        }
        goal.push_str(word);
        previous_end = Some(start + word.len());
    }
    goal
}

fn digest(request: &StartRequest, manifest: &str, archive: Option<u64>) -> String {
    let mut value = json!([request, manifest, archive]);
    value.sort_all_objects();
    format!("{:x}", Sha256::digest(value.to_string()))
}

pub(super) fn verify<'a>(
    request: &StartRequest,
    token: &'a str,
    worktree: bool,
    archive: Option<u64>,
) -> Result<Option<&'a str>> {
    let local = matches!(request.code_source, CodeSource::LocalRepository { .. });
    let mismatch = || {
        RunError::new(
            if local {
                RunErrorCode::WorkspaceApprovalMismatch
            } else {
                RunErrorCode::InvalidRequest
            },
            "confirmation does not match the run request",
        )
    };
    let (identity, digest_value) = token.rsplit_once('.').ok_or_else(mismatch)?;
    let (encoded, manifest) = identity.split_once('.').ok_or_else(mismatch)?;
    let upload = local && !worktree;
    if encoded != URL_SAFE_NO_PAD.encode(&request.start_key)
        || upload == manifest.is_empty()
        || digest_value != digest(request, manifest, archive)
    {
        return Err(mismatch().into());
    }
    Ok(upload.then_some(manifest))
}

pub fn confirmation(
    request: &StartRequest,
    workspace: Option<(Value, &str)>,
    archive: Option<u64>,
) -> Value {
    let algorithm = &request.config.algorithm;
    let manifest = workspace.as_ref().map_or("", |(_, reference)| *reference);
    let token = format!(
        "{}.{}.{}",
        URL_SAFE_NO_PAD.encode(&request.start_key),
        manifest,
        digest(request, manifest, archive)
    );
    let mut receipt = json!({"status":"confirmation_required","goal":request.goal,
        "algorithm":algorithm.namespace,"parameters":algorithm.parameters,
        "candidate_archive_max_bytes":archive,"start_key":request.start_key,"confirm_token":token});
    if let Some((workspace, _)) = workspace {
        receipt["workspace"] = workspace;
    }
    receipt
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_duplicate_keys_in_configuration_and_parameters() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("config.json");
        std::fs::write(
            &path,
            r#"{"runs_dir":"r","algorithms_dir":"a","algorithm_parameters":{
                "example":{"items":[{"n":1,"n":2}]}}}"#,
        )?;
        for load in [Configuration::load, Configuration::load_for_recovery] {
            assert!(load(&path).unwrap_err().to_string().contains("duplicate"));
        }
        std::fs::write(
            &path,
            r#"{"runs_dir":"r","algorithms_dir":"a","candidate_archive_max_bytes":0}"#,
        )?;
        assert!(Configuration::load(&path)
            .unwrap_err()
            .to_string()
            .contains("candidate_archive_max_bytes"));
        let param = r#"items=[{"n":1,"n":2}]"#;
        assert!(Command::words(vec!["--param".into(), param.into()], true).is_err());
        assert!(Command::parse(&format!("--param {param}"), true).is_err());
        let command = Command::parse(r#"--param name=plain --param items=[{"n":1}]"#, true)?;
        assert_eq!(command.parameters["name"], "plain");
        assert_eq!(command.parameters["items"], json!([{"n":1}]));
        Ok(())
    }
}
