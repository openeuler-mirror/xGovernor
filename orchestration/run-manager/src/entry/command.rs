//! Translate text commands to the existing run operations.
use super::{
    admitted_service, normalize_start_request, public_error, start, workspace, WorkspaceConsent,
};
use crate::{
    config::{Configuration, SolverAgentKind},
    service::Service,
    Result,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use orchestration_contract::run::*;
use orchestration_mcp::{validate_page_size, RunClient};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::path::Path;

pub enum CommandSource {
    Local,
    Server,
    Session,
}

pub struct Command {
    pub verb: String,
    snapshot: bool,
    text: String,
    options: Map<String, Value>,
    parameters: Map<String, Value>,
}

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    RunError::new(RunErrorCode::InvalidRequest, message).into()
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
        Self::parse_words(text.split_whitespace().collect(), force_start, Some(text))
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
        let verb = match words.first().copied() {
            Some("follow" | "status" | "result" | "cancel" | "list") if !force_start => {
                words.remove(0)
            }
            _ => "",
        };
        let mut allowed = match verb {
            "follow" => json!({"after_sequence":null}),
            "status" => json!({"after_sequence":0,"limit":100}),
            "list" => json!({"limit":100,"cursor":null,"source_session_id":null}),
            "cancel" => json!({"reason":"user requested cancellation"}),
            "result" => json!({}),
            _ => json!({"algorithm":null,"repo":null,"task":null,"ref":null,
                "confirm":null,"goal":null,"content":null,"preset":null}),
        };
        if force_start && original.is_none() {
            allowed["agent"] = Value::Null;
        }
        let (mut options, mut parameters, mut text) = (Map::new(), Map::new(), Vec::new());
        let mut words = words.into_iter();
        while let Some(word) = words.next() {
            if word == "--" {
                let mut tail: Vec<_> = words.collect();
                if original.is_some() && verb.is_empty() {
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
            let param = key == "param" && verb.is_empty();
            if original.is_some()
                && (word.contains('_')
                    || matches!(key.as_str(), "goal" | "content")
                    || (!param && allowed.get(&key).is_none()))
            {
                return Err(invalid(format!(
                    "unknown option {word}; use -- to separate the goal from options"
                )));
            }
            let value = inline_preset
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
                parameters.insert(
                    key.into(),
                    serde_json::from_str(value).unwrap_or_else(|_| json!(value)),
                );
                continue;
            }
            if allowed.get(&key).is_none() || options.contains_key(&key) {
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
        let allowed = allowed.as_object_mut().unwrap();
        let snapshot = verb == "status" && options.is_empty();
        allowed.append(&mut options);
        Ok(Self {
            verb: verb.into(),
            snapshot,
            text: goal_text(original, &text),
            options: std::mem::take(allowed),
            parameters,
        })
    }

    pub fn needs_run_id(&self) -> bool {
        matches!(
            self.verb.as_str(),
            "follow" | "status" | "result" | "cancel"
        ) && self.text.is_empty()
    }

    fn validate_query_limit(&self) -> Result<()> {
        let limit = self.options["limit"]
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or(0);
        Ok(validate_page_size(limit)?)
    }

    pub fn list_request(self) -> Result<ListRequest> {
        self.validate_query_limit()?;
        if !self.text.is_empty() {
            return Err(invalid("list does not take a run ID"));
        }
        Ok(serde_json::from_value(Value::Object(self.options))?)
    }

    pub async fn query(mut self, client: &impl RunClient, latest: Option<String>) -> Result<Value> {
        if matches!(self.verb.as_str(), "list" | "status") {
            self.validate_query_limit()?;
        }
        if self.verb != "list" {
            let run_id = if self.text.is_empty() {
                latest.ok_or_else(|| invalid("a run ID is required"))?
            } else {
                self.text
            };
            self.options.insert("run_id".into(), json!(run_id));
        } else if !self.text.is_empty() {
            return Err(invalid("list does not take a run ID"));
        }
        let args = Value::Object(self.options);
        macro_rules! query {
            ($operation:ident) => {
                client
                    .$operation(serde_json::from_value(args)?)
                    .await
                    .map(|result| json!(result))
            };
        }
        match self.verb.as_str() {
            "follow" => orchestration_mcp::follow::Follow::default()
                .read(
                    client,
                    args["run_id"].as_str().expect("resolved run ID"),
                    args["after_sequence"].as_u64(),
                )
                .await
                .map(|page| {
                    let mut result = json!(page);
                    result["run_id"] = args["run_id"].clone();
                    result["after_sequence"] = args["after_sequence"].clone();
                    result
                }),
            "status" if self.snapshot => {
                orchestration_mcp::follow::snapshot(client, serde_json::from_value(args)?).await
            }
            "status" => {
                orchestration_mcp::follow::status(client, serde_json::from_value(args)?).await
            }
            "list" => query!(list),
            "cancel" => query!(cancel),
            _ => query!(result_entry),
        }
        .map_err(|error| client_error(error).into())
    }

    pub fn request(
        self,
        config: &Configuration,
        source: CommandSource,
        hint: Option<&str>,
    ) -> Result<(StartRequest, Option<String>)> {
        let options = Value::Object(self.options);
        let repo = options["repo"].as_str();
        let task = options["task"].as_str();
        let reference = options["ref"].as_str();
        let code_source = match (source, repo, task, reference) {
            (CommandSource::Session, None, None, None) => {
                json!({"kind":"snapshot","state_id":"session_workspace"})
            }
            (CommandSource::Session, ..) => {
                return Err(invalid(
                    "use the bound session workspace without a separate source or upload approval",
                ))
            }
            (_, None, Some(task), Some(reference)) => {
                json!({"kind":"task","task":task,"reference":reference})
            }
            (CommandSource::Local, repo, None, None) => json!(CodeSource::LocalRepository {
                path: std::path::absolute(repo.unwrap_or("."))?
            }),
            (CommandSource::Server, Some(repo), None, None) if Path::new(repo).is_absolute() => {
                json!({"kind":"local_repository","path":repo})
            }
            (CommandSource::Server, _, None, None) => {
                return Err(invalid(
                    "specify a server code source with --repo ABSOLUTE_PATH",
                ))
            }
            _ => return Err(invalid("use --repo or --task NAME --ref REF")),
        };
        let algorithm = options["algorithm"].as_str();
        if matches!((hint, algorithm), (Some(a), Some(b)) if a != b) {
            return Err(invalid("--algorithm conflicts with algorithm"));
        }
        let mut parameters = self.parameters;
        if let Some(preset) = options["preset"].as_str() {
            if algorithm.or(hint).unwrap_or("mcts") != "mcts" {
                return Err(invalid("--preset applies only to MCTS"));
            }
            if parameters.insert("preset".into(), json!(preset)).is_some() {
                return Err(invalid("repeated algorithm parameter preset"));
            }
        }
        let wire = json!({"start_key":"command", "goal":options["goal"].as_str().unwrap_or(&self.text),
            "content":options["content"].as_str().unwrap_or(""), "code_source":code_source,
            "config":{}, "approval":{}});
        let request =
            normalize_start_request(wire, algorithm.or(hint), Some(parameters), Some(config))?;
        Ok((request, options["confirm"].as_str().map(str::to_owned)))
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

fn client_error(error: String) -> RunError {
    serde_json::from_str(&error).unwrap_or_else(|_| RunError::new(RunErrorCode::Internal, error))
}

fn digest(request: &StartRequest, manifest: &str) -> String {
    let mut value = json!([request, manifest]);
    value.sort_all_objects();
    format!("{:x}", Sha256::digest(value.to_string()))
}

pub struct Confirmation<'a> {
    pub token: Option<&'a str>,
    pub start_key: Option<&'a str>,
}

impl<'a> Confirmation<'a> {
    pub fn bind(self, request: &mut StartRequest) -> Result<Option<&'a str>> {
        self.bind_for(request, false)
    }

    pub(super) fn bind_for(
        self,
        request: &mut StartRequest,
        worktree: bool,
    ) -> Result<Option<&'a str>> {
        let Some(token) = self.token else {
            request.start_key = self
                .start_key
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            super::validate_start_request(request)?;
            return Ok(None);
        };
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
        if encoded.len() > 344 || (local && !worktree) == manifest.is_empty() {
            return Err(mismatch().into());
        }
        let key = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).map_err(|_| mismatch())?)
            .map_err(|_| mismatch())?;
        if key.trim().is_empty()
            || key.len() > 256
            || self.start_key.is_some_and(|expected| expected != key)
        {
            return Err(mismatch().into());
        }
        request.start_key = key;
        if digest_value != digest(request, manifest) {
            return Err(mismatch().into());
        }
        Ok((local && !worktree).then_some(manifest))
    }
}

pub fn confirmation(request: &StartRequest, workspace: Option<Value>) -> Value {
    let algorithm = &request.config.algorithm;
    let manifest = workspace
        .as_ref()
        .and_then(|value| value.pointer("/workspace_approval/manifest_ref"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let token = format!(
        "{}.{}.{}",
        URL_SAFE_NO_PAD.encode(&request.start_key),
        manifest,
        digest(request, manifest)
    );
    let mut receipt = json!({"status":"confirmation_required","goal":request.goal,
        "algorithm":algorithm.namespace,"parameters":algorithm.parameters,
        "start_key":request.start_key,"confirm_token":token});
    if let Some(workspace) = workspace {
        receipt["workspace"] = workspace;
    }
    receipt
}

pub async fn start_command(
    service: &Service,
    config: &Configuration,
    mut request: StartRequest,
    token: Option<&str>,
) -> Result<Value> {
    let worktree = super::select_local_worktree(service, config, &request);
    if let (true, Some(token)) = (worktree, token) {
        return start(service, config, request, WorkspaceConsent::Binding(token)).await;
    }
    let manifest = Confirmation {
        token,
        start_key: None,
    }
    .bind(&mut request)?;
    if matches!(&request.code_source, CodeSource::Task { task, .. } if task == "generic")
        && service.manager.local_entry
    {
        return Err(invalid(
            "start a generic task with --repo instead of --task generic",
        ));
    }
    if token.is_some() || worktree {
        let consent = manifest.map_or(WorkspaceConsent::Preview, WorkspaceConsent::Binding);
        return start(service, config, request, consent).await;
    }
    let preview = if let CodeSource::LocalRepository { path } = &request.code_source {
        let admitted = admitted_service(service, config, &request).await?;
        let backend = admitted.manager.workspace_backend(&request)?;
        match workspace::admit(config, &request, path, backend, WorkspaceConsent::Preview)? {
            workspace::Admission::Preview(preview) => Some(preview),
            workspace::Admission::Confirmed(_) => {
                unreachable!("command preview has no upload approval")
            }
        }
    } else {
        None
    };
    Ok(confirmation(&request, preview))
}

pub fn command_error(error: Box<dyn std::error::Error + Send + Sync>) -> RunError {
    client_error(public_error(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_preserves_the_goal_and_accepts_a_confirmation_after_the_separator() {
        let goal = r#"Don't change  "the API" or C:\api"#;
        let raw = Command::parse(&format!("{goal} --param branching=1"), false).unwrap();
        let cli = Command::words(
            vec![goal.into(), "--param".into(), "branching=1".into()],
            true,
        )
        .unwrap();
        assert_eq!(raw.text, goal);
        assert_eq!(raw.text, cli.text);

        let literal = format!("{goal} --x");
        let error = Command::parse(&literal, false).err().unwrap();
        assert_eq!(command_error(error).code, RunErrorCode::InvalidRequest);
        let parsed = Command::parse(&format!("-- {literal} --confirm proof"), false).unwrap();
        assert_eq!(parsed.text, literal);
        assert_eq!(parsed.options["confirm"], "proof");

        let cli = Command::words(
            vec![
                "--".into(),
                literal.clone(),
                "--confirm".into(),
                "proof".into(),
            ],
            true,
        )
        .unwrap();
        assert_eq!(cli.text, format!("{literal} --confirm proof"));
    }
}
