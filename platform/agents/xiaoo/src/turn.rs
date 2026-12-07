use crate::{
    operations::{CallbackError, Callbacks, TurnOperations},
    wire::{Wire, USAGE},
    *,
};
use platform_agent_support::trace::TurnTraceCapture;
use std::collections::HashMap;
use tokio::time::{sleep_until, timeout, timeout_at, Instant};
use tokio_util::sync::CancellationToken;

pub(crate) const CLEANUP_TIMEOUT: Duration = Duration::from_secs(25);

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    wire: &mut Wire,
    session: &str,
    request: &RuntimeTurnRequest,
    operations: Arc<TurnOperations>,
    cancel: CancellationToken,
    credentials: &Credentials,
    events: &mpsc::Sender<RuntimeEvent>,
    form: Form,
    tools: Option<BTreeSet<String>>,
    configured: Result<(), RuntimeError>,
    time_limit: Option<Duration>,
    trace: &mut TurnTraceCapture,
) -> (RuntimeEvent, bool) {
    let mut callbacks = Callbacks::new(operations.clone());
    let mut timed_out = false;
    let response = match configured {
        Ok(()) => {
            let prompt = drive(
                wire,
                session,
                request,
                &mut callbacks,
                operations.clone(),
                &cancel,
                credentials,
                events,
                &form,
                tools,
                trace,
            );
            tokio::pin!(prompt);
            tokio::select! {
                biased;
                response = &mut prompt => response,
                _ = cancel.cancelled() => finish_cancelled_prompt(prompt).await,
                _ = async {
                    match time_limit {
                        Some(limit) => tokio::time::sleep(limit).await,
                        None => std::future::pending().await,
                    }
                } => {
                    timed_out = true;
                    cancel.cancel();
                    finish_cancelled_prompt(prompt).await
                }
            }
        }
        Err(error) => Err(error),
    };
    form.clear();

    let broken = response.is_err();
    let cancellation_started = operations.stopping.load(Ordering::Acquire);
    let usage = Usage::from_response(response.as_ref().ok());
    if !usage.complete {
        publish(events, &cancel, RuntimeEvent::Extension {
            namespace: EXT_NAMESPACE.into(),
            payload: json!({"kind":"usage_observation","status":usage.status,"observed_usage":usage.observed()}),
        }).await;
    }
    if broken || cancel.is_cancelled() {
        if !matches!(
            timeout(CLEANUP_TIMEOUT, operations.cancel()).await,
            Ok(Ok(()))
        ) {
            return (failed("operation_result_unknown", usage), true);
        }
    }
    let callbacks = callbacks.settle(!broken).await;
    let backend = operations.backend.finish_turn(&request.turn_id).await;
    if callbacks.is_err() || operations.uncertain.load(Ordering::Acquire) {
        return (failed("operation_result_unknown", usage), true);
    }
    if backend.is_err() {
        let outcome = (!timed_out && !operations.terminal_interrupted.load(Ordering::Acquire))
            .then(|| response.as_ref().ok().and_then(prompt_outcome))
            .flatten();
        let mut event = failed("operation_result_unknown", usage);
        if let RuntimeEvent::Failed { error: failure, .. } = &mut event {
            failure.message = "ACP sandbox turn cleanup could not be confirmed".into();
            if let Some(outcome) = outcome {
                failure.details["observed_outcome"] = json!(outcome);
            }
        }
        return (event, outcome.is_none());
    }
    let Ok(response) = response else {
        let code = if cancellation_started {
            "operation_result_unknown"
        } else {
            "acp_connection_lost"
        };
        return (failed(code, usage), true);
    };
    if let Some(error) = response.get("error") {
        let code = match error["message"].as_str() {
            Some("operation_result_unknown") => "operation_result_unknown",
            Some("interaction_required") => "interaction_required",
            _ => "acp_prompt_failed",
        };
        return (failed(code, usage), code == "operation_result_unknown");
    }

    if timed_out {
        return (failed("deadline_exceeded", usage), false);
    }
    if operations.terminal_interrupted.load(Ordering::Acquire) {
        return (failed("terminal_interrupted", usage), false);
    }
    let Some(outcome) = prompt_outcome(&response) else {
        if response["result"]["stopReason"] == "refusal" {
            return (failed("model_refusal", usage), false);
        }
        return (failed("unexpected_acp_stop_reason", usage), true);
    };
    if !usage.complete {
        let code = if outcome == RuntimeTurnOutcome::Cancelled {
            "cancelled"
        } else {
            "provider_usage_incomplete"
        };
        return (failed(code, usage), false);
    }
    (
        RuntimeEvent::Completed {
            outcome,
            usage: usage.counts(),
            trace: None,
        },
        false,
    )
}

async fn finish_cancelled_prompt(
    prompt: impl std::future::Future<Output = Result<Value, RuntimeError>>,
) -> Result<Value, RuntimeError> {
    timeout(CLEANUP_TIMEOUT, prompt)
        .await
        .map_err(|_| unavailable("ACP cancellation timed out"))?
}

fn prompt_outcome(response: &Value) -> Option<RuntimeTurnOutcome> {
    Some(match response["result"]["stopReason"].as_str()? {
        "end_turn" => RuntimeTurnOutcome::Complete,
        "max_turn_requests" => RuntimeTurnOutcome::MaxTurns,
        "max_tokens" => RuntimeTurnOutcome::ModelOutputLimit,
        "cancelled" => RuntimeTurnOutcome::Cancelled,
        _ => return None,
    })
}

#[allow(clippy::too_many_arguments)]
async fn drive(
    wire: &mut Wire,
    session: &str,
    request: &RuntimeTurnRequest,
    callbacks: &mut Callbacks,
    operations: Arc<TurnOperations>,
    cancel: &CancellationToken,
    credentials: &Credentials,
    events: &mpsc::Sender<RuntimeEvent>,
    form: &Form,
    allowed_tools: Option<BTreeSet<String>>,
    trace: &mut TurnTraceCapture,
) -> Result<Value, RuntimeError> {
    let mut prompt = json!({
        "sessionId": session, "prompt": [{"type":"text","text":request.text}],
    });
    if let Some(allowed) = allowed_tools {
        prompt["_meta"][PROFILE]["allowedTools"] = json!(allowed);
    }
    let id = wire.request("session/prompt", prompt).await?;
    let mut text = TextStreams::default();
    let mut tools = HashMap::new();
    let mut cancel_deadline = None;
    let mut form_sequence = 0;
    let mut pending_form = None;
    loop {
        tokio::select! {
            biased;
            _ = async { sleep_until(cancel_deadline.expect("cancellation started")).await },
                if cancel_deadline.is_some() => return Err(unavailable("ACP cancellation timed out")),
            _ = cancel.cancelled(), if cancel_deadline.is_none() => {
                form.clear();
                pending_form = None;
                operations.stopping.store(true, Ordering::Release);
                operations.backend.block_turn(&request.turn_id)
                    .map_err(|_| unavailable("could not block branch operations"))?;
                let deadline = Instant::now() + CLEANUP_TIMEOUT;
                cancel_deadline = Some(deadline);
                timeout_at(deadline, wire.notify("session/cancel", json!({"sessionId": session})))
                    .await.map_err(|_| unavailable("ACP cancellation write timed out"))??;
                timeout_at(deadline, operations.cancel())
                    .await.map_err(|_| unavailable("branch operation cancellation timed out"))?
                    .map_err(|_| unavailable("could not cancel branch operations"))?;
            }
            reply = callbacks.replies.join_next(), if !callbacks.replies.is_empty() => {
                let (id, reply) = reply.expect("nonempty callback queue")
                    .map_err(|_| unavailable("ACP callback failed"))?;
                respond(wire, id, reply, credentials).await?;
            }
            answer = async {
                let (_, receiver): &mut (Value, tokio::sync::oneshot::Receiver<Value>) =
                    pending_form.as_mut().expect("pending form");
                receiver.await
            }, if pending_form.is_some() => {
                let (id, _) = pending_form.take().expect("pending form");
                if let Ok(reply) = answer {
                    respond(wire, id, Ok(reply), credentials).await?;
                }
            }
            incoming = wire.read() => {
                let incoming = incoming?;
                let Some(method) = incoming["method"].as_str() else {
                    if incoming["id"] != id
                        || incoming.get("result").is_some() == incoming.get("error").is_some()
                    {
                        return Err(unavailable("unexpected ACP prompt response"));
                    }
                    // A completed turn must include all preceding callback responses.
                    if !callbacks.replies.is_empty() {
                        return Err(unavailable("ACP prompt completed with pending callbacks"));
                    }
                    for event in text.finish(request, credentials, trace) {
                        publish(events, cancel, event).await;
                    }
                    return Ok(incoming);
                };
                let params = &incoming["params"];
                if method == "$/cancel_request" && incoming.get("id").is_none() {
                    if pending_form.as_ref().is_some_and(|(id, _)| params["requestId"] == *id) {
                        form.clear();
                        pending_form = None;
                    }
                    continue;
                }
                if params["sessionId"] != session {
                    return Err(unavailable("ACP message belongs to another session"));
                }
                if method == "session/update" && incoming.get("id").is_none() {
                    let value = &params["update"];
                    let event = match value["sessionUpdate"].as_str() {
                        Some(kind @ ("agent_message_chunk" | "agent_thought_chunk")) => {
                            let delta = value["content"]["text"].as_str()
                                .ok_or_else(|| unavailable("invalid ACP text update"))?;
                            let thought = kind == "agent_thought_chunk";
                            text.push(request, thought, delta, credentials, trace)
                        }
                        _ => {
                            if model::protected(value, credentials) {
                                return Err(unavailable("ACP update contains a model credential"));
                            }
                            let event = update(value, &mut tools)?;
                            if let Some(RuntimeEvent::ToolActivity { activity_id, phase, name, status, .. }) = &event {
                                let args = value.get("rawInput").filter(|input| !input.is_null()).map(Value::to_string);
                                match phase {
                                    RuntimeToolActivityPhase::Begin => trace.start_tool(activity_id, Some(name), args),
                                    RuntimeToolActivityPhase::End => {
                                        let output = value.get("rawOutput").or_else(|| value.get("content"))
                                            .filter(|output| !output.is_null()).map(Value::to_string);
                                        trace.finish_tool(activity_id, Some(name), Some(*status), args, output);
                                    }
                                }
                            }
                            event
                        }
                    };
                    if let Some(event) = event {
                        publish(events, cancel, event).await;
                    }
                    continue;
                }
                let callback_id = incoming.get("id")
                    .filter(|id| id.is_string() || id.is_i64() || id.is_u64())
                    .cloned().ok_or_else(|| unavailable("ACP callback omitted its ID"))?;
                if model::protected(params, credentials) {
                    respond(wire, callback_id, Err(CallbackError::Denied), credentials).await?;
                } else if method == "elicitation/create" {
                    form_sequence += 1;
                    if cancel_deadline.is_none() && pending_form.is_none() {
                        if let Some((event, receiver)) = form.issue(form_sequence, request, params) {
                            pending_form = Some((callback_id, receiver));
                            publish(events, cancel, event).await;
                            continue;
                        }
                    }
                    respond(wire, callback_id, Ok(json!({"action":"decline"})), credentials).await?;
                } else if let Some(reply) = callbacks.dispatch(callback_id.clone(), method, params.clone()).await {
                    respond(wire, callback_id, reply, credentials).await?;
                }
            }
        }
    }
}

async fn respond(
    wire: &mut Wire,
    id: Value,
    reply: Result<Value, CallbackError>,
    credentials: &Credentials,
) -> Result<(), RuntimeError> {
    let response = match reply {
        Ok(result) if !model::protected(&result, credentials) => {
            json!({"result":result,"id":id,"jsonrpc":"2.0"})
        }
        Ok(_) => {
            json!({"error":CallbackError::Denied.response(credentials),"id":id,"jsonrpc":"2.0"})
        }
        Err(error) => json!({"error":error.response(credentials),"id":id,"jsonrpc":"2.0"}),
    };
    wire.write(&response).await
}

async fn publish(
    events: &mpsc::Sender<RuntimeEvent>,
    cancel: &CancellationToken,
    event: RuntimeEvent,
) {
    tokio::select! {
        _ = cancel.cancelled() => {},
        _ = events.send(event) => {},
    }
}

#[derive(Default)]
struct TextStreams {
    answer: String,
    thought: String,
    sequence: u64,
}

impl TextStreams {
    fn push(
        &mut self,
        request: &RuntimeTurnRequest,
        thought: bool,
        delta: &str,
        credentials: &Credentials,
        trace: &mut TurnTraceCapture,
    ) -> Option<RuntimeEvent> {
        let pending = if thought {
            &mut self.thought
        } else {
            &mut self.answer
        };
        pending.push_str(delta);
        let delta = redact_pending(pending, credentials, false);
        trace.text(text_step(thought), &delta);
        text_event(request, thought, delta, &mut self.sequence)
    }

    fn finish(
        &mut self,
        request: &RuntimeTurnRequest,
        credentials: &Credentials,
        trace: &mut TurnTraceCapture,
    ) -> impl Iterator<Item = RuntimeEvent> {
        [(true, &mut self.thought), (false, &mut self.answer)]
            .into_iter()
            .filter_map(|(thought, pending)| {
                let delta = redact_pending(pending, credentials, true);
                trace.text(text_step(thought), &delta);
                text_event(request, thought, delta, &mut self.sequence)
            })
            .collect::<Vec<_>>()
            .into_iter()
    }
}

fn text_step(thought: bool) -> RuntimeStepKind {
    if thought {
        RuntimeStepKind::Thought
    } else {
        RuntimeStepKind::Reply
    }
}

fn redact_pending(pending: &mut String, credentials: &Credentials, flush: bool) -> String {
    let mut output = String::new();
    let mut consumed = 0;
    while consumed < pending.len() {
        let rest = &pending[consumed..];
        if !flush
            && credentials
                .values()
                .any(|key| key.len() > rest.len() && key.starts_with(rest))
        {
            break;
        }
        if let Some(key) = credentials
            .values()
            .filter(|key| rest.starts_with(key.as_str()))
            .max_by_key(|key| key.len())
        {
            output.push_str("[redacted]");
            consumed += key.len();
        } else {
            let next = rest.chars().next().expect("nonempty stream remainder");
            output.push(next);
            consumed += next.len_utf8();
        }
    }
    pending.drain(..consumed);
    output
}

fn text_event(
    request: &RuntimeTurnRequest,
    thought: bool,
    delta: String,
    sequence: &mut u64,
) -> Option<RuntimeEvent> {
    if delta.is_empty() {
        return None;
    }
    Some(if thought {
        RuntimeEvent::Extension {
            namespace: EXT_NAMESPACE.into(),
            payload: json!({"kind":"reasoning_delta","delta":delta}),
        }
    } else {
        *sequence += 1;
        RuntimeEvent::OutputDelta {
            stream_id: format!("assistant:{}", request.turn_id),
            sequence: *sequence,
            delta,
        }
    })
}

fn update(
    value: &Value,
    tools: &mut HashMap<String, String>,
) -> Result<Option<RuntimeEvent>, RuntimeError> {
    if value["sessionUpdate"] == "plan" {
        return Ok(Some(RuntimeEvent::Extension {
            namespace: EXT_NAMESPACE.into(),
            payload: value.clone(),
        }));
    }
    if !matches!(
        value["sessionUpdate"].as_str(),
        Some("tool_call" | "tool_call_update")
    ) {
        return Ok(None);
    }
    let id = value["toolCallId"]
        .as_str()
        .ok_or_else(|| unavailable("invalid ACP tool activity"))?;
    let (name, phase, status) = if value["sessionUpdate"] == "tool_call" {
        let name = value["title"]
            .as_str()
            .ok_or_else(|| unavailable("ACP tool title is missing"))?
            .to_owned();
        if tools.insert(id.into(), name.clone()).is_some() {
            return Err(unavailable("duplicate ACP tool activity"));
        }
        (
            name,
            RuntimeToolActivityPhase::Begin,
            RuntimeToolActivityStatus::Running,
        )
    } else {
        let status = match value["status"].as_str() {
            Some("completed") => RuntimeToolActivityStatus::Succeeded,
            Some("failed") => RuntimeToolActivityStatus::Failed,
            _ => return Ok(None),
        };
        let name = tools
            .remove(id)
            .ok_or_else(|| unavailable("unknown ACP tool activity"))?;
        (name, RuntimeToolActivityPhase::End, status)
    };
    Ok(Some(RuntimeEvent::ToolActivity {
        activity_id: id.into(),
        phase,
        name,
        status,
        summary: None,
        ext: Default::default(),
    }))
}

#[derive(Clone, Copy)]
struct Usage {
    input: Option<u64>,
    output: Option<u64>,
    status: &'static str,
    complete: bool,
}

impl Usage {
    fn from_response(value: Option<&Value>) -> Self {
        let report = value
            .map(|value| {
                value
                    .get("result")
                    .map(|result| &result["_meta"][USAGE])
                    .unwrap_or(&value["error"]["data"]["usage"])
            })
            .filter(|report| report["version"] == 1);
        let input = report.and_then(|report| report["inputTokens"].as_u64());
        let output = report.and_then(|report| report["outputTokens"].as_u64());
        let complete = report.is_some_and(|report| report["status"] == "complete")
            && input.is_some()
            && output.is_some();
        let status = if complete {
            "complete"
        } else if input.is_some() || output.is_some() {
            "partial"
        } else {
            "unavailable"
        };
        Self {
            input,
            output,
            status,
            complete,
        }
    }

    fn counts(self) -> RuntimeUsage {
        RuntimeUsage {
            input_tokens: self.input.unwrap_or_default(),
            output_tokens: self.output.unwrap_or_default(),
            total_tokens: self
                .input
                .unwrap_or_default()
                .saturating_add(self.output.unwrap_or_default()),
        }
    }

    fn observed(self) -> Value {
        json!({"input_tokens":self.input,"output_tokens":self.output})
    }
}

fn failed(code: &str, usage: Usage) -> RuntimeEvent {
    RuntimeEvent::Failed {
        error: RuntimeFailure {
            code: code.into(),
            message: match code {
                "operation_result_unknown" => "Cannot confirm branch operation cleanup",
                "interaction_required" => "The model requested an unsupported interaction",
                "cancelled" => "Agent turn cancelled",
                "deadline_exceeded" => "Agent turn timed out",
                "terminal_interrupted" => "A branch terminal was interrupted",
                "provider_usage_incomplete" => "xiaoO could not report complete provider usage",
                _ => "xiaoo acp could not complete the prompt",
            }
            .into(),
            retryable: false,
            details: json!({"usage_complete":usage.complete,"usage_status":usage.status,"observed_usage":usage.observed()}),
        },
        usage: usage.counts(),
        trace: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const INIT_AGENT: &str = r#"#!/usr/bin/python3
import json, os, sys

def read():
    return json.loads(sys.stdin.readline())

def send(**values):
    print(json.dumps(dict(jsonrpc="2.0", **values)), flush=True)

def callback(id, method, **params):
    send(id=id, method=method, params=dict(sessionId="session", **params))

init = read()
send(id=init["id"], result={
    "protocolVersion":1, "agentInfo":{"name":"xiaoo","version":"@VERSION@"},
    "_meta":{"org.openeuler.xiaoo/build":{"commit":"@COMMIT@"}},
    "agentCapabilities":{"loadSession":True, "_meta":{"org.openeuler.xiaoo/acp":{
        "mode":"controlled-coding","version":1,"turnToolPolicy":True,
        "state":{"format":"xiaoo-acp-conversation","version":1,"readVersions":[1]}
    }}}
})
"#;
    const TERMINAL_AGENT: &str = r#"prompt = read()
callback(100, "terminal/create", cwd=os.getcwd(), command="sleep", args=["1"])
terminal = read()["result"]["terminalId"]
callback(101, "terminal/kill", terminalId=terminal)
cancelled = False
while True:
    message = read()
    if message.get("method") == "session/cancel":
        assert message["params"]["sessionId"] == "session"
        cancelled = True
    elif message.get("id") == 101:
        assert "result" in message
        break
callback(102, "terminal/release", terminalId=terminal)
assert read()["id"] == 102
if cancelled:
    send(id=prompt["id"], result={"stopReason":"cancelled","_meta":{"org.openeuler.xiaoo/usage":{
        "version":1,"status":"complete","inputTokens":1,"outputTokens":1
    }}})
else:
    send(id=prompt["id"], error={"code":-32000,"message":"cancel notification missing"})
"#;

    async fn run_fixture(script: &str, time_limit: Option<Duration>) -> RuntimeEvent {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("agent");
        std::fs::write(
            &binary,
            INIT_AGENT
                .replace("@VERSION@", SUPPORTED_VERSION)
                .replace("@COMMIT@", SUPPORTED_BUILD_COMMIT)
                + script,
        )
        .unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        let runtime = XiaooRuntime::with_executable(binary);
        let mut wire = Wire::launch(
            &runtime,
            dir.path(),
            &[(model::MODEL_KEY.into(), "fixture-model-key".into())].into(),
            true,
            false,
        )
        .await
        .unwrap();
        let backend =
            platform_sandbox::local::local_backend(dir.path().into(), None, None, None).unwrap();
        platform_execution::OperationExecutionExt::begin_turn(backend.as_ref(), "turn")
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let operations = Arc::new(TurnOperations::new(
            backend,
            "turn".into(),
            true,
            Default::default(),
            cancel.clone(),
        ));
        let request = serde_json::from_value(json!({
            "runtime_id":"runtime","turn_id":"turn","text":"start terminal"
        }))
        .unwrap();
        let (events, _receiver) = mpsc::channel(16);
        let (terminal, poisoned) = timeout(
            Duration::from_secs(5),
            run(
                &mut wire,
                "session",
                &request,
                operations,
                cancel,
                &[(model::MODEL_KEY.into(), "fixture-model-key".into())].into(),
                &events,
                Form::new(false),
                None,
                Ok(()),
                time_limit,
                &mut TurnTraceCapture::default(),
            ),
        )
        .await
        .unwrap();
        assert!(!poisoned);
        terminal
    }

    #[tokio::test]
    async fn active_terminal_kill_notifies_the_acp_prompt() {
        let terminal = run_fixture(TERMINAL_AGENT, None).await;
        assert!(matches!(terminal, RuntimeEvent::Failed { error, .. }
            if error.code == "terminal_interrupted"));
    }

    #[tokio::test]
    async fn agent_turn_deadline_cancels_acp_and_reports_observed_usage() {
        let terminal = run_fixture(
            r#"prompt = read()
cancel = read()
assert cancel["method"] == "session/cancel"
send(id=prompt["id"], result={"stopReason":"cancelled","_meta":{"org.openeuler.xiaoo/usage":{
    "version":1,"status":"complete","inputTokens":1,"outputTokens":1
}}})
"#,
            Some(Duration::from_millis(30)),
        )
        .await;
        assert!(matches!(terminal, RuntimeEvent::Failed { error, usage, .. }
            if error.code == "deadline_exceeded" && usage.total_tokens == 2));
    }
}
