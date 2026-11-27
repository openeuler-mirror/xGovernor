use crate::{
    operations::{CallbackError, Callbacks, TurnOperations},
    wire::{Wire, USAGE},
    *,
};
use std::collections::HashMap;
use tokio::time::{sleep, sleep_until, timeout, timeout_at, Instant};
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
    turn_timeout: Option<Duration>,
) -> (RuntimeEvent, bool) {
    let mut callbacks = Callbacks::new(operations.clone());
    let response = match configured {
        Ok(()) => {
            drive(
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
                turn_timeout,
            )
            .await
        }
        Err(error) => Err(error),
    };
    form.clear();

    let broken = response.is_err();
    let cancellation_started = operations.stopping.load(Ordering::Acquire);
    let usage = Usage::from_response(response.as_ref().ok().map(|(response, _)| response));
    if !usage.complete {
        let _ = publish(events, &cancel, RuntimeEvent::Extension {
            namespace: EXT_NAMESPACE.into(),
            payload: json!({"kind":"usage_observation","status":usage.status,"observed_usage":usage.observed()}),
        }).await;
    }
    let cleanup = timeout(CLEANUP_TIMEOUT, async {
        let cancelled = if broken || cancel.is_cancelled() {
            operations.cancel().await
        } else {
            Ok(())
        };
        let callbacks = callbacks.settle(!broken).await;
        let backend = operations
            .backend
            .finish_turn(&request.turn_id)
            .await
            .map_err(|_| CallbackError::Unknown);
        cancelled.and(callbacks).and(backend)
    })
    .await;
    if !matches!(cleanup, Ok(Ok(()))) || operations.uncertain.load(Ordering::Acquire) {
        return (failed("operation_result_unknown", usage), true);
    }
    let Ok((response, deadline_exceeded)) = response else {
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
            _ if deadline_exceeded => "deadline_exceeded",
            Some("interaction_required") => "interaction_required",
            _ => "acp_prompt_failed",
        };
        return (failed(code, usage), code == "operation_result_unknown");
    }

    if !deadline_exceeded && operations.terminal_interrupted.load(Ordering::Acquire) {
        return (failed("terminal_interrupted", usage), false);
    }
    let outcome = match response["result"]["stopReason"].as_str() {
        Some("end_turn") => RuntimeTurnOutcome::Complete,
        Some("max_turn_requests") => RuntimeTurnOutcome::MaxTurns,
        Some("max_tokens") => RuntimeTurnOutcome::BudgetExhausted,
        Some("cancelled") => RuntimeTurnOutcome::Cancelled,
        Some("refusal") if !deadline_exceeded => return (failed("model_refusal", usage), false),
        Some("refusal") => return (failed("deadline_exceeded", usage), false),
        _ => return (failed("unexpected_acp_stop_reason", usage), true),
    };
    if deadline_exceeded {
        return (failed("deadline_exceeded", usage), false);
    }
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
        },
        false,
    )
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
    turn_timeout: Option<Duration>,
) -> Result<(Value, bool), RuntimeError> {
    let mut prompt = json!({
        "sessionId": session, "prompt": [{"type":"text","text":request.text}],
    });
    if let Some(allowed) = allowed_tools {
        prompt["_meta"][PROFILE]["allowedTools"] = json!(allowed);
    }
    let id = timeout(
        Duration::from_secs(10),
        wire.request("session/prompt", prompt),
    )
    .await
    .map_err(|_| unavailable("ACP prompt write timed out"))??;
    let mut text = TextStreams::default();
    let mut tools = HashMap::new();
    let mut cancel_deadline = None;
    let mut deadline_exceeded = false;
    let mut form_sequence = 0;
    let mut pending_form = None;
    let deadline = async {
        match turn_timeout {
            Some(limit) => sleep(limit).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(deadline);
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
                timeout(Duration::from_secs(5), wire.notify("session/cancel", json!({"sessionId": session})))
                    .await.map_err(|_| unavailable("ACP cancellation write timed out"))??;
                timeout_at(deadline, operations.cancel())
                    .await.map_err(|_| unavailable("branch operation cancellation timed out"))?
                    .map_err(|_| unavailable("could not cancel branch operations"))?;
            }
            _ = &mut deadline, if cancel_deadline.is_none() => {
                deadline_exceeded = true;
                cancel.cancel();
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
                    for event in text.finish(request, credentials) {
                        publish(events, cancel, event).await?;
                    }
                    return Ok((incoming, deadline_exceeded));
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
                            text.push(request, kind == "agent_thought_chunk", delta, credentials)
                        }
                        _ => {
                            if model::protected(value, credentials) {
                                return Err(unavailable("ACP update contains a model credential"));
                            }
                            update(value, &mut tools)?
                        }
                    };
                    if let Some(event) = event {
                        publish(events, cancel, event).await?;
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
                            publish(events, cancel, event).await?;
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
        Ok(_) => json!({"error":CallbackError::Denied.response(),"id":id,"jsonrpc":"2.0"}),
        Err(error) => json!({"error":error.response(),"id":id,"jsonrpc":"2.0"}),
    };
    timeout(Duration::from_secs(5), wire.write(&response))
        .await
        .map_err(|_| unavailable("ACP callback write timed out"))?
}

async fn publish(
    events: &mpsc::Sender<RuntimeEvent>,
    cancel: &CancellationToken,
    event: RuntimeEvent,
) -> Result<(), RuntimeError> {
    match timeout(Duration::from_secs(5), events.send(event)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => {
            cancel.cancel();
            Ok(())
        }
        Err(_) => Err(unavailable("ACP event delivery timed out")),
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
    ) -> Option<RuntimeEvent> {
        let pending = if thought {
            &mut self.thought
        } else {
            &mut self.answer
        };
        pending.push_str(delta);
        let delta = redact_pending(pending, credentials, false);
        text_event(request, thought, delta, &mut self.sequence)
    }

    fn finish(
        &mut self,
        request: &RuntimeTurnRequest,
        credentials: &Credentials,
    ) -> impl Iterator<Item = RuntimeEvent> {
        [(true, &mut self.thought), (false, &mut self.answer)]
            .into_iter()
            .filter_map(|(thought, pending)| {
                let delta = redact_pending(pending, credentials, true);
                text_event(request, thought, delta, &mut self.sequence)
            })
            .collect::<Vec<_>>()
            .into_iter()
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
                "deadline_exceeded" => "Agent deadline expired",
                "terminal_interrupted" => "A branch terminal was interrupted",
                "provider_usage_incomplete" => "xiaoO could not report complete provider usage",
                _ => "xiaoo acp could not complete the prompt",
            }
            .into(),
            retryable: false,
            details: json!({"usage_complete":usage.complete,"usage_status":usage.status,"observed_usage":usage.observed()}),
        },
        usage: usage.counts(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const TERMINAL_AGENT: &str = r#"#!/usr/bin/python3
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
prompt = read()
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

    #[tokio::test]
    async fn active_terminal_kill_notifies_the_acp_prompt() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("agent");
        std::fs::write(
            &binary,
            TERMINAL_AGENT
                .replace("@VERSION@", SUPPORTED_VERSION)
                .replace("@COMMIT@", SUPPORTED_BUILD_COMMIT),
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
        let cancel = CancellationToken::new();
        let operations = Arc::new(TurnOperations::new(
            backend,
            "turn".into(),
            true,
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
                None,
            ),
        )
        .await
        .unwrap();
        assert!(!poisoned);
        assert!(matches!(terminal, RuntimeEvent::Failed { error, .. }
            if error.code == "terminal_interrupted"));
    }
}
