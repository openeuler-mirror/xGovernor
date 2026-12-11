use crate::{
    operations::{CallbackError, Callbacks, TurnOperations},
    wire::{transport_error, Wire, USAGE},
    *,
};
use platform_agent_acp::{schema, Message};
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
    events: &mpsc::Sender<RuntimeEvent>,
    form: Form,
    tools_off: bool,
    time_limit: Option<Duration>,
    trace: &mut TurnTraceCapture,
) -> (RuntimeEvent, bool) {
    let mut callbacks = Callbacks::new(operations.clone());
    let mut timed_out = false;
    let response = {
        let prompt = drive(
            wire,
            session,
            request,
            &mut callbacks,
            operations.clone(),
            &cancel,
            events,
            &form,
            tools_off,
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
    };
    form.clear();

    let broken = response.is_err();
    let cancellation_started = operations.stopping.load(Ordering::Acquire);
    let usage = Usage::from_response(response.as_ref().ok());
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
    if let Err(error) = &response {
        if i32::from(error.code) == -32601 {
            wire::unsupported_installation("session/prompt");
            return (failed("unsupported_xiaoo_installation", usage), false);
        }
        let code = match error.message.as_str() {
            "operation_result_unknown" => "operation_result_unknown",
            "interaction_required" => "interaction_required",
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
        if stop_reason(&response) == Some(schema::StopReason::Refusal) {
            return (failed("model_refusal", usage), false);
        }
        return (failed("unexpected_acp_stop_reason", usage), true);
    };
    if !usage.complete {
        if outcome == RuntimeTurnOutcome::Cancelled {
            return (failed("cancelled", usage), false);
        }
        let _ = events.send(RuntimeEvent::Extension {
            namespace: EXT_NAMESPACE.into(),
            payload: json!({"kind":"usage_observation","status":usage.status,"observed_usage":usage.observed()}),
        }).await;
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
    prompt: impl std::future::Future<Output = Result<PromptReply, RuntimeError>>,
) -> Result<PromptReply, RuntimeError> {
    timeout(CLEANUP_TIMEOUT, prompt)
        .await
        .map_err(|_| unavailable("ACP cancellation timed out"))?
}

type PromptReply = Result<Value, schema::Error>;

fn stop_reason(response: &PromptReply) -> Option<schema::StopReason> {
    serde_json::from_value(response.as_ref().ok()?["stopReason"].clone()).ok()
}

fn prompt_outcome(response: &PromptReply) -> Option<RuntimeTurnOutcome> {
    Some(match stop_reason(response)? {
        schema::StopReason::EndTurn => RuntimeTurnOutcome::Complete,
        schema::StopReason::MaxTurnRequests => RuntimeTurnOutcome::MaxTurns,
        schema::StopReason::MaxTokens => RuntimeTurnOutcome::ModelOutputLimit,
        schema::StopReason::Cancelled => RuntimeTurnOutcome::Cancelled,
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
    events: &mpsc::Sender<RuntimeEvent>,
    form: &Form,
    tools_off: bool,
    trace: &mut TurnTraceCapture,
) -> Result<PromptReply, RuntimeError> {
    let mut prompt = json!({
        "sessionId": session, "prompt": [{"type":"text","text":request.text}],
    });
    if tools_off {
        prompt["_meta"][PROFILE]["allowedTools"] = json!([]);
    }
    let id = wire
        .transport
        .request("session/prompt", prompt)
        .await
        .map_err(transport_error)?;
    let mut sequence = 0;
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
                timeout_at(deadline, wire.transport.cancel(session))
                    .await.map_err(|_| unavailable("ACP cancellation write timed out"))?
                    .map_err(transport_error)?;
                timeout_at(deadline, operations.cancel())
                    .await.map_err(|_| unavailable("branch operation cancellation timed out"))?
                    .map_err(|_| unavailable("could not cancel branch operations"))?;
            }
            reply = callbacks.replies.join_next(), if !callbacks.replies.is_empty() => {
                let (id, reply) = reply.expect("nonempty callback queue")
                    .map_err(|_| unavailable("ACP callback failed"))?;
                respond(wire, id, reply).await?;
            }
            answer = async {
                let (_, receiver): &mut (Value, tokio::sync::oneshot::Receiver<Value>) =
                    pending_form.as_mut().expect("pending form");
                receiver.await
            }, if pending_form.is_some() => {
                let (id, _) = pending_form.take().expect("pending form");
                if let Ok(reply) = answer {
                    respond(wire, id, Ok(reply)).await?;
                }
            }
            incoming = wire.transport.next(id) => match incoming.map_err(transport_error)? {
                Message::Result(result) => {
                    // A completed turn must include all preceding callback responses.
                    if !callbacks.replies.is_empty() {
                        return Err(unavailable("ACP prompt completed with pending callbacks"));
                    }
                    return Ok(result);
                }
                Message::Notification { method, params } if method == "$/cancel_request" => {
                    if pending_form.as_ref().is_some_and(|(id, _)| params["requestId"] == *id) {
                        form.clear();
                        pending_form = None;
                    }
                }
                Message::Notification { .. } => return Err(unavailable("ACP callback omitted its ID")),
                Message::Update(params) => {
                    if params["sessionId"] != session {
                        continue;
                    }
                    let value = &params["update"];
                    let event = match value["sessionUpdate"].as_str() {
                        Some(kind @ ("agent_message_chunk" | "agent_thought_chunk")) => {
                            let delta = value["content"]["text"].as_str()
                                .ok_or_else(|| unavailable("invalid ACP text update"))?;
                            let thought = kind == "agent_thought_chunk";
                            let step = if thought {
                                RuntimeStepKind::Thought
                            } else {
                                RuntimeStepKind::Reply
                            };
                            trace.text(step, delta);
                            text_event(request, thought, delta.into(), &mut sequence)
                        }
                        _ => {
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
                }
                Message::Request { id: callback_id, method, params } => {
                    if params["sessionId"] != session {
                        return Err(unavailable("ACP message belongs to another session"));
                    }
                    if method == "elicitation/create" {
                        form_sequence += 1;
                        if cancel_deadline.is_none() && pending_form.is_none() {
                            if let Some((event, receiver)) = form.issue(form_sequence, request, &params) {
                                pending_form = Some((callback_id, receiver));
                                publish(events, cancel, event).await;
                                continue;
                            }
                        }
                        respond(wire, callback_id, Ok(json!({"action":"decline"}))).await?;
                    } else if let Some(reply) = callbacks.dispatch(callback_id.clone(), &method, params).await {
                        respond(wire, callback_id, reply).await?;
                    }
                }
            }
        }
    }
}

async fn respond(
    wire: &mut Wire,
    id: Value,
    reply: Result<Value, CallbackError>,
) -> Result<(), RuntimeError> {
    wire.transport
        .respond(id, reply.map_err(CallbackError::response))
        .await
        .map_err(transport_error)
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
    fn from_response(value: Option<&PromptReply>) -> Self {
        let report = value
            .and_then(|response| match response {
                Ok(result) => Some(&result["_meta"][USAGE]),
                Err(error) => error.data.as_ref().map(|data| &data["usage"]),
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
                "unsupported_xiaoo_installation" => wire::INCOMPATIBLE,
                "cancelled" => "Agent turn cancelled",
                "deadline_exceeded" => "Agent turn timed out",
                "terminal_interrupted" => "A branch terminal was interrupted",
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
    "protocolVersion":1, "agentInfo":{"name":"xiaoo","version":"4.0.0-fixture"},
    "agentCapabilities":{"loadSession":True, "_meta":{"org.openeuler.xiaoo/acp":{
        "mode":"controlled-coding","version":1,"turnToolPolicy":True,
        "state":{"format":"xiaoo-acp-conversation","version":1,"readVersions":[1],"writeVersions":[1]}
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
        std::fs::write(&binary, INIT_AGENT.to_owned() + script).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        let runtime = XiaooRuntime::with_executable(binary);
        let mut wire = Wire::spawn(&runtime, dir.path()).await.unwrap();
        wire.initialize(true, false).await.unwrap();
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
            None,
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
                &events,
                Form::new(false),
                false,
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
