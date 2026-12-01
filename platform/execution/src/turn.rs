use crate::turn_backlog::TurnBacklog;
use crate::turn_timing::{interaction_conflict, TurnTiming};
use platform_contracts_agent::{
    AgentRuntime, RuntimeCancelRequest, RuntimeCapability, RuntimeError, RuntimeEvent,
    RuntimeEventReceiver, RuntimeFailure, RuntimeInteractionRequest, RuntimeTurnRequest,
};
use platform_contracts_operation::{
    capability::exec::ExecResult, OperationBackend, OperationContext, OperationError,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};

const TURN_TOKEN_BUDGET: &str = "xgovernor.turn_token_budget";

/// One active operation or turn per execution instance.
#[derive(Default)]
pub struct TurnGate {
    active: Mutex<HashMap<String, ActiveTurn>>,
}

struct ActiveTurn {
    id: String,
    timing: Option<Arc<TurnTiming>>,
}

impl TurnGate {
    /// Claim the slot, returning the current holder on conflict.
    pub fn claim(&self, runtime_id: &str, turn_id: &str) -> Result<(), String> {
        let mut active = self.active.lock().expect("turn gate lock poisoned");
        if let Some(existing) = active.get(runtime_id) {
            return Err(existing.id.clone());
        }
        active.insert(
            runtime_id.into(),
            ActiveTurn {
                id: turn_id.into(),
                timing: None,
            },
        );
        Ok(())
    }

    pub fn is_active(&self, runtime_id: &str, turn_id: &str) -> bool {
        let active = self.active.lock().expect("turn gate lock poisoned");
        active
            .get(runtime_id)
            .is_some_and(|active| active.id == turn_id)
    }

    /// Release the slot only if still held by this turn.
    pub fn release(&self, runtime_id: &str, turn_id: &str) {
        let mut active = self.active.lock().expect("turn gate lock poisoned");
        if active
            .get(runtime_id)
            .is_some_and(|active| active.id == turn_id)
        {
            active.remove(runtime_id);
        }
    }

    pub fn forget(&self, runtime_id: &str) {
        self.active
            .lock()
            .expect("turn gate lock poisoned")
            .remove(runtime_id);
    }

    /// Arm the host clock for an accepted turn before forwarding its events.
    pub fn time_turn(
        &self,
        runtime_id: &str,
        turn_id: &str,
        limits: (Option<Duration>, Option<Duration>),
    ) {
        let mut active = self.active.lock().unwrap();
        if let Some(turn) = active.get_mut(runtime_id).filter(|turn| turn.id == turn_id) {
            turn.timing
                .get_or_insert_with(|| Arc::new(TurnTiming::new(limits.0, limits.1)));
        }
    }

    fn timing(&self, runtime_id: &str, turn_id: &str) -> Option<Arc<TurnTiming>> {
        let active = self.active.lock().unwrap();
        active
            .get(runtime_id)
            .filter(|turn| turn.id == turn_id)?
            .timing
            .clone()
    }

    pub async fn answer_interaction(
        &self,
        runtime: &dyn AgentRuntime,
        request: RuntimeInteractionRequest,
    ) -> Result<(), RuntimeError> {
        self.timing(&request.runtime_id, &request.turn_id)
            .ok_or_else(interaction_conflict)?
            .answer(runtime, request)
            .await
    }

    pub fn claim_operation(
        self: &Arc<Self>,
        runtime_id: &str,
        operation_id: String,
    ) -> Result<OperationGuard, String> {
        self.claim(runtime_id, &operation_id)?;
        Ok(OperationGuard {
            gate: Some(self.clone()),
            runtime_id: runtime_id.into(),
            operation_id,
        })
    }
}

pub struct OperationGuard {
    gate: Option<Arc<TurnGate>>,
    runtime_id: String,
    operation_id: String,
}

/// Retain the session operation claim through cancellation and the backend's
/// cleanup acknowledgement, including when the request connection closes.
pub async fn exec_with_guard<F, Fut>(
    backend: Arc<dyn OperationBackend>,
    guard: OperationGuard,
    run: F,
) -> Result<ExecResult, OperationError>
where
    F: FnOnce(Arc<dyn OperationBackend>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<ExecResult, OperationError>> + Send,
{
    use crate::OperationExecutionExt;
    platform_sandbox::execution::supervise(move |mut stopped| async move {
        let id = &guard.operation_id;
        backend.begin_turn(id).await?;
        let context = OperationContext {
            turn_id: id.clone(),
            operation_id: id.clone(),
        };
        let operation = crate::with_operation_context(context, run(backend.clone()));
        tokio::pin!(operation);
        let result = tokio::select! {
            biased;
            _ = &mut stopped => {
                if let Some(control) = backend.execution_control() {
                    // Keep the slot and the receipt receiver with the command owner.
                    let blocked = control.block_turn(id);
                    let receipt = operation.await;
                    receipt.and_then(|value| blocked.map(|()| value))
                } else {
                    Err(OperationError::Transport { message: "session exec disconnected".into() })
                }
            }
            result = &mut operation => result,
        };
        let cleanup = backend.finish_turn(id).await;
        match result {
            Err(interrupted @ OperationError::ExecutionInterrupted { .. }) => Err(interrupted),
            result => {
                cleanup?;
                result
            }
        }
    })
    .await
    .map_err(|_| OperationError::Transport {
        message: "session exec cleanup unconfirmed".into(),
    })?
}

impl OperationGuard {
    /// Pass the active claim to the runtime event forwarder.
    pub fn handoff_to_forwarder(mut self) {
        self.gate.take();
    }
}

impl Drop for OperationGuard {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.release(&self.runtime_id, &self.operation_id);
        }
    }
}

pub enum SubmitTurnError {
    Busy(String),
    Runtime(RuntimeError),
}

pub async fn submit_turn(
    gate: &TurnGate,
    runtime: &dyn AgentRuntime,
    request: RuntimeTurnRequest,
) -> Result<RuntimeEventReceiver, SubmitTurnError> {
    submit_turn_with_budget(gate, runtime, request, None).await
}

pub fn supports_turn_token_budget(runtime: &dyn AgentRuntime) -> bool {
    runtime
        .capabilities()
        .contains(&RuntimeCapability::HardTurnTokenBudget)
}

pub async fn submit_turn_with_budget(
    gate: &TurnGate,
    runtime: &dyn AgentRuntime,
    mut request: RuntimeTurnRequest,
    budget: Option<std::num::NonZeroU64>,
) -> Result<RuntimeEventReceiver, SubmitTurnError> {
    request.ext.remove(TURN_TOKEN_BUDGET);
    if let Some(budget) = budget {
        if !supports_turn_token_budget(runtime) {
            return Err(SubmitTurnError::Runtime(
                RuntimeError::UnsupportedCapability {
                    capability: "turn_token_budget".into(),
                },
            ));
        }
        request
            .ext
            .insert(TURN_TOKEN_BUDGET.into(), budget.get().into());
    }
    let runtime_id = request.runtime_id.clone();
    let turn_id = request.turn_id.clone();
    gate.claim(&runtime_id, &turn_id)
        .map_err(SubmitTurnError::Busy)?;
    match runtime.submit_turn(request).await {
        Ok(events) => Ok(events),
        Err(error) => {
            gate.release(&runtime_id, &turn_id);
            Err(SubmitTurnError::Runtime(error))
        }
    }
}

pub async fn cancel_turn(
    runtime: &dyn AgentRuntime,
    runtime_id: &str,
    turn_id: Option<&str>,
) -> Result<(), RuntimeError> {
    runtime
        .cancel(RuntimeCancelRequest {
            runtime_id: runtime_id.to_string(),
            turn_id: turn_id.map(str::to_string),
        })
        .await
}

/// Persist and project terminal state even after the subscriber disconnects.
pub async fn forward_turn<Event, Prepare, PrepareFuture>(
    gate: Arc<TurnGate>,
    runtime: Arc<dyn AgentRuntime>,
    runtime_id: String,
    turn_id: String,
    runtime_events: RuntimeEventReceiver,
    output: mpsc::Sender<Event>,
    prepare: Prepare,
    stream_closed: impl FnOnce() -> Event,
) where
    Event: Serialize + DeserializeOwned,
    Prepare: FnMut(RuntimeEvent) -> PrepareFuture,
    PrepareFuture: Future<Output = Event>,
{
    forward_events(
        gate,
        runtime_id.clone(),
        turn_id.clone(),
        runtime_events,
        output,
        prepare,
        move || Err(stream_closed()),
        move || {
            tokio::spawn(async move {
                let _ = cancel_turn(runtime.as_ref(), &runtime_id, Some(&turn_id)).await;
            });
        },
    )
    .await;
}

/// Feed a synthetic EOF failure through the same preparation as other terminals.
pub async fn forward_turn_with_terminal<Event, Prepare, PrepareFuture>(
    gate: Arc<TurnGate>,
    runtime: Arc<dyn AgentRuntime>,
    runtime_id: String,
    turn_id: String,
    runtime_events: RuntimeEventReceiver,
    output: mpsc::Sender<Event>,
    prepare: Prepare,
    stream_closed: impl FnOnce() -> RuntimeEvent,
) where
    Event: Serialize + DeserializeOwned,
    Prepare: FnMut(RuntimeEvent) -> PrepareFuture,
    PrepareFuture: Future<Output = Event>,
{
    forward_events(
        gate,
        runtime_id.clone(),
        turn_id.clone(),
        runtime_events,
        output,
        prepare,
        move || Ok(stream_closed()),
        move || {
            tokio::spawn(async move {
                let _ = cancel_turn(runtime.as_ref(), &runtime_id, Some(&turn_id)).await;
            });
        },
    )
    .await;
}

async fn forward_events<Event, Prepare, PrepareFuture>(
    gate: Arc<TurnGate>,
    runtime_id: String,
    turn_id: String,
    mut runtime_events: RuntimeEventReceiver,
    output: mpsc::Sender<Event>,
    mut prepare: Prepare,
    stream_closed: impl FnOnce() -> Result<RuntimeEvent, Event>,
    cancel: impl FnOnce(),
) where
    Event: Serialize + DeserializeOwned,
    Prepare: FnMut(RuntimeEvent) -> PrepareFuture,
    PrepareFuture: Future<Output = Event>,
{
    let timing = gate.timing(&runtime_id, &turn_id);
    let expiry = async {
        match timing.as_deref() {
            Some(timing) if timing.expired().await => (),
            _ => std::future::pending().await,
        }
    };
    tokio::pin!(expiry);
    let mut cancel = Some(cancel);
    let mut output = Some(output);
    let mut backlog = None::<TurnBacklog>;
    let mut waiting = None;
    let mut stream_closed = Some(stream_closed);
    let mut finished = false;
    while !finished || backlog.is_some() || waiting.is_some() {
        let incoming = tokio::select! {
            permit = async { output.as_ref().unwrap().clone().reserve_owned().await },
                if backlog.is_some() || waiting.is_some() => {
                let delivered = match permit {
                    Ok(permit) => {
                        let next = match backlog.as_mut() {
                            Some(queue) => queue.pop().await,
                            None => Ok(waiting.take().expect("pending delivery")),
                        };
                        match next {
                            Ok(event) => {
                                permit.send(event);
                                true
                            }
                            Err(error) => {
                                tracing::error!(%error, "failed to read turn event backlog");
                                false
                            }
                        }
                    }
                    Err(_) => false,
                };
                if !delivered {
                    output = None;
                    backlog = None;
                    waiting = None;
                } else if backlog.as_ref().is_some_and(TurnBacklog::is_empty) {
                    backlog = None;
                }
                continue;
            }
            incoming = runtime_events.recv(), if !finished && waiting.is_none() => incoming,
            _ = &mut expiry, if !finished && cancel.is_some() => {
                cancel.take().expect("armed cancellation")();
                continue;
            }
        };
        let arrived = Instant::now();
        let event = match incoming {
            Some(event) => Ok(event),
            None => stream_closed.take().expect("first EOF")(),
        };
        let terminal = event.as_ref().map_or(true, RuntimeEvent::is_terminal);
        let timed_out = timing.as_ref().is_some_and(|timing| {
            if terminal {
                timing.stop(arrived)
            } else {
                if let Ok(RuntimeEvent::InteractionRequested { interaction_id, .. }) = &event {
                    timing.requested(interaction_id, arrived);
                }
                timing.timed_out()
            }
        });
        let prepared = match event {
            Ok(event) if terminal && timed_out => prepare(timeout_terminal(event)).await,
            Ok(_) if timed_out => continue,
            Ok(event) => prepare(event).await,
            Err(projected) => projected,
        };
        if terminal {
            gate.release(&runtime_id, &turn_id);
            finished = true;
        }
        let Some(sender) = output.as_ref().filter(|sender| !sender.is_closed()) else {
            backlog = None;
            continue;
        };
        let prepared = if backlog.is_none() {
            match sender.try_send(prepared) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => continue,
                Err(mpsc::error::TrySendError::Full(event)) => event,
            }
        } else {
            prepared
        };
        if finished {
            waiting = Some(prepared);
        } else if let Err(error) = TurnBacklog::push(&mut backlog, &prepared).await {
            tracing::warn!(%error, "turn event backlog unavailable; waiting for subscriber");
            waiting = Some(prepared);
        }
    }
}

/// Runtime failure for an EOF before the adapter produced a terminal event.
/// The session owner should pass this through its normal terminal preparation.
pub fn event_stream_closed(retryable: bool, details: serde_json::Value) -> RuntimeEvent {
    RuntimeEvent::Failed {
        error: RuntimeFailure {
            code: "event_stream_closed".into(),
            message: "runtime event stream closed before a terminal event".into(),
            retryable,
            details,
        },
        usage: Default::default(),
    }
}

fn timeout_terminal(event: RuntimeEvent) -> RuntimeEvent {
    let (usage, details) = match event {
        RuntimeEvent::Failed { ref error, .. } if error.code == "operation_result_unknown" => {
            return event;
        }
        RuntimeEvent::Failed { error, usage } => (usage, error.details),
        RuntimeEvent::Completed { usage, .. } => (usage, serde_json::Value::Null),
        _ => unreachable!("checked terminal event"),
    };
    RuntimeEvent::Failed {
        error: RuntimeFailure {
            code: "deadline_exceeded".into(),
            message: "Agent deadline expired".into(),
            retryable: false,
            details,
        },
        usage,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use platform_contracts_agent::RuntimeTurnOutcome;

    #[tokio::test(start_paused = true)]
    async fn a_ready_terminal_at_the_work_deadline_is_reported_as_expired() {
        let gate = Arc::new(TurnGate::default());
        gate.claim("session", "turn").unwrap();
        let budget = Duration::from_secs(1);
        gate.time_turn("session", "turn", (Some(budget), None));
        let (runtime, events) = mpsc::channel(1);
        let (output, mut subscriber) = mpsc::channel(1);
        tokio::time::advance(budget).await;
        runtime
            .send(RuntimeEvent::Completed {
                outcome: RuntimeTurnOutcome::Complete,
                usage: Default::default(),
            })
            .await
            .unwrap();

        forward_events(
            gate.clone(),
            "session".into(),
            "turn".into(),
            events,
            output,
            std::future::ready,
            || panic!("missing terminal event"),
            || {},
        )
        .await;

        assert!(matches!(
            subscriber.recv().await,
            Some(RuntimeEvent::Failed { error, .. }) if error.code == "deadline_exceeded"
        ));
        assert!(!gate.is_active("session", "turn"));
    }

    #[tokio::test]
    async fn terminal_is_prepared_before_a_slow_subscriber_reads_its_backlog() {
        for eof in [false, true] {
            let gate = Arc::new(TurnGate::default());
            gate.claim("session", "turn").unwrap();
            gate.time_turn("session", "turn", (Some(Duration::from_secs(1)), None));
            let (runtime, events) = mpsc::channel(16);
            let (output, mut subscriber) = mpsc::channel(1);
            let (prepared, mut terminal) = mpsc::unbounded_channel();
            for sequence in 0..4 {
                runtime
                    .send(RuntimeEvent::OutputDelta {
                        stream_id: "assistant".into(),
                        sequence,
                        delta: sequence.to_string(),
                    })
                    .await
                    .unwrap();
            }
            if !eof {
                runtime
                    .send(RuntimeEvent::Completed {
                        outcome: RuntimeTurnOutcome::Complete,
                        usage: Default::default(),
                    })
                    .await
                    .unwrap();
            }
            drop(runtime);
            let task = tokio::spawn(forward_events(
                gate.clone(),
                "session".into(),
                "turn".into(),
                events,
                output,
                move |event| {
                    if event.is_terminal() {
                        prepared.send(event.clone()).unwrap();
                    }
                    std::future::ready(event)
                },
                || Ok(event_stream_closed(false, serde_json::Value::Null)),
                || panic!("queued natural terminal triggered cancellation"),
            ));
            let saved = tokio::time::timeout(Duration::from_secs(1), terminal.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(!gate.is_active("session", "turn"));
            for sequence in 0..4 {
                assert!(
                    matches!(subscriber.recv().await, Some(RuntimeEvent::OutputDelta { sequence: found, .. }) if sequence == found)
                );
            }
            assert_eq!(subscriber.recv().await, Some(saved.clone()));
            if eof {
                assert!(
                    matches!(saved, RuntimeEvent::Failed { error, .. } if error.code == "event_stream_closed")
                );
            } else {
                assert!(matches!(
                    saved,
                    RuntimeEvent::Completed {
                        outcome: RuntimeTurnOutcome::Complete,
                        ..
                    }
                ));
            }
            assert!(subscriber.recv().await.is_none());
            task.await.unwrap();
        }
    }
}
