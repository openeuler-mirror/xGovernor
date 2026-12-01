use crate::turn_timing::{interaction_conflict, TurnTiming};
use platform_contracts_agent::{
    AgentRuntime, RuntimeCancelRequest, RuntimeCapability, RuntimeError, RuntimeEvent,
    RuntimeEventReceiver, RuntimeFailure, RuntimeInteractionRequest, RuntimeTurnRequest,
};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;

const TURN_TOKEN_BUDGET: &str = "xgovernor.turn_token_budget";

const FORWARD_SEND_TIMEOUT: Duration = Duration::from_secs(8);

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
    pub fn time_turn(&self, runtime_id: &str, turn_id: &str, limits: (Duration, Duration)) {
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
            gate: self.clone(),
            runtime_id: runtime_id.into(),
            operation_id,
        })
    }
}

pub struct OperationGuard {
    gate: Arc<TurnGate>,
    runtime_id: String,
    operation_id: String,
}

impl Drop for OperationGuard {
    fn drop(&mut self) {
        self.gate.release(&self.runtime_id, &self.operation_id);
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

/// Let the caller persist and project events before delivery. Cancel abandoned
/// work, drain its stream, and release the slot when it is safe to start again.
pub async fn forward_turn<Event, Prepare, PrepareFuture>(
    gate: Arc<TurnGate>,
    runtime: Arc<dyn AgentRuntime>,
    runtime_id: String,
    turn_id: String,
    mut runtime_events: RuntimeEventReceiver,
    output: mpsc::Sender<Event>,
    mut prepare: Prepare,
    stream_closed: impl FnOnce() -> Event,
) where
    Prepare: FnMut(RuntimeEvent) -> PrepareFuture,
    PrepareFuture: Future<Output = Event>,
{
    let timing = gate.timing(&runtime_id, &turn_id);
    if let Some(timing) = timing.clone() {
        let (runtime, runtime_id, turn_id) = (runtime.clone(), runtime_id.clone(), turn_id.clone());
        tokio::spawn(async move {
            if timing.expired().await {
                let _ = cancel_turn(runtime.as_ref(), &runtime_id, Some(&turn_id)).await;
            }
        });
    }
    let timing = timing.as_deref();
    let mut subscriber_abandoned = false;
    loop {
        let event = if subscriber_abandoned {
            runtime_events.recv().await
        } else {
            tokio::select! {
                biased;
                _ = output.closed() => {
                    subscriber_abandoned = true;
                    if timing.is_none_or(|timing| timing.stop()) {
                        let _ = cancel_turn(runtime.as_ref(), &runtime_id, Some(&turn_id)).await;
                    }
                    continue;
                }
                event = runtime_events.recv() => event,
            }
        };
        let Some(mut event) = event else {
            break;
        };
        let terminal = event.is_terminal();
        if let Some(timing) = timing {
            if terminal {
                timing.stop();
                if timing.timed_out() {
                    event = timeout_terminal(event);
                }
            } else if let RuntimeEvent::InteractionRequested { interaction_id, .. } = &event {
                timing.requested(interaction_id);
            }
        }
        if !terminal && (subscriber_abandoned || timing.is_some_and(TurnTiming::timed_out)) {
            continue;
        }
        // Terminal preparation is required even when delivery is impossible.
        let event = prepare(event).await;
        if terminal {
            gate.release(&runtime_id, &turn_id);
        }
        if !subscriber_abandoned {
            let sent = tokio::time::timeout(FORWARD_SEND_TIMEOUT, output.send(event)).await;
            if !terminal && !matches!(sent, Ok(Ok(()))) {
                subscriber_abandoned = true;
                if timing.is_none_or(|timing| timing.stop()) {
                    let _ = cancel_turn(runtime.as_ref(), &runtime_id, Some(&turn_id)).await;
                }
            }
        }
        if terminal {
            return;
        }
    }
    if let Some(timing) = timing {
        timing.stop();
    }
    if !subscriber_abandoned {
        let _ = tokio::time::timeout(FORWARD_SEND_TIMEOUT, output.send(stream_closed())).await;
    }
    gate.release(&runtime_id, &turn_id);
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
