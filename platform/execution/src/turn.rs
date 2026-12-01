use platform_contracts_agent::{
    AgentRuntime, RuntimeCancelRequest, RuntimeError, RuntimeEvent, RuntimeEventReceiver,
    RuntimeTurnRequest,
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
    active: Mutex<HashMap<String, String>>,
}

impl TurnGate {
    /// Claim the slot, returning the current holder on conflict.
    pub fn claim(&self, runtime_id: &str, turn_id: &str) -> Result<(), String> {
        let mut active = self.active.lock().expect("turn gate lock poisoned");
        if let Some(existing) = active.get(runtime_id) {
            return Err(existing.clone());
        }
        active.insert(runtime_id.to_string(), turn_id.to_string());
        Ok(())
    }

    pub fn is_active(&self, runtime_id: &str, turn_id: &str) -> bool {
        let active = self.active.lock().expect("turn gate lock poisoned");
        active.get(runtime_id).map(String::as_str) == Some(turn_id)
    }

    /// Release the slot only if still held by this turn.
    pub fn release(&self, runtime_id: &str, turn_id: &str) {
        let mut active = self.active.lock().expect("turn gate lock poisoned");
        if active.get(runtime_id).map(String::as_str) == Some(turn_id) {
            active.remove(runtime_id);
        }
    }

    pub fn forget(&self, runtime_id: &str) {
        self.active
            .lock()
            .expect("turn gate lock poisoned")
            .remove(runtime_id);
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
    runtime.runtime_kind() == "opencode"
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
    let mut subscriber_abandoned = false;
    loop {
        let event = if subscriber_abandoned {
            runtime_events.recv().await
        } else {
            tokio::select! {
                biased;
                _ = output.closed() => {
                    subscriber_abandoned = true;
                    let _ = cancel_turn(runtime.as_ref(), &runtime_id, Some(&turn_id)).await;
                    continue;
                }
                event = runtime_events.recv() => event,
            }
        };
        let Some(event) = event else {
            break;
        };
        let terminal = event.is_terminal();
        if subscriber_abandoned && !terminal {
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
                let _ = cancel_turn(runtime.as_ref(), &runtime_id, Some(&turn_id)).await;
            }
        }
        if terminal {
            return;
        }
    }
    if !subscriber_abandoned {
        let _ = tokio::time::timeout(FORWARD_SEND_TIMEOUT, output.send(stream_closed())).await;
    }
    gate.release(&runtime_id, &turn_id);
}
