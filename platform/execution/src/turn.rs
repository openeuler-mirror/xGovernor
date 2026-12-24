use platform_contracts_agent::{
    AgentRuntime, RuntimeCancelRequest, RuntimeError, RuntimeEventReceiver, RuntimeTurnRequest,
};
use std::{collections::HashMap, sync::Mutex};

/// One active turn per execution instance.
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
        active.insert(runtime_id.into(), turn_id.into());
        Ok(())
    }

    /// Release the slot only if still held by this turn.
    pub fn release(&self, runtime_id: &str, turn_id: &str) {
        let mut active = self.active.lock().expect("turn gate lock poisoned");
        if active
            .get(runtime_id)
            .is_some_and(|active| active == turn_id)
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
