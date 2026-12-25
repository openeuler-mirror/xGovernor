//! Ownership and admission for supervised commands on one backend.
use crate::execution::OPERATION_CONTEXT;
use platform_contracts_operation::{ExecutionState, OperationContext, OperationError};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::Notify;

pub(crate) const CLEANUP_WAIT: Duration = Duration::from_secs(15);

#[derive(Default)]
pub(crate) struct CommandControl {
    state: Mutex<ControlState>,
    changed: Notify,
    interrupted: Notify,
}

#[derive(Default)]
struct ControlState {
    closed: bool,
    turn: Option<(String, bool)>,
    flights: HashMap<String, (Arc<Flight>, FlightState)>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlightState {
    Running,
    Unconfirmed,
}

pub(crate) struct Flight {
    pub(crate) context: OperationContext,
    pub(crate) tag: String,
    stop: Notify,
    stopping: AtomicBool,
}

impl Flight {
    fn new(context: OperationContext) -> Arc<Self> {
        Arc::new(Self {
            tag: format!("xgovernor-{}", uuid::Uuid::new_v4()),
            context,
            stop: Notify::new(),
            stopping: AtomicBool::new(false),
        })
    }

    pub(crate) fn request_stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        self.stop.notify_one();
    }

    pub(crate) async fn stopped(&self) {
        if !self.stopping.load(Ordering::Relaxed) {
            self.stop.notified().await;
        }
    }
}

fn failure(message: impl Into<String>) -> OperationError {
    OperationError::Transport {
        message: message.into(),
    }
}

pub(crate) fn not_started(message: impl ToString) -> OperationError {
    not_started_with_stderr(message, Vec::new())
}

pub(crate) fn not_started_with_stderr(message: impl ToString, stderr: Vec<u8>) -> OperationError {
    OperationError::ExecutionInterrupted {
        message: message.to_string(),
        stdout: Vec::new(),
        stderr,
        state: ExecutionState::NotStarted,
        exit_code: None,
        timed_out: None,
    }
}

pub(crate) fn classify_before_dispatch(error: OperationError) -> OperationError {
    match error {
        OperationError::Transport { message } => not_started(message),
        error => error,
    }
}

impl CommandControl {
    fn available(state: &ControlState) -> Result<(), OperationError> {
        if state.closed
            || state
                .flights
                .values()
                .any(|(_, status)| *status == FlightState::Unconfirmed)
        {
            return Err(failure("command cleanup unconfirmed or instance closed"));
        }
        Ok(())
    }

    fn check(
        state: &ControlState,
        context: Option<&OperationContext>,
    ) -> Result<(), OperationError> {
        Self::available(state)?;
        match (state.turn.as_ref(), context) {
            (Some((turn, true)), Some(context))
                if *turn == context.turn_id && !context.operation_id.is_empty() =>
            {
                Ok(())
            }
            (None, None) => Ok(()),
            _ => Err(failure("stale or cancelled tool context")),
        }
    }

    pub(crate) fn check_context(&self) -> Result<(), OperationError> {
        let context = OPERATION_CONTEXT.try_with(Clone::clone).ok();
        let state = self.state.lock().unwrap();
        Self::available(&state)?;
        if state
            .flights
            .values()
            .any(|(flight, _)| flight.stopping.load(Ordering::Relaxed))
        {
            return Err(failure("command cleanup pending"));
        }
        if context.is_none() && !state.turn.as_ref().is_some_and(|(_, open)| !open) {
            return Ok(());
        }
        Self::check(&state, context.as_ref())
    }

    pub(crate) async fn wait_for_access<T>(
        &self,
        acquire: impl std::future::Future<Output = T>,
    ) -> Result<T, OperationError> {
        // Subscribe before checking admission. A blocked turn can finish and
        // disappear while the waiter is still waiting to be polled.
        let interrupted = self.interrupted.notified();
        self.check_context()?;
        tokio::select! {
            biased;
            _ = interrupted => Err(failure("operation interrupted before dispatch")),
            guard = acquire => {
                self.check_context()?;
                Ok(guard)
            }
        }
    }

    pub(crate) fn register_operation(
        &self,
        context: Option<OperationContext>,
    ) -> Result<Arc<Flight>, OperationError> {
        let mut state = self.state.lock().unwrap();
        Self::check(&state, context.as_ref()).map_err(classify_before_dispatch)?;
        let flight = Flight::new(context.unwrap_or_else(|| OperationContext {
            turn_id: String::new(),
            operation_id: uuid::Uuid::new_v4().to_string(),
        }));
        state
            .flights
            .insert(flight.tag.clone(), (flight.clone(), FlightState::Running));
        Ok(flight)
    }

    pub(crate) fn complete(&self, flight: &Flight, confirmed: bool) {
        self.complete_with(flight, confirmed, || {});
    }

    pub(crate) fn complete_with(&self, flight: &Flight, confirmed: bool, release: impl FnOnce()) {
        let mut state = self.state.lock().unwrap();
        let Some((_, status)) = state.flights.get_mut(&flight.tag) else {
            release();
            return;
        };
        if confirmed {
            state.flights.remove(&flight.tag);
            if state.flights.is_empty() && state.turn.as_ref().is_some_and(|(_, open)| !open) {
                state.turn = None;
            }
        } else {
            *status = FlightState::Unconfirmed;
            self.interrupted.notify_waiters();
        }
        // A drain must not observe completion while the command still owns access.
        release();
        self.changed.notify_waiters();
    }

    pub(crate) async fn retired(&self, flight: &Flight) {
        loop {
            let changed = self.changed.notified();
            if !self.state.lock().unwrap().flights.contains_key(&flight.tag) {
                return;
            }
            changed.await;
        }
    }

    pub(crate) fn confirm_shutdown(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        self.interrupted.notify_waiters();
        state.turn = None;
        state.flights.clear();
        self.changed.notify_waiters();
    }

    pub(crate) fn begin_turn(&self, turn: &str) -> Result<(), OperationError> {
        let mut state = self.state.lock().unwrap();
        Self::available(&state)?;
        if turn.is_empty() || state.turn.is_some() || !state.flights.is_empty() {
            return Err(failure("turn or cleanup already pending"));
        }
        state.turn = Some((turn.into(), true));
        Ok(())
    }

    pub(crate) fn block_turn(&self, turn: &str) {
        let mut state = self.state.lock().unwrap();
        if let Some((id, open)) = state.turn.as_mut() {
            if id == turn {
                *open = false;
                self.interrupted.notify_waiters();
            }
        }
        for (flight, _) in state
            .flights
            .values()
            .filter(|(flight, _)| flight.context.turn_id == turn)
        {
            flight.request_stop();
        }
    }

    pub(crate) async fn shutdown_commands(&self) -> Result<(), OperationError> {
        self.shutdown_commands_within(CLEANUP_WAIT).await
    }

    pub(crate) async fn shutdown_commands_within(
        &self,
        wait: Duration,
    ) -> Result<(), OperationError> {
        {
            let mut state = self.state.lock().unwrap();
            state.closed = true;
            self.interrupted.notify_waiters();
            for (flight, _) in state.flights.values() {
                flight.request_stop();
            }
        }
        self.wait_for_cleanup(None, wait).await
    }

    pub(crate) async fn drain(&self, turn: &str, finish: bool) -> Result<(), OperationError> {
        self.drain_within(turn, finish, CLEANUP_WAIT).await
    }

    pub(crate) async fn drain_within(
        &self,
        turn: &str,
        finish: bool,
        wait: Duration,
    ) -> Result<(), OperationError> {
        self.block_turn(turn);
        self.wait_for_cleanup(Some(turn), wait).await?;
        let mut state = self.state.lock().unwrap();
        if finish && state.turn.as_ref().is_some_and(|(id, _)| id == turn) {
            state.turn = None;
        }
        Ok(())
    }

    async fn wait_for_cleanup(
        &self,
        turn: Option<&str>,
        wait: Duration,
    ) -> Result<(), OperationError> {
        tokio::time::timeout(wait, async {
            loop {
                let changed = self.changed.notified();
                {
                    let state = self.state.lock().unwrap();
                    let matching = state.flights.values().filter(|(flight, _)| {
                        turn.is_none_or(|turn| flight.context.turn_id == turn)
                    });
                    let mut running = false;
                    for (flight, status) in matching {
                        if *status == FlightState::Unconfirmed {
                            return Err(failure(format!(
                                "command cleanup unconfirmed ({})",
                                flight.tag
                            )));
                        }
                        running = true;
                    }
                    if !running {
                        return Ok(());
                    }
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| {
            failure("command cleanup unconfirmed: waiting for the exit receipt timed out")
        })?
    }

    #[cfg(test)]
    pub(crate) fn unconfirmed_tags(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .flights
            .values()
            .filter(|(_, status)| *status == FlightState::Unconfirmed)
            .map(|(flight, _)| flight.tag.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(turn: &str) -> OperationContext {
        OperationContext {
            turn_id: turn.into(),
            operation_id: "tool-op".into(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn late_exit_releases_the_original_turn_after_waiter_timeout() {
        let control = CommandControl::default();
        control.begin_turn("original").unwrap();
        let flight = control
            .register_operation(Some(context("original")))
            .unwrap();
        assert!(control.drain("original", true).await.is_err());
        assert!(control.begin_turn("next").is_err());
        control.complete(&flight, true);
        control.begin_turn("next").unwrap();
        control.drain("original", true).await.unwrap();
        assert!(control.register_operation(Some(context("next"))).is_ok());
    }
}
