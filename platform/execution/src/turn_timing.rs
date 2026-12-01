use platform_contracts_agent::{AgentRuntime, RuntimeError, RuntimeInteractionRequest};
use std::{collections::HashSet, sync::Mutex, time::Duration};
use tokio::{sync::Notify, time::Instant};

pub(crate) struct TurnTiming {
    state: Mutex<State>,
    interaction_limit: Option<Duration>,
    changed: Notify,
    answering: tokio::sync::Mutex<()>,
}

struct State {
    since: Instant,
    work_left: Option<Duration>,
    pending: HashSet<String>,
    stop: Option<Stop>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    Other,
    Deadline,
}

impl TurnTiming {
    pub(crate) fn new(work: Option<Duration>, interaction_limit: Option<Duration>) -> Self {
        Self {
            state: Mutex::new(State {
                since: Instant::now(),
                work_left: work,
                pending: HashSet::new(),
                stop: None,
            }),
            interaction_limit,
            changed: Notify::new(),
            answering: Default::default(),
        }
    }

    fn remaining(&self, state: &State, now: Instant) -> Option<Duration> {
        let limit = if state.pending.is_empty() {
            state.work_left
        } else {
            self.interaction_limit
        };
        limit.map(|limit| limit.saturating_sub(now.saturating_duration_since(state.since)))
    }

    pub(crate) fn requested(&self, id: &str, now: Instant) {
        let mut state = self.state.lock().unwrap();
        let remaining = self.remaining(&state, now);
        if state.stop.is_some() || remaining == Some(Duration::ZERO) {
            return;
        }
        if state.pending.is_empty() {
            state.work_left = remaining;
            state.since = now;
            self.changed.notify_one();
        }
        state.pending.insert(id.into());
    }

    pub(crate) fn stop(&self, arrived: Instant) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.stop.is_none() {
            state.stop = Some(if self.remaining(&state, arrived) == Some(Duration::ZERO) {
                Stop::Deadline
            } else {
                Stop::Other
            });
            self.changed.notify_one();
        }
        state.stop == Some(Stop::Deadline)
    }

    pub(crate) fn timed_out(&self) -> bool {
        self.state.lock().unwrap().stop == Some(Stop::Deadline)
    }

    /// Claim the expiry atomically with respect to answers and terminal events.
    pub(crate) async fn expired(&self) -> bool {
        loop {
            let remaining = {
                let mut state = self.state.lock().unwrap();
                if state.stop.is_some() {
                    return false;
                }
                let remaining = self.remaining(&state, Instant::now());
                if remaining == Some(Duration::ZERO) {
                    state.stop = Some(Stop::Deadline);
                    return true;
                }
                remaining
            };
            tokio::select! {
                _ = self.changed.notified() => {},
                _ = async { tokio::time::sleep(remaining.expect("armed deadline")).await }, if remaining.is_some() => {},
            }
        }
    }

    pub(crate) async fn answer(
        &self,
        runtime: &dyn AgentRuntime,
        request: RuntimeInteractionRequest,
    ) -> Result<(), RuntimeError> {
        let _answer = self.answering.lock().await;
        let id = request.interaction_id.clone();
        {
            let state = self.state.lock().unwrap();
            if state.stop.is_some()
                || !state.pending.contains(&id)
                || self.remaining(&state, Instant::now()) == Some(Duration::ZERO)
            {
                return Err(interaction_conflict());
            }
        }
        runtime.answer_interaction(request).await?;
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        if state.stop == Some(Stop::Deadline)
            || (state.stop.is_none() && self.remaining(&state, now) == Some(Duration::ZERO))
        {
            return Err(interaction_conflict());
        }
        state.pending.remove(&id);
        if state.pending.is_empty() {
            state.since = now;
            self.changed.notify_one();
        }
        Ok(())
    }
}

pub(crate) fn interaction_conflict() -> RuntimeError {
    RuntimeError::Conflict {
        code: "interaction_not_pending".into(),
        message: "interaction is not pending on the active turn".into(),
    }
}
