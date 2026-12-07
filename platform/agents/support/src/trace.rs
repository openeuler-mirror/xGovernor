//! Capture native notifications in the order observed by an adapter.
use platform_contracts_agent::{
    RuntimeStepKind, RuntimeStepTiming, RuntimeToolActivityStatus, RuntimeTurnStep,
    RuntimeTurnTrace,
};
use std::{
    collections::HashMap,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Default)]
pub struct TurnTraceCapture {
    steps: Vec<RuntimeTurnStep>,
    tools: HashMap<String, (usize, Instant)>,
}

impl TurnTraceCapture {
    pub fn text(&mut self, kind: RuntimeStepKind, delta: &str) {
        if delta.is_empty() {
            return;
        }
        if let Some(step) = self.steps.last_mut().filter(|step| step.kind == kind) {
            step.text_excerpt
                .get_or_insert_with(String::new)
                .push_str(delta);
        } else {
            let mut step = observed_step(kind);
            step.text_excerpt = Some(delta.into());
            self.steps.push(step);
        }
    }

    pub fn start_tool(&mut self, id: &str, name: Option<&str>, args: Option<String>) {
        let mut step = observed_step(RuntimeStepKind::Tool);
        step.tool = name.map(str::to_owned);
        step.status = Some(RuntimeToolActivityStatus::Running);
        step.args_excerpt = args;
        self.tools
            .insert(id.into(), (self.steps.len(), Instant::now()));
        self.steps.push(step);
    }

    pub fn finish_tool(
        &mut self,
        id: &str,
        name: Option<&str>,
        status: Option<RuntimeToolActivityStatus>,
        args: Option<String>,
        output: Option<String>,
    ) {
        if let Some((index, started)) = self.tools.remove(id) {
            let step = &mut self.steps[index];
            step.duration_ms = Some(started.elapsed().as_millis() as u64);
            step.status = status;
            step.args_excerpt = args.or_else(|| step.args_excerpt.take());
            step.output_excerpt = output;
        } else {
            let mut step = observed_step(RuntimeStepKind::Tool);
            step.tool = name.map(str::to_owned);
            step.status = status;
            step.args_excerpt = args;
            step.output_excerpt = output;
            self.steps.push(step);
        }
    }

    pub fn finish(self, complete: bool) -> RuntimeTurnTrace {
        RuntimeTurnTrace::new(self.steps, complete && self.tools.is_empty())
    }
}

fn observed_step(kind: RuntimeStepKind) -> RuntimeTurnStep {
    let mut step = RuntimeTurnStep::new(kind);
    step.at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|elapsed| elapsed.as_millis() as u64);
    step.timing_source = Some(RuntimeStepTiming::Observed);
    step
}
