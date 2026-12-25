use crate::schema::{Error, PromptResponse, StopReason};
use platform_contracts_agent::{RuntimeTurnOutcome, RuntimeUsage};
use serde_json::{json, Value};

/// Optional usage must not invalidate an otherwise valid prompt response.
pub fn decode_prompt(mut value: Value) -> Result<PromptResponse, crate::Error> {
    let usage = value.as_object_mut().and_then(|v| v.remove("usage"));
    let mut response: PromptResponse = crate::decode(value)?;
    response.usage = usage.and_then(|usage| serde_json::from_value(usage).ok());
    Ok(response)
}

pub fn prompt_outcome(
    reply: &PromptResponse,
    cancelled: bool,
    rejected: bool,
) -> Result<RuntimeTurnOutcome, &'static str> {
    use RuntimeTurnOutcome::*;
    match reply.stop_reason {
        _ if cancelled => Ok(Cancelled),
        StopReason::EndTurn | StopReason::Cancelled if rejected => Ok(PolicyRejected),
        StopReason::EndTurn => Ok(Complete),
        StopReason::Cancelled => Ok(Cancelled),
        StopReason::MaxTokens => Ok(ModelOutputLimit),
        StopReason::MaxTurnRequests => Ok(MaxTurns),
        StopReason::Refusal => Err("model_refusal"),
        _ => Err("unexpected_acp_stop_reason"),
    }
}

#[derive(Clone, Copy, Default)]
pub struct TurnUsage {
    input: Option<u64>,
    output: Option<u64>,
    total: Option<u64>,
    pub complete: bool,
}

impl TurnUsage {
    /// Partial counts give a lower bound even when the reported total disagrees.
    pub fn new(
        input: Option<u64>,
        output: Option<u64>,
        total: Option<u64>,
        complete: bool,
    ) -> Self {
        let sum = input
            .unwrap_or_default()
            .checked_add(output.unwrap_or_default());
        let lower = sum.unwrap_or(u64::MAX);
        // ACP totals can also include cache reads, writes and reasoning tokens.
        let consistent = total.is_none_or(|n| n >= lower);
        Self {
            input,
            output,
            total: total.or(input).or(output).map(|n| n.max(lower)),
            complete: complete && consistent && sum.is_some(),
        }
    }

    pub fn from_prompt(reply: &PromptResponse, extension: Option<&str>) -> Self {
        if let Some(report) = &reply.usage {
            return Self::new(
                Some(report.input_tokens),
                Some(report.output_tokens),
                Some(report.total_tokens),
                true,
            );
        }
        Self::report(extension.and_then(|key| reply.meta.as_ref()?.get(key)))
    }

    pub fn from_error(error: &Error) -> Self {
        Self::report(error.data.as_ref().and_then(|data| data.get("usage")))
    }

    fn report(report: Option<&Value>) -> Self {
        let Some(report) = report.filter(|r| r["version"] == 1) else {
            return Self::default();
        };
        let input = report["inputTokens"].as_u64();
        let output = report["outputTokens"].as_u64();
        Self::new(
            input,
            output,
            report["totalTokens"].as_u64(),
            report["status"] == "complete" && input.is_some() && output.is_some(),
        )
    }

    pub fn counts(self) -> RuntimeUsage {
        let input = self.input.unwrap_or_default();
        let output = self.output.unwrap_or_default();
        RuntimeUsage {
            input_tokens: input,
            output_tokens: output,
            total_tokens: self.total.unwrap_or_default(),
        }
    }

    pub fn status(self) -> &'static str {
        match (self.complete, self.input, self.output) {
            (true, ..) => "complete",
            (_, None, None) if self.total.is_none() => "unavailable",
            _ => "partial",
        }
    }

    pub fn observed(self) -> Value {
        json!({"input_tokens":self.input,"output_tokens":self.output})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_and_output_are_a_lower_bound_on_total_usage() {
        for (reported, expected, complete) in [(5, 12, false), (15, 15, true)] {
            let reply = decode_prompt(json!({"stopReason":"end_turn","usage":{
                "inputTokens":7, "outputTokens":5, "totalTokens":reported,
                "cachedReadTokens":1, "cachedWriteTokens":1, "thoughtTokens":1
            }}))
            .unwrap();
            let usage = TurnUsage::from_prompt(&reply, None);
            assert_eq!(usage.counts().total_tokens, expected);
            assert_eq!(usage.complete, complete);
        }
        let overflow = TurnUsage::new(Some(u64::MAX), Some(1), Some(u64::MAX), true);
        assert_eq!(overflow.counts().total_tokens, u64::MAX);
        assert!(!overflow.complete);
    }

    #[test]
    fn partial_usage_keeps_known_tokens_as_a_lower_bound() {
        let reply = decode_prompt(json!({"stopReason":"end_turn","usage":{},
            "_meta":{"usage":{"version":1,"status":"partial","inputTokens":7}}}))
        .unwrap();
        let usage = TurnUsage::from_prompt(&reply, Some("usage"));
        assert_eq!(usage.counts().total_tokens, 7);
        assert_eq!(usage.observed()["input_tokens"], 7);
        assert!(!usage.complete);
    }

    #[test]
    fn refusal_after_normal_cleanup_is_a_model_refusal() {
        let reply = PromptResponse::new(StopReason::Refusal);
        assert_eq!(prompt_outcome(&reply, false, false), Err("model_refusal"));
    }
}
