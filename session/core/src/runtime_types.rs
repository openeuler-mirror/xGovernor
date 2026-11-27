use crate::ResolvedLlm;
use platform_contracts_agent as agent;
use session_contract as wire;

pub(crate) fn runtime_llm_override(
    request: &wire::LlmOverrideRequest,
) -> agent::LlmOverrideRequest {
    agent::LlmOverrideRequest {
        provider: request.provider.clone(),
        model: request.model.clone(),
        api_base: request.api_base.clone(),
        api: request.api.map(|api| match api {
            wire::LlmApi::OpenaiCompletions => agent::LlmApi::OpenaiCompletions,
            wire::LlmApi::OpenaiResponses => agent::LlmApi::OpenaiResponses,
            wire::LlmApi::AnthropicMessages => agent::LlmApi::AnthropicMessages,
        }),
        capabilities: request
            .capabilities
            .as_ref()
            .map(|caps| agent::LlmCapabilities {
                reasoning: caps.reasoning,
                input: caps.input.as_ref().map(|input| {
                    input
                        .iter()
                        .map(|kind| match kind {
                            wire::LlmInput::Text => agent::LlmInput::Text,
                            wire::LlmInput::Image => agent::LlmInput::Image,
                        })
                        .collect()
                }),
                context_window: caps.context_window,
                max_tokens: caps.max_tokens,
            }),
        api_key_env: request.api_key_env.clone(),
        api_key: request.api_key.clone(),
    }
}

impl From<agent::ResolvedLlmDescriptor> for ResolvedLlm {
    fn from(value: agent::ResolvedLlmDescriptor) -> Self {
        Self {
            provider: value.provider,
            model: value.model,
            api_base: value.api_base,
            api: value.api.map(|api| match api {
                agent::LlmApi::OpenaiCompletions => wire::LlmApi::OpenaiCompletions,
                agent::LlmApi::OpenaiResponses => wire::LlmApi::OpenaiResponses,
                agent::LlmApi::AnthropicMessages => wire::LlmApi::AnthropicMessages,
            }),
            capabilities: value.capabilities.map(|caps| wire::LlmCapabilities {
                reasoning: caps.reasoning,
                input: caps.input.map(|input| {
                    input
                        .into_iter()
                        .map(|kind| match kind {
                            agent::LlmInput::Text => wire::LlmInput::Text,
                            agent::LlmInput::Image => wire::LlmInput::Image,
                        })
                        .collect()
                }),
                context_window: caps.context_window,
                max_tokens: caps.max_tokens,
            }),
            credential_source: value.credential_source,
        }
    }
}

pub(crate) fn runtime_answer(
    answer: wire::SessionInteractionAnswer,
) -> agent::RuntimeInteractionAnswer {
    use agent::RuntimeInteractionAnswer as A;
    use wire::SessionInteractionAnswer as W;
    match answer {
        W::Text(text) => A::Text(agent::RuntimeInteractionTextAnswer {
            value: text.value,
            display_value: text.display_value,
        }),
        W::Selection(values) => A::Selection(values),
        W::Confirm(value) => A::Confirm(value),
        W::Data(value) => A::Data(value),
        W::Cancelled => A::Cancelled,
    }
}

fn session_usage(usage: agent::RuntimeUsage) -> wire::SessionUsageReport {
    wire::SessionUsage {
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
        total_tokens: usage.total_tokens,
    }
    .into()
}

pub(crate) fn project_runtime_event(
    runtime_id: &str,
    turn_id: &str,
    event: agent::RuntimeEvent,
) -> wire::SessionEvent {
    match event {
        agent::RuntimeEvent::OutputDelta {
            stream_id,
            sequence,
            delta,
        } => wire::SessionEvent::OutputDelta {
            runtime_id: runtime_id.into(),
            turn_id: turn_id.into(),
            stream_id,
            sequence,
            delta,
        },
        agent::RuntimeEvent::ToolActivity {
            activity_id,
            phase,
            name,
            status,
            summary,
            ext,
        } => wire::SessionEvent::ToolActivity {
            runtime_id: runtime_id.into(),
            turn_id: turn_id.into(),
            activity_id,
            phase: match phase {
                agent::RuntimeToolActivityPhase::Begin => wire::SessionToolActivityPhase::Begin,
                agent::RuntimeToolActivityPhase::End => wire::SessionToolActivityPhase::End,
            },
            name,
            status: match status {
                agent::RuntimeToolActivityStatus::Running => {
                    wire::SessionToolActivityStatus::Running
                }
                agent::RuntimeToolActivityStatus::Succeeded => {
                    wire::SessionToolActivityStatus::Succeeded
                }
                agent::RuntimeToolActivityStatus::Failed => wire::SessionToolActivityStatus::Failed,
                agent::RuntimeToolActivityStatus::Denied => wire::SessionToolActivityStatus::Denied,
                agent::RuntimeToolActivityStatus::Cancelled => {
                    wire::SessionToolActivityStatus::Cancelled
                }
            },
            summary,
            ext,
        },
        agent::RuntimeEvent::InteractionRequested {
            interaction_id,
            interaction_kind,
            prompt,
            options,
            ext,
        } => wire::SessionEvent::InteractionRequested {
            runtime_id: runtime_id.into(),
            turn_id: turn_id.into(),
            interaction_id,
            interaction_kind,
            prompt,
            sensitive: false,
            options: options
                .into_iter()
                .map(|option| wire::SessionInteractionOption {
                    id: option.id,
                    label: option.label,
                    description: option.description,
                    value: option.value,
                })
                .collect(),
            ext,
        },
        agent::RuntimeEvent::Completed { outcome, usage } => wire::SessionEvent::TurnCompleted {
            runtime_id: runtime_id.into(),
            turn_id: turn_id.into(),
            outcome: match outcome {
                agent::RuntimeTurnOutcome::Complete => wire::SessionTurnOutcome::Complete,
                agent::RuntimeTurnOutcome::MaxTurns => wire::SessionTurnOutcome::MaxTurns,
                agent::RuntimeTurnOutcome::BudgetExhausted => {
                    wire::SessionTurnOutcome::BudgetExhausted
                }
                agent::RuntimeTurnOutcome::Cancelled => wire::SessionTurnOutcome::Cancelled,
            },
            usage: session_usage(usage),
        },
        agent::RuntimeEvent::Failed { error, .. }
            if error.code == "cancelled" && error.details["usage_complete"] == false =>
        {
            wire::SessionEvent::TurnCompleted {
                runtime_id: runtime_id.into(),
                turn_id: turn_id.into(),
                outcome: wire::SessionTurnOutcome::Cancelled,
                usage: wire::SessionUsageReport::Unknown,
            }
        }
        agent::RuntimeEvent::Failed { error, usage } => wire::SessionEvent::TurnFailed {
            runtime_id: runtime_id.into(),
            turn_id: turn_id.into(),
            usage: if error.details["usage_complete"] == false {
                wire::SessionUsageReport::Unknown
            } else {
                session_usage(usage)
            },
            error: wire::SessionTurnFailure {
                code: error.code,
                message: error.message,
                retryable: error.retryable,
                details: error.details,
            },
        },
        agent::RuntimeEvent::Extension { namespace, payload } => wire::SessionEvent::Extension {
            runtime_id: runtime_id.into(),
            turn_id: Some(turn_id.into()),
            namespace,
            payload,
        },
        agent::RuntimeEvent::Unknown => wire::SessionEvent::Extension {
            runtime_id: runtime_id.into(),
            turn_id: Some(turn_id.into()),
            namespace: "runtime.unknown".into(),
            payload: serde_json::Value::Null,
        },
    }
}
