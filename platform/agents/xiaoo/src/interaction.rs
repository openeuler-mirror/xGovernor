use crate::*;
use tokio::sync::oneshot;

#[derive(Clone)]
pub(crate) struct Form {
    enabled: bool,
    pending: Arc<SyncMutex<Option<Pending>>>,
}

struct Pending {
    interaction_id: String,
    reply: oneshot::Sender<Value>,
}

impl Form {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            pending: Arc::default(),
        }
    }

    pub fn issue(
        &self,
        sequence: u64,
        request: &RuntimeTurnRequest,
        params: &Value,
    ) -> Option<(RuntimeEvent, oneshot::Receiver<Value>)> {
        let schema = &params["requestedSchema"];
        let prompt = params["message"].as_str()?;
        if !self.enabled || params["mode"] != "form" || schema["type"] != "object" {
            return None;
        }
        let mut pending = self.pending.lock().expect("form lock poisoned");
        if pending.is_some() {
            return None;
        }
        let interaction_id = format!("xiaoo:{}:{sequence}", request.turn_id);
        let (reply, receiver) = oneshot::channel();
        *pending = Some(Pending {
            interaction_id: interaction_id.clone(),
            reply,
        });
        Some((
            RuntimeEvent::InteractionRequested {
                interaction_id,
                interaction_kind: "form".into(),
                prompt: prompt.into(),
                options: Vec::new(),
                ext: [(EXT_NAMESPACE.into(), json!({"form": schema}))].into(),
            },
            receiver,
        ))
    }

    pub fn answer(
        &self,
        request: RuntimeInteractionRequest,
        credentials: &Credentials,
    ) -> Result<(), RuntimeError> {
        let answer = match request.answer {
            RuntimeInteractionAnswer::Data(value)
                if value.is_object()
                    && value.to_string().len() <= 32 * 1024
                    && !model::protected(&value, credentials) =>
            {
                json!({"action":"accept","content":value})
            }
            RuntimeInteractionAnswer::Cancelled => json!({"action":"decline"}),
            _ => return Err(invalid("xiaoO requires a non-secret form object or decline").into()),
        };
        let mut pending = self.pending.lock().expect("form lock poisoned");
        if pending
            .as_ref()
            .is_none_or(|form| form.interaction_id != request.interaction_id)
        {
            return Err(invalid("unknown xiaoO interaction").into());
        }
        pending
            .take()
            .expect("checked pending form")
            .reply
            .send(answer)
            .map_err(|_| invalid("xiaoO interaction is no longer pending").into())
    }

    pub fn clear(&self) {
        self.pending.lock().expect("form lock poisoned").take();
    }
}
