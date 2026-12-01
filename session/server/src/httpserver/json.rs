use axum::extract::{rejection::JsonRejection, FromRequest, Request};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
pub(super) use orchestration_mcp::UniqueJson;
use serde::de::DeserializeOwned;
use serde_json::Value;
use session_contract::SessionWireError;

use super::response::session_error;

pub(super) fn invalid_fields() -> SessionWireError {
    SessionWireError::InvalidRequest {
        message: "Invalid session request fields.".into(),
    }
}

pub(super) fn decode<T: DeserializeOwned>(value: Value) -> Result<T, SessionWireError> {
    serde_json::from_value(value).map_err(|_| invalid_fields())
}

pub(super) struct SessionJson<T>(pub T);

#[async_trait::async_trait]
impl<S, T> FromRequest<S> for SessionJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = Response;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let Json(UniqueJson(value)) = Json::from_request(request, state)
            .await
            .map_err(reject_json)?;
        decode(value).map(Self).map_err(session_error)
    }
}

fn reject_json(rejection: JsonRejection) -> Response {
    let error = invalid_fields();
    if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return (StatusCode::PAYLOAD_TOO_LARGE, Json(error)).into_response();
    }
    session_error(error)
}
