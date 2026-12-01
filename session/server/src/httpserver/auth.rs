use axum::{
    extract::State,
    http::{header::AUTHORIZATION, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use session_core::SecurityContext;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// A required service credential. It is never accepted from request payloads.
#[derive(Clone)]
pub struct ServiceToken([u8; 32]);

impl ServiceToken {
    pub fn new(token: String) -> Result<Self, &'static str> {
        if token.is_empty() || token.chars().any(char::is_whitespace) {
            return Err("service token must be nonempty and contain no whitespace");
        }
        Ok(Self(Sha256::digest(token.as_bytes()).into()))
    }

    fn matches(&self, supplied: &str) -> bool {
        let digest: [u8; 32] = Sha256::digest(supplied.as_bytes()).into();
        bool::from(self.0.ct_eq(&digest))
    }
}

pub fn security_layer<S>(router: axum::Router<S>, token: ServiceToken) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.route_layer(middleware::from_fn_with_state(token, authenticate))
}

async fn authenticate(
    State(token): State<ServiceToken>,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let supplied = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    let mut parts = supplied.unwrap_or_default().split_whitespace();
    let valid = parts
        .next()
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer"))
        && parts.next().is_some_and(|value| token.matches(value))
        && parts.next().is_none();
    if !valid {
        return (StatusCode::UNAUTHORIZED, "missing or invalid bearer token").into_response();
    }
    request
        .extensions_mut()
        .insert(SecurityContext::new("service"));
    next.run(request).await
}
