use reqwest::{Response, StatusCode};
use serde::Deserialize;
use std::error::Error as StdError;
use std::time::Duration;

const ERROR_BODY_MAX_BYTES: usize = 4 * 1024;
const ERROR_BODY_READ_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum E2bFailureKind {
    Dns,
    Connect,
    Tls,
    Timeout,
    Io,
    HttpStatus,
    BodyInterrupted,
    Protocol,
    Unknown,
}

impl E2bFailureKind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Dns => "dns",
            Self::Connect => "connect",
            Self::Tls => "tls",
            Self::Timeout => "timeout",
            Self::Io => "io",
            Self::HttpStatus => "http_status",
            Self::BodyInterrupted => "body_interrupted",
            Self::Protocol => "protocol",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct E2bFailure {
    pub(crate) kind: E2bFailureKind,
    pub(crate) message: String,
    pub(crate) retryable: bool,
}

impl E2bFailure {
    pub(crate) fn from_reqwest(context: &str, error: reqwest::Error) -> Self {
        let kind = if error.is_timeout() {
            E2bFailureKind::Timeout
        } else if error.is_connect() {
            connect_failure(&error)
        } else if let Some(http) =
            source_chain(&error).find_map(|cause| cause.downcast_ref::<hyper::Error>())
        {
            hyper_failure(http).0
        } else if source_chain(&error).any(|cause| cause.is::<std::io::Error>()) {
            E2bFailureKind::Io
        } else if error.is_body() || error.is_decode() {
            E2bFailureKind::BodyInterrupted
        } else {
            E2bFailureKind::Unknown
        };
        let retryable = matches!(
            kind,
            E2bFailureKind::Dns
                | E2bFailureKind::Connect
                | E2bFailureKind::Tls
                | E2bFailureKind::Timeout
                | E2bFailureKind::Io
                | E2bFailureKind::BodyInterrupted
                | E2bFailureKind::Unknown
        );
        Self {
            kind,
            message: transport_message(context, &error, kind),
            retryable,
        }
    }

    pub(super) async fn from_response(context: &str, response: Response) -> Self {
        let status = response.status();
        // Accept UUID correlation IDs from the dedicated header only.
        let request_id = response
            .headers()
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .filter(|value| value.len() == 36)
            .and_then(|value| uuid::Uuid::parse_str(value).ok());
        let mut failure = Self::from_status(context, status);
        if status.is_client_error() || status.is_server_error() {
            if let Some(body) =
                tokio::time::timeout(ERROR_BODY_READ_TIMEOUT, read_error_body(response))
                    .await
                    .ok()
                    .flatten()
            {
                if let Some(code) = body.allowed_code() {
                    failure.message.push_str("; code=");
                    failure.message.push_str(code);
                }
                if let Some(message) = body.allowed_message(status) {
                    failure.message.push_str(": ");
                    failure.message.push_str(message);
                }
            }
        }
        if let Some(request_id) = request_id {
            use std::fmt::Write as _;
            let _ = write!(failure.message, "; request_id={request_id}");
        }
        failure
    }

    pub(super) fn from_connect_end(error: &serde_json::Value) -> Self {
        let mut failure = Self::retryable_protocol("e2b process stream ended with an error");
        if let Ok(body) = E2bError::deserialize(error) {
            if let Some(code) = body.allowed_code() {
                failure.message.push_str("; code=");
                failure.message.push_str(code);
            }
        }
        failure
    }

    fn from_status(context: &str, status: StatusCode) -> Self {
        let mut message = format!("{context} failed with HTTP {status}");
        if status.is_redirection() {
            message.push_str(": redirect blocked; check the configured E2B endpoint and proxy");
        }
        Self {
            kind: E2bFailureKind::HttpStatus,
            message,
            retryable: status == StatusCode::TOO_MANY_REQUESTS
                || status == StatusCode::BAD_GATEWAY
                || status == StatusCode::SERVICE_UNAVAILABLE
                || status == StatusCode::GATEWAY_TIMEOUT
                || status.is_server_error(),
        }
    }

    pub(crate) fn protocol(message: impl Into<String>) -> Self {
        Self {
            kind: E2bFailureKind::Protocol,
            message: message.into(),
            retryable: false,
        }
    }

    pub(crate) fn retryable_protocol(message: impl Into<String>) -> Self {
        Self {
            kind: E2bFailureKind::Protocol,
            message: message.into(),
            retryable: true,
        }
    }

    pub(crate) fn body_interrupted(message: impl Into<String>) -> Self {
        Self {
            kind: E2bFailureKind::BodyInterrupted,
            message: message.into(),
            retryable: true,
        }
    }

    pub(crate) fn log(
        &self,
        operation: &'static str,
        sandbox_id: Option<&str>,
        attempt: Option<usize>,
        elapsed_ms: u128,
    ) {
        tracing::warn!(
            operation,
            sandbox_id = sandbox_id.unwrap_or(""),
            attempt = attempt.unwrap_or_default(),
            elapsed_ms,
            failure_kind = self.kind.as_str(),
            retryable = self.retryable,
            error = %self.message,
            "E2B request failed"
        );
    }
}

#[derive(Deserialize)]
struct E2bError {
    code: Option<String>,
    message: Option<String>,
}

impl E2bError {
    fn allowed_code(&self) -> Option<&str> {
        // Connect error codes are fixed protocol identifiers.
        self.code.as_deref().filter(|code| {
            matches!(
                *code,
                "aborted"
                    | "already_exists"
                    | "canceled"
                    | "data_loss"
                    | "deadline_exceeded"
                    | "failed_precondition"
                    | "internal"
                    | "invalid_argument"
                    | "not_found"
                    | "out_of_range"
                    | "permission_denied"
                    | "resource_exhausted"
                    | "unauthenticated"
                    | "unavailable"
                    | "unimplemented"
                    | "unknown"
            )
        })
    }

    fn allowed_message(&self, status: StatusCode) -> Option<&'static str> {
        // Preserve the actionable control-plane lease rejection. Arbitrary
        // response text can contain echoed request credentials or input.
        match (status, self.message.as_deref()) {
            (StatusCode::BAD_REQUEST, Some("Timeout cannot be greater than 1 hours")) => {
                Some("Timeout cannot be greater than the E2B limit")
            }
            _ => None,
        }
    }
}

async fn read_error_body(mut response: Response) -> Option<E2bError> {
    if response
        .content_length()
        .is_some_and(|length| length > ERROR_BODY_MAX_BYTES as u64)
    {
        return None;
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > ERROR_BODY_MAX_BYTES - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).ok()
}

fn connect_failure(error: &reqwest::Error) -> E2bFailureKind {
    // The resolver and TLS connector wrappers are private library types.
    let sources: Vec<_> = source_chain(error).collect();
    if sources.iter().any(|cause| cause.to_string() == "dns error") {
        return E2bFailureKind::Dns;
    }
    if sources.iter().any(|cause| {
        let text = cause.to_string().to_ascii_lowercase();
        text.contains("tls") || text.contains("certificate") || text.contains("handshake")
    }) {
        return E2bFailureKind::Tls;
    }
    E2bFailureKind::Connect
}

fn hyper_failure(error: &hyper::Error) -> (E2bFailureKind, &'static str) {
    use E2bFailureKind::*;
    if error.is_timeout() {
        (Timeout, "HTTP deadline elapsed")
    } else if error.is_parse() {
        (Protocol, "invalid HTTP response")
    } else if error.is_incomplete_message() {
        (
            BodyInterrupted,
            "connection closed before message completed",
        )
    } else if error.is_closed() || error.is_canceled() {
        (BodyInterrupted, "HTTP channel closed")
    } else if error.is_shutdown() || source_chain(error).any(|cause| cause.is::<std::io::Error>()) {
        (Io, "HTTP I/O failed")
    } else if error.is_body_write_aborted() || error.is_user() {
        (BodyInterrupted, "HTTP body transfer aborted")
    } else {
        // Hyper also wraps connection protocol failures without a parse flag,
        // including HTTP/2 errors when that transport is enabled.
        (Protocol, "HTTP protocol error")
    }
}

fn transport_message(context: &str, error: &reqwest::Error, kind: E2bFailureKind) -> String {
    let phase = if error.is_builder() {
        "request setup"
    } else if error.is_redirect() {
        "redirect"
    } else if error.is_body() {
        "body transfer"
    } else if error.is_decode() {
        "response decoding"
    } else if error.is_connect() {
        "connection"
    } else {
        "request"
    };
    let mut message = format!("{context}: {phase} failed ({})", kind.as_str());
    for cause in source_chain(error) {
        // Sources can embed URLs, proxy credentials or input bytes. Project
        // typed causes and fixed library messages, never their arbitrary text.
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            use std::fmt::Write as _;
            let _ = write!(message, " <- I/O error: {}", io.kind());
            if let Some(errno) = io.raw_os_error() {
                let _ = write!(message, " (os error {errno})");
            }
        } else if let Some(reason) = safe_source(cause) {
            message.push_str(" <- ");
            message.push_str(reason);
        }
    }
    message
}

fn safe_source(cause: &(dyn StdError + 'static)) -> Option<&'static str> {
    if let Some(error) = cause.downcast_ref::<hyper::Error>() {
        return Some(hyper_failure(error).1);
    }
    match cause.to_string().as_str() {
        "client error (Connect)" => Some("HTTP connection failed"),
        "client error (SendRequest)" => Some("HTTP request failed"),
        "tcp connect error" => Some("TCP connection failed"),
        "dns error" => Some("DNS lookup failed"),
        "operation timed out" => Some("transport deadline elapsed"),
        "URL scheme is not allowed" => Some("unsupported URL scheme"),
        _ => None,
    }
}

fn next_source<'a>(cause: &'a (dyn StdError + 'static)) -> Option<&'a (dyn StdError + 'static)> {
    cause
        .downcast_ref::<std::io::Error>()
        .and_then(std::io::Error::get_ref)
        .map(|inner| inner as &(dyn StdError + 'static))
        .or_else(|| cause.source())
}

fn source_chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> + 'a {
    std::iter::successors(error.source(), |cause| next_source(*cause))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io, sync::Arc, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpSocket},
    };

    #[tokio::test]
    async fn transport_failure_omits_the_request_url() {
        let error = reqwest::Client::new()
            .get("unsupported://service.example.invalid/?private-key=test")
            .send()
            .await
            .unwrap_err();
        assert!(error.url().is_some());
        let failure = E2bFailure::from_reqwest("e2b request", error);
        assert!(failure.message.starts_with("e2b request:"));
        assert!(!format!("{failure:?}").contains("service.example.invalid"));
        assert!(!format!("{failure:?}").contains("private-key"));
    }

    #[tokio::test]
    async fn projects_dns_and_connect_errors_without_resolver_details() {
        const HOST: &str = "private-resolver-host.invalid";
        const SECRET: &str = "resolver-secret";
        struct FailingResolver;
        impl reqwest::dns::Resolve for FailingResolver {
            fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
                Box::pin(async move {
                    Err(io::Error::other(format!(
                        "failed to resolve {} with {SECRET}",
                        name.as_str()
                    ))
                    .into())
                })
            }
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .dns_resolver(Arc::new(FailingResolver))
            .build()
            .unwrap();
        let error = client
            .get(format!("http://{HOST}"))
            .send()
            .await
            .unwrap_err();
        assert!(source_chain(&error).any(|cause| {
            let text = cause.to_string();
            text.contains(HOST) && text.contains(SECRET)
        }));
        let failure = E2bFailure::from_reqwest("request", error);
        assert_eq!(failure.kind, E2bFailureKind::Dns);
        assert!(failure.message.contains("DNS lookup failed"));
        assert!(!failure.message.contains(HOST) && !failure.message.contains(SECRET));

        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let error = client
            .get(format!("http://{}", socket.local_addr().unwrap()))
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .unwrap_err();
        let failure = E2bFailure::from_reqwest("request", error);
        assert_eq!(failure.kind, E2bFailureKind::Connect);
        assert!(failure.message.contains("I/O error: connection refused"));
    }

    #[tokio::test]
    async fn projects_deadline_protocol_and_io_failures() {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for (response, expected, detail) in [
            (None, E2bFailureKind::Timeout, "transport deadline elapsed"),
            (
                Some("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"),
                E2bFailureKind::Protocol,
                "invalid HTTP response",
            ),
            (
                Some("HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nshort"),
                E2bFailureKind::Io,
                "I/O error: unexpected end of file",
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                if let Some(response) = response {
                    socket.write_all(response.as_bytes()).await.unwrap();
                } else {
                    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
                }
            });
            let timeout = if response.is_none() {
                Duration::from_millis(200)
            } else {
                Duration::from_secs(2)
            };
            let error = match client.get(&url).timeout(timeout).send().await {
                Ok(response) => response.bytes().await.unwrap_err(),
                Err(error) => error,
            };
            let failure = E2bFailure::from_reqwest("request", error);
            assert_eq!(failure.kind, expected, "{failure:?}");
            assert!(failure.message.contains(detail), "{failure:?}");
            assert!(!failure.message.contains(&url), "{failure:?}");
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn http_error_projects_only_allowed_fields_from_bounded_responses() {
        const REQUEST_ID: &str = "a32da857-b035-4ec6-bce7-828d99907b30";
        const SECRET: &str = "synthetic-credential";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let oversized = format!(
                r#"{{"code":"permission_denied","padding":"{}"}}"#,
                "x".repeat(ERROR_BODY_MAX_BYTES)
            );
            for (id, body) in [
                (
                    REQUEST_ID,
                    r#"{"code":"permission_denied","message":"synthetic-credential","details":[{"authorization":"synthetic-credential"}]}"#,
                ),
                (
                    SECRET,
                    r#"{"code":"synthetic-credential","message":"synthetic-credential"}"#,
                ),
                (REQUEST_ID, "<html>synthetic-credential</html>"),
                (REQUEST_ID, oversized.as_str()),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert_ne!(socket.read(&mut [0; 1024]).await.unwrap(), 0);
                let response = format!(
                    "HTTP/1.1 403 Forbidden\r\nx-request-id: {id}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = super::super::http::new_e2b_http_client().unwrap();
        for (expected_id, expected_code) in [
            (Some(REQUEST_ID), Some("permission_denied")),
            (None, None),
            (Some(REQUEST_ID), None),
            (Some(REQUEST_ID), None),
        ] {
            let response = client
                .get(&url)
                .timeout(Duration::from_secs(2))
                .send()
                .await
                .unwrap();
            let failure = E2bFailure::from_response("envd request", response).await;
            let mut expected = "envd request failed with HTTP 403 Forbidden".to_string();
            if let Some(code) = expected_code {
                expected.push_str(&format!("; code={code}"));
            }
            if let Some(id) = expected_id {
                expected.push_str(&format!("; request_id={id}"));
            }
            assert_eq!(failure.message, expected);
        }
        server.await.unwrap();
    }

    #[test]
    fn retryable_statuses_are_classified() {
        assert!(E2bFailure::from_status("create", StatusCode::TOO_MANY_REQUESTS).retryable);
        assert!(E2bFailure::from_status("create", StatusCode::BAD_GATEWAY).retryable);
        assert!(!E2bFailure::from_status("create", StatusCode::UNAUTHORIZED).retryable);
    }
}
