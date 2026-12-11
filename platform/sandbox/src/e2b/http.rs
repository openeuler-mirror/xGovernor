use super::error::E2bFailure;
use platform_contracts_sandbox::ProviderControlError;
use reqwest::{Client, ClientBuilder, RequestBuilder, Response};
use std::error::Error;
use std::io::ErrorKind;
use std::time::{Duration, Instant};

fn http_client_builder() -> ClientBuilder {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        // Retire idle sockets well before a common load balancer's 60s timeout.
        .pool_idle_timeout(Duration::from_secs(30))
        // Both the control API and envd use custom credential headers.
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

pub(super) fn new_e2b_http_client() -> Result<Client, ProviderControlError> {
    platform_deployment::limits::retry_count()
        .map_err(|message| ProviderControlError::InvalidRequest { message })?;
    http_client_builder()
        .build()
        .map_err(|error| ProviderControlError::Transport {
            message: E2bFailure::from_reqwest("failed to build e2b HTTP client", error).message,
        })
}

/// Send a request the caller has established can be replayed safely.
pub(super) async fn send_replayable(
    request: RequestBuilder,
    operation: &'static str,
    context: &str,
) -> Result<Response, E2bFailure> {
    let retries = platform_deployment::limits::retry_count().map_err(E2bFailure::protocol)?;
    send_with_retries(request, operation, retries)
        .await
        .map_err(|error| E2bFailure::from_reqwest(context, error))
}

async fn send_with_retries(
    request: RequestBuilder,
    operation: &'static str,
    retries: u32,
) -> Result<Response, reqwest::Error> {
    let (client, request) = request.build_split();
    let request = request?;
    let started = Instant::now();
    let timeout = request.timeout().copied();
    let Some(mut current) = request.try_clone() else {
        return client.execute(request).await;
    };
    let mut attempt = 0;
    let mut result = client.execute(request).await;
    if result.is_ok() || retries == 0 {
        return result;
    }
    let fresh = http_client_builder().pool_max_idle_per_host(0).build()?;
    while let Err(error) = result {
        if attempt >= retries
            || error.url() != Some(current.url())
            || !closed_before_response(&error)
        {
            return Err(error);
        }
        if let Some(timeout) = timeout {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(error);
            }
            *current.timeout_mut() = Some(remaining);
        }
        attempt += 1;
        tracing::warn!(
            operation,
            attempt = u64::from(attempt) + 1,
            "E2B connection closed before a complete response; replaying request"
        );
        result = fresh
            .execute(current.try_clone().expect("replayable request"))
            .await;
    }
    result
}

fn closed_before_response(error: &reqwest::Error) -> bool {
    if error.is_timeout() {
        return false;
    }
    let connecting = error.is_connect();
    let mut source = error.source();
    while let Some(cause) = source {
        // Hyper uses this error for EOF before the response head is complete.
        // The caller has already established that replay is safe.
        if cause
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_incomplete_message)
        {
            return true;
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            if connecting
                && matches!(
                    io.kind(),
                    ErrorKind::ConnectionAborted
                        | ErrorKind::ConnectionReset
                        | ErrorKind::BrokenPipe
                        | ErrorKind::UnexpectedEof
                )
            {
                return true;
            }
            // The TLS connector can wrap the socket error in another io::Error.
            source = io.get_ref().map(|inner| inner as &(dyn Error + 'static));
        } else {
            source = cause.source();
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};

    async fn read_request(socket: &mut BufReader<TcpStream>, start_line: &str) {
        let mut line = String::new();
        socket.read_line(&mut line).await.unwrap();
        assert_eq!(line, start_line);
        let mut length = 0;
        loop {
            line.clear();
            assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        socket.read_exact(&mut vec![0; length]).await.unwrap();
    }

    #[tokio::test]
    async fn credentialed_requests_do_not_follow_cross_origin_redirects() {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_url = format!("http://{}", origin.local_addr().unwrap());
        let destination_url = format!("http://{}/files", destination.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = origin.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            read_request(&mut socket, "POST /sandboxes HTTP/1.1\r\n").await;
            let response = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: {destination_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
            socket
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        });
        let response = new_e2b_http_client()
            .unwrap()
            .post(format!("{origin_url}/sandboxes"))
            .header("X-API-Key", "test-control-key")
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::TEMPORARY_REDIRECT);
        server.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), destination.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn idle_close_and_transport_replay_boundaries() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut upload = BufReader::new(listener.accept().await.unwrap().0);
            read_request(&mut upload, "POST /files HTTP/1.1\r\n").await;
            drop(upload);
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
        });
        let outcome = new_e2b_http_client()
            .unwrap()
            .post(format!("http://{addr}/files"))
            .timeout(Duration::from_secs(2))
            .body("write")
            .send()
            .await;
        assert!(outcome.is_err());
        server.await.unwrap();
    }
}
