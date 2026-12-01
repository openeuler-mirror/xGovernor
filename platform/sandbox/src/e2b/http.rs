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
) -> Result<Response, reqwest::Error> {
    let (client, request) = request.build_split();
    let request = request?;
    let replay = request.try_clone();
    let started = Instant::now();
    let error = match client.execute(request).await {
        Ok(response) => return Ok(response),
        Err(error) => error,
    };
    let Some(mut replay) = replay else {
        return Err(error);
    };
    if error.url() != Some(replay.url()) || !closed_before_response(&error) {
        return Err(error);
    }
    if let Some(timeout) = replay.timeout() {
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(error);
        }
        *replay.timeout_mut() = Some(remaining);
    }
    let fresh = http_client_builder().pool_max_idle_per_host(0).build()?;
    tracing::warn!(
        operation,
        attempt = 2,
        "E2B connection closed before a complete response; replaying request"
    );
    fresh.execute(replay).await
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
        let location = format!(
            "http://{}/private-target?token=synthetic-location-secret",
            destination.local_addr().unwrap()
        );
        let server = tokio::spawn(async move {
            for (status, start_line) in [
                ("307 Temporary Redirect", "POST /sandboxes HTTP/1.1\r\n"),
                ("308 Permanent Redirect", "GET /files HTTP/1.1\r\n"),
            ] {
                let (socket, _) = origin.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                read_request(&mut socket, start_line).await;
                socket
                    .get_mut()
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nLocation: {location}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{location}",
                            location.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
        });
        let client = new_e2b_http_client().unwrap();
        let control_response = client
            .post(format!("{origin_url}/sandboxes"))
            .header("X-API-Key", "test-control-key")
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .unwrap();
        let envd_response = send_replayable(
            client
                .get(format!("{origin_url}/files"))
                .header("X-Access-Token", "test-envd-token")
                .timeout(Duration::from_secs(2)),
            "read_file",
        )
        .await
        .unwrap();
        for (response, expected_status) in [(control_response, 307), (envd_response, 308)] {
            assert_eq!(response.status(), expected_status);
            let failure = E2bFailure::from_response("E2B request", response).await;
            assert!(failure.message.contains(&format!("HTTP {expected_status}")));
            assert!(failure
                .message
                .contains("check the configured E2B endpoint"));
            assert!(!failure.message.contains("private-target"));
            assert!(!failure.message.contains("synthetic-location-secret"));
            assert!(!failure.retryable);
        }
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
        let (idle_closed, closed) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let ok = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
            let mut first = BufReader::new(listener.accept().await.unwrap().0);
            read_request(&mut first, "GET /warm HTTP/1.1\r\n").await;
            first.get_mut().write_all(ok).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(first);
            idle_closed.send(()).unwrap();

            let mut next = BufReader::new(listener.accept().await.unwrap().0);
            read_request(&mut next, "GET /read HTTP/1.1\r\n").await;
            next.get_mut().write_all(ok).await.unwrap();
            read_request(&mut next, "GET /partial HTTP/1.1\r\n").await;
            next.get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\n")
                .await
                .unwrap();
            drop(next);

            let mut partial_retry = BufReader::new(listener.accept().await.unwrap().0);
            read_request(&mut partial_retry, "GET /partial HTTP/1.1\r\n").await;
            partial_retry.get_mut().write_all(ok).await.unwrap();

            let mut empty = BufReader::new(listener.accept().await.unwrap().0);
            read_request(&mut empty, "GET /empty HTTP/1.1\r\n").await;
            drop(empty);
            let mut empty_retry = BufReader::new(listener.accept().await.unwrap().0);
            read_request(&mut empty_retry, "GET /empty HTTP/1.1\r\n").await;
            empty_retry.get_mut().write_all(ok).await.unwrap();

            let mut upload = BufReader::new(listener.accept().await.unwrap().0);
            read_request(&mut upload, "POST /files HTTP/1.1\r\n").await;
            drop(upload);
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );

            // Close both TLS setups. No HTTP request has started on either socket.
            for _ in 0..2 {
                let (mut connection, _) = listener.accept().await.unwrap();
                assert_eq!(connection.read_u8().await.unwrap(), 22);
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
        });

        let client = new_e2b_http_client().unwrap();
        let deadline = Duration::from_secs(3);
        let get = |path| {
            client
                .get(format!("http://{addr}/{path}"))
                .timeout(deadline)
        };
        assert!(send_replayable(get("warm"), "test_warm")
            .await
            .unwrap()
            .status()
            .is_success());
        closed.await.unwrap();
        assert!(send_replayable(get("read"), "test_read")
            .await
            .unwrap()
            .status()
            .is_success());
        assert!(send_replayable(get("partial"), "test_partial")
            .await
            .unwrap()
            .status()
            .is_success());
        assert!(send_replayable(get("empty"), "test_empty")
            .await
            .unwrap()
            .status()
            .is_success());
        let upload_error = client
            .post(format!("http://{addr}/files"))
            .timeout(deadline)
            .body("write")
            .send()
            .await
            .unwrap_err();
        assert!(closed_before_response(&upload_error), "{upload_error:?}");

        // Wait for the server's no-replay window for the POST before starting TLS.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let tls = client.get(format!("https://{addr}/read")).timeout(deadline);
        let error = send_replayable(tls, "test_setup").await.unwrap_err();
        assert!(
            error.is_connect() && closed_before_response(&error),
            "{error:?}"
        );
        tokio::time::timeout(deadline, server)
            .await
            .unwrap()
            .unwrap();
    }
}
