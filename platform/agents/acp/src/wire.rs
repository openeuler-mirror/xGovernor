use crate::{schema, Error};
use platform_agent_support::{
    process::{ControlledChild, ProcessGroup},
    process_group::process_group_exists,
    redact::StreamingRedactor,
};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    future::{poll_fn, Future},
    process::Stdio,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStderr, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::timeout,
};

pub(crate) struct Process {
    child: tokio::sync::Mutex<ControlledChild>,
    pub(crate) pgid: i32,
    confirmed: std::sync::OnceLock<()>,
}

impl Process {
    pub async fn terminate(&self) -> bool {
        let mut child = self.child.lock().await;
        if self.confirmed.get().is_some() {
            return true;
        }
        // reap_group clears its pgid on the first signal. After the leader
        // is reaped the number can be reused, so only probe the original group.
        #[cfg(unix)]
        if child.pgid() == 0 && child.id().is_some() {
            platform_agent_support::process_group::send_sigkill_to_group(self.pgid);
        }
        if !child.reap_group().await || process_group_exists(self.pgid) {
            return false;
        }
        self.confirmed.set(()).is_ok()
    }

    async fn wait(&self) {
        // Child::wait is cancel-safe. Never retain its guard across a pending
        // read, even if the caller stops polling the entire RPC.
        poll_fn(|cx| {
            let Ok(mut child) = self.child.try_lock() else {
                return Poll::Ready(()); // termination owns the child
            };
            let status = std::pin::pin!(child.wait()).poll(cx);
            status.map(drop)
        })
        .await
    }
}

/// A single ACP connection. Drive one request at a time through this transport.
pub struct Wire {
    pub(crate) process: Arc<Process>,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr: Option<Stderr>,
    partial: Vec<u8>,
    incoming: VecDeque<Result<Value, Error>>,
    stdout_ended: bool,
    pending: Option<u64>,
    next_id: u64,
    pub request_timeout: Option<Duration>,
}

pub enum Message {
    Result(Result<Value, schema::Error>),
    Update(Value),
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
}

impl Wire {
    /// Pass known credential values when capturing stderr. A missing capture
    /// configuration discards stderr at the subprocess boundary.
    pub fn spawn(
        command: &mut Command,
        stderr: Option<(&[&str], Option<usize>)>,
    ) -> std::io::Result<Self> {
        let stderr = stderr.filter(|(secrets, _)| secrets.iter().any(|secret| !secret.is_empty()));
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(if stderr.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            });
        let mut child = ControlledChild::spawn(command, ProcessGroup::Own)?;
        let stdin = child.stdin.take().expect("piped ACP stdin");
        let stdout = child.stdout.take().expect("piped ACP stdout");
        let stderr = stderr.map(|(secrets, limit)| {
            Stderr::new(
                child.stderr.take().expect("piped ACP stderr"),
                secrets,
                limit,
            )
        });
        Ok(Self {
            process: Arc::new(Process {
                pgid: child.pgid(),
                child: tokio::sync::Mutex::new(child),
                confirmed: Default::default(),
            }),
            stdin,
            stdout: BufReader::new(stdout),
            stderr,
            partial: Vec::new(),
            incoming: VecDeque::new(),
            stdout_ended: false,
            pending: None,
            next_id: 0,
            request_timeout: None,
        })
    }

    pub fn alive(&mut self) -> bool {
        self.process
            .child
            .try_lock()
            .is_ok_and(|mut child| matches!(child.try_wait(), Ok(None)))
    }

    pub fn pid(&self) -> Option<u32> {
        self.process.child.try_lock().ok()?.id()
    }

    pub fn process(&mut self) -> &mut ControlledChild {
        // Only Client shares the process with a session. Its Wire is private.
        Arc::get_mut(&mut self.process).unwrap().child.get_mut()
    }

    pub async fn terminate(&mut self) -> bool {
        let confirmed = self.process.terminate().await;
        if let Some(stderr) = &mut self.stderr {
            stderr.task.abort();
        }
        confirmed
    }

    fn stderr(&self) -> String {
        self.stderr
            .as_ref()
            .map_or_else(String::new, Stderr::snapshot)
    }

    pub fn rpc_error(&self, error: schema::Error) -> Error {
        Error::Rpc {
            error,
            stderr: self.stderr(),
        }
    }

    pub(crate) async fn failed(&mut self, reason: &'static str) -> Error {
        Error::Connection {
            cleanup_confirmed: self.terminate().await,
            reason,
            stderr: self.stderr(),
        }
    }

    pub(crate) async fn finish<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        match result {
            Err(Error::Protocol(reason)) => Err(self.failed(reason).await),
            Err(Error::Timeout { .. }) => Err(Error::Timeout {
                cleanup_confirmed: self.terminate().await,
                stderr: self.stderr(),
            }),
            other => other,
        }
    }

    async fn write(&mut self, message: &Value) -> Result<(), Error> {
        let mut line = serde_json::to_vec(message)
            .map_err(|_| Error::Protocol("could not encode ACP message"))?;
        line.push(b'\n');
        let write = self.stdin.write_all(&line);
        tokio::pin!(write);
        loop {
            tokio::select! {
                biased;
                result = &mut write => return result.map_err(|_| Error::Protocol("ACP write failed")),
                // Drain stdout while sending large callback responses over stdin.
                message = Self::read_message(&mut self.stdout, &mut self.partial), if !self.stdout_ended => {
                    self.stdout_ended = message.is_err();
                    self.incoming.push_back(message);
                }
            }
        }
    }

    async fn read(&mut self) -> Result<Value, Error> {
        if let Some(message) = self.incoming.pop_front() {
            return message;
        }
        tokio::select! {
            biased;
            frame = Self::read_message(&mut self.stdout, &mut self.partial) => return frame,
            _ = self.process.wait() => {}
        }
        tokio::select! {
            biased;
            frame = Self::read_message(&mut self.stdout, &mut self.partial) => frame,
            _ = std::future::ready(()) => Err(Error::Protocol("ACP process exited")),
        }
    }

    async fn read_message(
        stdout: &mut BufReader<ChildStdout>,
        partial: &mut Vec<u8>,
    ) -> Result<Value, Error> {
        loop {
            let available = stdout
                .fill_buf()
                .await
                .map_err(|_| Error::Protocol("ACP read failed"))?;
            if available.is_empty() {
                return Err(Error::Protocol("ACP process closed stdout"));
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let length = newline.map_or(available.len(), |index| index + 1);
            partial.extend_from_slice(&available[..length]);
            stdout.consume(length);
            if newline.is_some() {
                let parsed: Value = serde_json::from_slice(partial)
                    .map_err(|_| Error::Protocol("invalid ACP JSON-RPC frame"))?;
                partial.clear();
                if parsed["jsonrpc"] != "2.0" {
                    return Err(Error::Protocol("unsupported ACP JSON-RPC envelope"));
                }
                return Ok(parsed);
            }
        }
    }

    pub async fn request(&mut self, method: &str, params: impl Serialize) -> Result<u64, Error> {
        if self.pending.is_some() {
            return Err(Error::Busy);
        }
        let params = encode_params(params)?;
        self.next_id += 1;
        self.pending = Some(self.next_id);
        self.write(&json!({"jsonrpc":"2.0","id":self.next_id,"method":method,"params":params}))
            .await?;
        Ok(self.next_id)
    }

    pub async fn cancel(&mut self, session: &str) -> Result<(), Error> {
        let notification = schema::CancelNotification::new(schema::SessionId::new(session));
        self.notify(schema::AGENT_METHOD_NAMES.session_cancel, &notification)
            .await
    }

    pub async fn notify(&mut self, method: &str, params: impl Serialize) -> Result<(), Error> {
        let params = encode_params(params)?;
        self.write(&json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await
    }

    pub async fn respond(&mut self, id: Value, reply: Result<Value, Value>) -> Result<(), Error> {
        let response = match reply {
            Ok(result) => json!({"result":result,"id":id,"jsonrpc":"2.0"}),
            Err(error) => json!({"error":error,"id":id,"jsonrpc":"2.0"}),
        };
        self.write(&response).await
    }

    pub async fn next(&mut self, request: u64) -> Result<Message, Error> {
        let mut frame = self.read().await?;
        let Some(method) = frame["method"].as_str().map(str::to_owned) else {
            if self.pending != Some(request)
                || frame["id"] != request
                || frame.get("result").is_some() == frame.get("error").is_some()
            {
                return Err(Error::Protocol("unexpected ACP response"));
            }
            let response = match frame.as_object_mut().unwrap().remove("result") {
                Some(value) => Ok(value),
                None => Err(crate::decode(frame["error"].take())?),
            };
            self.pending = None;
            return Ok(Message::Result(response));
        };
        let params = frame["params"].take();
        let id = frame.as_object_mut().unwrap().remove("id");
        match id {
            None if method == schema::CLIENT_METHOD_NAMES.session_update => {
                Ok(Message::Update(params))
            }
            None => Ok(Message::Notification { method, params }),
            Some(id) if id.is_string() || id.is_i64() || id.is_u64() => {
                Ok(Message::Request { id, method, params })
            }
            Some(_) => Err(Error::Protocol("invalid ACP callback ID")),
        }
    }

    pub async fn exchange(&mut self, method: &str, params: impl Serialize) -> Result<Value, Error> {
        let duration = self.request_timeout;
        let result = with_timeout(duration, async {
            let id = self.request(method, params).await?;
            loop {
                match self.next(id).await? {
                    Message::Result(result) => {
                        return result.map_err(|error| self.rpc_error(error))
                    }
                    Message::Update(_) | Message::Notification { .. } => {}
                    Message::Request { id, .. } => {
                        self.respond(id, Err(json!(schema::Error::method_not_found())))
                            .await?;
                    }
                }
            }
        })
        .await;
        if self.pending.is_some() {
            self.finish(result).await
        } else {
            result
        }
    }
}

fn encode_params(params: impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(params).map_err(|_| Error::Protocol("could not encode ACP parameters"))
}

pub(crate) async fn with_timeout<T>(
    duration: Option<Duration>,
    work: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match duration {
        Some(duration) => timeout(duration, work).await.map_err(|_| Error::Timeout {
            stderr: String::new(),
            cleanup_confirmed: false,
        })?,
        None => work.await,
    }
}

struct Stderr {
    output: Arc<Mutex<Vec<u8>>>,
    task: JoinHandle<()>,
}

impl Stderr {
    fn new(mut reader: ChildStderr, secrets: &[&str], limit: Option<usize>) -> Self {
        let output = Arc::new(Mutex::new(Vec::new()));
        let capture = Arc::clone(&output);
        let mut redactor = StreamingRedactor::new(secrets);
        let task = tokio::spawn(async move {
            let mut chunk = [0; 4096];
            loop {
                let Ok(count) = reader.read(&mut chunk).await else {
                    break;
                };
                let redacted = if count == 0 {
                    redactor.finish()
                } else {
                    redactor.push(&chunk[..count])
                };
                let mut output = capture.lock().unwrap();
                let available =
                    limit.map_or(redacted.len(), |limit| limit.saturating_sub(output.len()));
                output.extend(redacted.into_iter().take(available));
                if count == 0 {
                    break;
                }
            }
        });
        Self { output, task }
    }

    fn snapshot(&self) -> String {
        String::from_utf8_lossy(&self.output.lock().unwrap()).into_owned()
    }
}

impl Drop for Stderr {
    fn drop(&mut self) {
        self.task.abort();
    }
}
