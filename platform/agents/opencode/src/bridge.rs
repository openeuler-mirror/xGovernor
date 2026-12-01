use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use futures_util::StreamExt;
use platform_agent_support::{tool_output, with_operation_context};
use platform_contracts_agent::{ModelProbeResult, ProbeRejection, ProbeTransient, RuntimeUsage};
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
        path::{ResolveBase, ResolvePathRequest},
        search::{GlobRequest, GrepMode, GrepRequest},
    },
    BackendPath, OperationBackend, OperationContext, OperationError, PathKind,
};
use platform_deployment::limits::{min_limit, AgentLimits};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    Arc,
};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, OwnedRwLockReadGuard, RwLock};

pub(crate) const TOOLS: &[&str] = &["shell", "read", "write", "edit", "glob", "grep"];

pub(crate) struct BridgeTurn {
    pub id: String,
    cancelled: tokio_util::sync::CancellationToken,
}

impl<T: Into<String>> From<T> for BridgeTurn {
    fn from(id: T) -> Self {
        Self {
            id: id.into(),
            cancelled: Default::default(),
        }
    }
}

impl Drop for BridgeTurn {
    fn drop(&mut self) {
        self.cancelled.cancel();
    }
}

pub(crate) struct Bridge {
    pub backend: Option<Arc<dyn OperationBackend>>,
    probe_result: Mutex<Option<ModelProbeResult>>,
    probe_ready: Notify,
    pub token: String,
    pub session: RwLock<String>,
    pub turn: RwLock<Option<BridgeTurn>>,
    pub activity: RwLock<()>,
    pub model_activity: Arc<RwLock<()>>,
    pub usage: Mutex<RuntimeUsage>,
    pub token_budget: Arc<Mutex<Option<u64>>>,
    pub token_cutoff: AtomicBool,
    pub usage_complete: AtomicBool,
    mutations: Mutex<()>,
    pub ready: AtomicBool,
    pub model_key: String,
    control_password: String,
    #[cfg(test)]
    pub model_tools: Mutex<Vec<String>>,
    #[cfg(test)]
    pub rate_limit_backoff: Notify,
    limits: AgentLimits,
    pub model_requests: AtomicU32,
    pub model_stop: AtomicU64,
    pub limit_notify: tokio::sync::Notify,
    pub model_base: String,
    pub client: reqwest::Client,
}

fn model_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        // Retire idle sockets well before a common load balancer's 60s timeout.
        .pool_idle_timeout(std::time::Duration::from_secs(30))
        // Model requests can incur charges before a transport failure is visible.
        .retry(reqwest::retry::never())
        .build()
        .expect("build model HTTP client")
}

impl Bridge {
    #[cfg(test)]
    pub fn new(
        backend: Arc<dyn OperationBackend>,
        key: String,
        base: String,
        control_password: String,
    ) -> Arc<Self> {
        Self::with_backend(Some(backend), key, base, control_password)
    }
    #[cfg(test)]
    pub(super) fn with_backend(
        backend: Option<Arc<dyn OperationBackend>>,
        key: String,
        base: String,
        control_password: String,
    ) -> Arc<Self> {
        let limits = AgentLimits {
            output_tokens: backend.is_none().then_some(16),
            ..Default::default()
        };
        Self::with_limits(backend, key, base, control_password, limits)
    }

    pub(super) fn with_limits(
        backend: Option<Arc<dyn OperationBackend>>,
        key: String,
        base: String,
        control_password: String,
        limits: AgentLimits,
    ) -> Arc<Self> {
        Arc::new(Self {
            backend,
            probe_result: Mutex::new(None),
            probe_ready: Notify::new(),
            token: uuid::Uuid::new_v4().to_string(),
            session: RwLock::new(String::new()),
            turn: RwLock::new(None),
            activity: RwLock::new(()),
            model_activity: Arc::new(RwLock::new(())),
            usage: Mutex::new(RuntimeUsage::default()),
            token_budget: Arc::new(Mutex::new(None)),
            token_cutoff: AtomicBool::new(false),
            usage_complete: AtomicBool::new(true),
            mutations: Mutex::new(()),
            ready: AtomicBool::new(false),
            model_key: key,
            control_password,
            #[cfg(test)]
            model_tools: Mutex::new(Vec::new()),
            #[cfg(test)]
            rate_limit_backoff: Notify::new(),
            limits,
            model_requests: AtomicU32::new(0),
            model_stop: AtomicU64::new(0),
            limit_notify: tokio::sync::Notify::new(),
            model_base: base,
            client: model_http_client(),
        })
    }
    pub fn step_limit_exceeded(&self) -> bool {
        self.limits
            .steps
            .is_some_and(|limit| self.model_requests.load(Ordering::Acquire) > limit)
    }

    async fn report_probe(&self, result: ModelProbeResult) {
        *self.probe_result.lock().await = Some(result);
        self.probe_ready.notify_one();
    }

    pub(super) async fn wait_probe(&self) -> ModelProbeResult {
        self.probe_ready.notified().await;
        self.probe_result.lock().await.take().expect("probe result")
    }

    pub async fn listen(
        self: &Arc<Self>,
    ) -> std::io::Result<(String, tokio::task::JoinHandle<()>)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let router = Router::new()
            .route("/binding", post(binding))
            .route("/tool", post(tool))
            .route("/ready", post(ready))
            .route("/model/chat/completions", post(model))
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(self.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Ok((url, task))
    }
    pub fn model_output_limited(&self) -> bool {
        let count = u64::from(self.model_requests.load(Ordering::Acquire));
        self.model_stop.load(Ordering::Acquire) == (count << 1 | 1)
    }

    fn record_model_stop(&self, request: u32, value: &Value) {
        let last_reason = value["choices"]
            .as_array()
            .into_iter()
            .flatten()
            .rev()
            .find_map(|choice| choice["finish_reason"].as_str());
        if let Some(reason) = last_reason {
            let request = u64::from(request);
            let _ = self
                .model_stop
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |previous| {
                    (previous >> 1 <= request)
                        .then_some(request << 1 | u64::from(reason == "length"))
                });
        }
    }

    pub fn authorized(&self, headers: &HeaderMap) -> bool {
        headers
            .get(header::AUTHORIZATION)
            .is_some_and(|v| v.as_bytes() == format!("Bearer {}", self.token).as_bytes())
    }
    pub async fn validate(&self, session: &str, turn: Option<&str>) -> bool {
        session == self.session.read().await.as_str()
            && self
                .turn
                .read()
                .await
                .as_ref()
                .map(|active| active.id.as_str())
                .is_some_and(|t| turn.is_none() || turn == Some(t))
    }
    async fn path(&self, raw: &str) -> Result<BackendPath, String> {
        self.backend
            .as_ref()
            .ok_or("Tool is disabled")?
            .paths()
            .resolve_path(ResolvePathRequest {
                raw_path: raw.into(),
                base: ResolveBase::WorkspaceRoot,
            })
            .await
            .map_err(|error| self.operation_error(error))
    }
    fn safe_tool_output(&self, mut output: String, terminal: bool) -> String {
        for secret in [&self.model_key, &self.token, &self.control_password] {
            if !secret.is_empty() {
                output = output.replace(secret, "[redacted]");
            }
        }
        let (name, limit) = if terminal {
            self.limits.terminal_output_limit()
        } else {
            ("tool_output_bytes", self.limits.tool_output_bytes)
        };
        tool_output::bytes(output, limit, name, false).0
    }

    fn operation_error(&self, error: OperationError) -> String {
        let mut output = error.to_string();
        let terminal = matches!(error, OperationError::ExecutionInterrupted { .. });
        if let OperationError::ExecutionInterrupted { stdout, stderr, .. } = error {
            for (label, bytes) in [("stdout", stdout), ("stderr", stderr)] {
                if !bytes.is_empty() {
                    output.push_str(&format!("\n{label}:\n{}", String::from_utf8_lossy(&bytes)));
                }
            }
        }
        self.safe_tool_output(output, terminal)
    }

    async fn execute(&self, name: &str, args: &Value) -> Result<String, String> {
        let backend = self.backend.as_ref().ok_or("Tool is disabled")?;
        let text = |k: &str| {
            args[k]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("Missing {k}"))
        };
        let path = args["path"].as_str().unwrap_or(".");
        let offset_base = usize::from(name == "read");
        let number = |name: &str| args[name].as_u64().and_then(|v| usize::try_from(v).ok());
        let offset = number("offset")
            .unwrap_or(offset_base)
            .saturating_sub(offset_base);
        let requested = number("limit").filter(|v| *v > 0);
        let search_page = |entries: &[String]| {
            tool_output::page(
                entries,
                offset,
                requested,
                "search_entries",
                self.limits.search_entries,
                offset_base,
                String::clone,
            )
        };
        let result: Result<String, platform_contracts_operation::OperationError> = match name {
            "shell" => {
                if args["background"].as_bool() == Some(true) {
                    return Err("Background commands are disabled".into());
                }
                let cwd = self.path(args["workdir"].as_str().unwrap_or(".")).await?;
                backend
                    .exec()
                    .exec(ExecRequest {
                        command: text("command")?,
                        shell: Some("/bin/bash".into()),
                        cwd: Some(cwd),
                        timeout_ms: self.limits.command_timeout_ms(args["timeout"].as_u64()),
                        ..Default::default()
                    })
                    .await
                    .map(|r| {
                        format!(
                            "exit={:?} timeout={}\n{}{}",
                            r.exit_code,
                            r.timed_out,
                            String::from_utf8_lossy(&r.stdout),
                            String::from_utf8_lossy(&r.stderr)
                        )
                    })
            }
            "read" => {
                let path = self.path(&text("path")?).await?;
                if backend
                    .files()
                    .stat(&path)
                    .await
                    .map_err(|error| self.operation_error(error))?
                    .kind
                    == Some(PathKind::Directory)
                {
                    backend
                        .search()
                        .glob(GlobRequest {
                            pattern: "*".into(),
                            base_dir: Some(path),
                            limit: None,
                        })
                        .await
                        .map(|p| search_page(&p.into_iter().map(|p| p.0).collect::<Vec<_>>()))
                } else {
                    backend
                        .files()
                        .read_bytes(ReadBytesRequest { path })
                        .await
                        .map(|b| {
                            let content = String::from_utf8_lossy(&b);
                            let lines: Vec<_> = content.lines().enumerate().collect();
                            tool_output::page(
                                &lines,
                                offset,
                                requested,
                                "read_lines",
                                self.limits.read_lines,
                                offset_base,
                                |(i, line)| format!("{}: {line}", i + 1),
                            )
                        })
                }
            }
            "write" | "edit" => {
                let _mutation = self.mutations.lock().await;
                let path = self.path(&text("path")?).await?;
                let content = if name == "write" {
                    text("content")?
                } else {
                    let bytes = backend
                        .files()
                        .read_bytes(ReadBytesRequest { path: path.clone() })
                        .await
                        .map_err(|error| self.operation_error(error))?;
                    let source = String::from_utf8(bytes).map_err(|_| "Edit requires UTF-8")?;
                    let old = text("oldString")?;
                    let new = text("newString")?;
                    if old.is_empty() || old == new || !source.contains(&old) {
                        return Err("Edit must match existing nonempty text and change it".into());
                    }
                    if args["replaceAll"].as_bool() != Some(true)
                        && source.matches(&old).count() != 1
                    {
                        return Err("Edit text is not unique".into());
                    }
                    if args["replaceAll"].as_bool() == Some(true) {
                        source.replace(&old, &new)
                    } else {
                        source.replacen(&old, &new, 1)
                    }
                };
                backend
                    .files()
                    .write_bytes(WriteBytesRequest {
                        path,
                        content: content.into_bytes(),
                        mode: if backend.capabilities().supports_atomic_write {
                            WriteMode::AtomicOverwrite
                        } else {
                            WriteMode::Overwrite
                        },
                    })
                    .await
                    .map(|_| "File updated".into())
            }
            "glob" => backend
                .search()
                .glob(GlobRequest {
                    pattern: text("pattern")?,
                    base_dir: Some(self.path(path).await?),
                    limit: None,
                })
                .await
                .map(|v| search_page(&v.into_iter().map(|p| p.0).collect::<Vec<_>>())),
            "grep" => backend
                .search()
                .grep(GrepRequest {
                    query: text("pattern")?,
                    base_dir: self.path(path).await?,
                    include: args["include"].as_str().map(str::to_owned),
                    mode: GrepMode::Content,
                    head_limit: None,
                })
                .await
                .map(|v| {
                    let mut entries = v.entries;
                    entries.sort();
                    search_page(&entries)
                }),
            _ => return Err("Tool is disabled".into()),
        };
        result
            .map(|output| self.safe_tool_output(output, name == "shell"))
            .map_err(|error| self.operation_error(error))
    }
}

async fn ready(State(b): State<Arc<Bridge>>, h: HeaderMap, Json(v): Json<Value>) -> StatusCode {
    if !b.authorized(&h) {
        return StatusCode::UNAUTHORIZED;
    }
    let tools = v["tools"].as_array();
    if tools.is_none_or(|ts| {
        !TOOLS
            .iter()
            .all(|t| ts.iter().any(|v| v.as_str() == Some(t)))
            || ts
                .iter()
                .any(|v| !TOOLS.contains(&v.as_str().unwrap_or("")))
    }) {
        return StatusCode::CONFLICT;
    }
    b.ready.store(true, Ordering::Release);
    StatusCode::NO_CONTENT
}
async fn binding(State(b): State<Arc<Bridge>>, h: HeaderMap, Json(v): Json<Value>) -> Response {
    if !b.authorized(&h) || !b.validate(v["session"].as_str().unwrap_or(""), None).await {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    Json(json!({"turn":b.turn.read().await.as_ref().map(|active| active.id.clone())}))
        .into_response()
}
async fn tool(State(b): State<Arc<Bridge>>, h: HeaderMap, Json(v): Json<Value>) -> Response {
    let _activity = b.activity.read().await;
    let turn = v["turn"].as_str().unwrap_or("");
    let op = v["operation"].as_str().unwrap_or("");
    if !b.authorized(&h)
        || turn.is_empty()
        || op.is_empty()
        || !b
            .validate(v["session"].as_str().unwrap_or(""), Some(turn))
            .await
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let result = with_operation_context(
        OperationContext {
            turn_id: turn.into(),
            operation_id: op.into(),
        },
        b.execute(v["tool"].as_str().unwrap_or(""), &v["args"]),
    )
    .await;
    match result {
        Ok(output) => Json(json!({"output":output})).into_response(),
        Err(message) => Json(json!({"error":message})).into_response(),
    }
}
struct ModelMetering {
    bridge: Arc<Bridge>,
    budget: Option<OwnedMutexGuard<Option<u64>>>,
    _activity: OwnedRwLockReadGuard<()>,
    metered: bool,
}

impl ModelMetering {
    async fn record(mut self, usage: RuntimeUsage) {
        let mut total = self.bridge.usage.lock().await;
        total.input_tokens = total.input_tokens.saturating_add(usage.input_tokens);
        total.output_tokens = total.output_tokens.saturating_add(usage.output_tokens);
        total.total_tokens = total.total_tokens.saturating_add(usage.total_tokens);
        if let Some(remaining) = self.budget.as_deref_mut().and_then(Option::as_mut) {
            *remaining = remaining.saturating_sub(usage.total_tokens);
        }
        self.metered = true;
    }
}

impl Drop for ModelMetering {
    fn drop(&mut self) {
        if !self.metered {
            // A forwarded request may have consumed tokens even if no response
            // arrived. Fence admission before releasing the reserved balance.
            self.bridge.usage_complete.store(false, Ordering::Release);
        }
    }
}

pub(super) async fn model(State(b): State<Arc<Bridge>>, h: HeaderMap, body: Bytes) -> Response {
    let activity = b.model_activity.clone().read_owned().await;
    if !b.authorized(&h) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(cancel) = b
        .turn
        .read()
        .await
        .as_ref()
        .map(|turn| turn.cancelled.clone())
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Ok(mut value) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !value.is_object() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if [&b.token, &b.control_password, &b.model_key]
        .iter()
        .any(|s| !s.is_empty() && body.windows(s.len()).any(|w| w == s.as_bytes()))
    {
        return (
            StatusCode::FORBIDDEN,
            "Model context failed credential boundary",
        )
            .into_response();
    }
    let probe = b.backend.is_none();
    if probe {
        let request = value.as_object_mut().expect("model request is an object");
        request.remove("tools");
        request.remove("tool_choice");
    }
    let names: Vec<&str> = value["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| t["function"]["name"].as_str())
        .collect();
    if names.iter().any(|name| !TOOLS.contains(name)) {
        return (StatusCode::FORBIDDEN, "Model tool is disabled").into_response();
    }
    #[cfg(test)]
    {
        *b.model_tools.lock().await = names.iter().map(|s| s.to_string()).collect();
    }
    // Keep the turn's allowance until the provider stream has been metered.
    let budget = b.token_budget.clone().lock_owned().await;
    if cancel.is_cancelled() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut budget = budget.is_some().then_some(budget);
    let mut output_limit = b.limits.output_tokens.map(u64::from);
    if let Some(remaining) = budget.as_deref_mut() {
        if !b.usage_complete.load(Ordering::Acquire) {
            return (StatusCode::CONFLICT, "Turn model usage is incomplete").into_response();
        }
        // Reserve at least one output token. UTF-8 request bytes account for
        // history, tool definitions and results, with a margin for framing.
        let estimated_input = (body.len() as u64).saturating_add(256);
        let output = remaining.unwrap_or(0).saturating_sub(estimated_input);
        if output == 0 || b.token_cutoff.load(Ordering::Acquire) {
            b.token_cutoff.store(true, Ordering::Release);
            b.limit_notify.notify_one();
            return (StatusCode::CONFLICT, "Turn token budget exhausted").into_response();
        }
        output_limit = min_limit(output_limit, Some(output));
        value["n"] = json!(1);
    }
    let payload = value.as_object_mut().expect("model request is an object");
    payload.remove("max_tokens");
    payload.remove("max_completion_tokens");
    if let Some(limit) = output_limit {
        payload.insert("max_tokens".into(), json!(limit));
    }
    // Count logical requests, not rate-limit retries. The native final step may
    // request continuations after truncated output; those must not extend a turn.
    let count = if probe {
        if b.model_requests
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return (StatusCode::CONFLICT, "Model probe already dispatched").into_response();
        }
        1
    } else {
        b.model_requests.fetch_add(1, Ordering::AcqRel) + 1
    };
    if let Some(max) = b.limits.steps.filter(|max| count > *max) {
        b.limit_notify.notify_one();
        return (
            StatusCode::CONFLICT,
            format!("Turn step limit reached: steps={max}; attempted={count}"),
        )
            .into_response();
    }
    if value["stream"] == true {
        value["stream_options"] = json!({"include_usage":true});
    }
    let body = serde_json::to_vec(&value).unwrap();
    let mut metering = ModelMetering {
        bridge: b.clone(),
        budget,
        _activity: activity,
        metered: false,
    };
    let mut attempt = 0;
    let response = loop {
        let request = b
            .client
            .post(format!(
                "{}/chat/completions",
                b.model_base.trim_end_matches('/')
            ))
            .bearer_auth(&b.model_key)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.clone());
        let request = match b.limits.model_timeout() {
            Some(timeout) => request.timeout(timeout),
            None => request,
        };
        let result = tokio::select! {
            _ = cancel.cancelled() => return StatusCode::UNAUTHORIZED.into_response(),
            result = request.send() => result,
        };
        if let Ok(r) = &result {
            if !probe && r.status() == StatusCode::TOO_MANY_REQUESTS && attempt < b.limits.retries()
            {
                let delay = r
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(60)
                    .max(1);
                #[cfg(test)]
                b.rate_limit_backoff.notify_one();
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        metering.metered = true;
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(delay)) => {}
                }
                attempt += 1;
                continue;
            }
        }
        break result;
    };
    if probe {
        use std::time::Duration;
        let error = || super::failure("OpenCode model request failed");
        let rejection = |kind| ModelProbeResult::Rejected {
            kind,
            error: error(),
        };
        let transient = |kind, retry_after| ModelProbeResult::Transient {
            kind,
            retry_after,
            error: error(),
        };
        let result = match &response {
            Ok(r) if r.status().is_success() => None,
            Ok(r) => Some(match r.status().as_u16() {
                401 | 403 => rejection(ProbeRejection::Authentication),
                404 => rejection(ProbeRejection::ModelUnavailable),
                429 => transient(
                    ProbeTransient::RateLimited,
                    r.headers()
                        .get(header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse().ok())
                        .map(Duration::from_secs),
                ),
                500..=599 => transient(ProbeTransient::ProviderUnavailable, None),
                _ => rejection(ProbeRejection::Unclassified),
            }),
            Err(error) => Some(probe_transport_error(error)),
        };
        if let Some(result) = result {
            b.report_probe(result).await;
        }
    }
    match response {
        Ok(r) if r.status().is_success() => {
            let content_type = r.headers().get(header::CONTENT_TYPE).cloned();
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            tokio::spawn(async move {
                let mut stream = r.bytes_stream();
                let mut pending = Vec::new();
                let mut reported = None;
                let mut forwarding = Some(tx);
                while let Some(chunk) = tokio::select! {
                    _ = cancel.cancelled() => None,
                    chunk = stream.next() => chunk,
                } {
                    if probe {
                        if let Err(error) = &chunk {
                            b.report_probe(probe_transport_error(error)).await;
                            return;
                        }
                    }
                    if let Ok(bytes) = &chunk {
                        for line in bytes.split_inclusive(|byte| *byte == b'\n') {
                            pending.extend_from_slice(line);
                            if !line.ends_with(b"\n") {
                                continue;
                            }
                            let data = pending.strip_prefix(b"data:").unwrap_or(&pending);
                            if let Ok(v) = serde_json::from_slice::<Value>(data) {
                                if probe {
                                    if let Some(result) = probe_frame(&v) {
                                        b.report_probe(result).await;
                                        return;
                                    }
                                }
                                b.record_model_stop(count, &v);
                                if let Some(u) = provider_usage(&v) {
                                    reported = Some(u);
                                }
                            }
                            pending.clear();
                        }
                    }
                    // A slow downstream applies backpressure. A dropped downstream
                    // no longer needs bytes, but the provider may still report usage.
                    if let Some(sender) = &forwarding {
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            sent = sender.send(chunk) => {
                                if sent.is_err() {
                                    forwarding = None;
                                }
                            }
                        }
                    }
                }
                if probe {
                    let data = pending.strip_prefix(b"data:").unwrap_or(&pending);
                    let result = serde_json::from_slice(data)
                        .ok()
                        .as_ref()
                        .and_then(probe_frame)
                        .unwrap_or_else(incomplete_probe);
                    b.report_probe(result).await;
                    return;
                }
                if let Ok(v) = serde_json::from_slice::<Value>(
                    pending.strip_prefix(b"data:").unwrap_or(&pending),
                ) {
                    b.record_model_stop(count, &v);
                    if let Some(u) = provider_usage(&v) {
                        reported = Some(u);
                    }
                }
                if let Some(usage) = reported {
                    metering.record(usage).await;
                }
            });
            let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|chunk| (chunk, rx))
            });
            let mut out = Response::new(Body::from_stream(stream));
            if let Some(t) = content_type {
                out.headers_mut().insert(header::CONTENT_TYPE, t);
            }
            out
        }
        _ => (StatusCode::BAD_GATEWAY, "Model request failed").into_response(),
    }
}

fn probe_frame(value: &Value) -> Option<ModelProbeResult> {
    if !value["error"].is_null() {
        return Some(incomplete_probe());
    }
    match value["choices"][0]["finish_reason"].as_str()? {
        "stop" | "length" => Some(ModelProbeResult::Verified),
        _ => Some(incomplete_probe()),
    }
}

fn incomplete_probe() -> ModelProbeResult {
    ModelProbeResult::Rejected {
        kind: ProbeRejection::Unclassified,
        error: super::failure("OpenCode model probe did not receive a normal terminal frame"),
    }
}

fn probe_transport_error(error: &reqwest::Error) -> ModelProbeResult {
    let kind = if error.is_timeout() {
        ProbeTransient::Deadline
    } else if error.is_connect() {
        ProbeTransient::Connection
    } else {
        return incomplete_probe();
    };
    ModelProbeResult::Transient {
        kind,
        retry_after: None,
        error: super::failure("OpenCode model request failed"),
    }
}

// OpenAI-compatible usage includes cached input and reasoning output in these totals.
fn provider_usage(value: &Value) -> Option<RuntimeUsage> {
    let u = &value["usage"];
    Some(RuntimeUsage {
        input_tokens: u["prompt_tokens"].as_u64()?,
        output_tokens: u["completion_tokens"].as_u64()?,
        total_tokens: u["total_tokens"].as_u64()?,
    })
}
