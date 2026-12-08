use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use platform_agent_support::{tool_output, with_operation_context};
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
        path::{ResolveBase, ResolvePathRequest},
        search::{GlobRequest, GrepMode, GrepRequest},
    },
    BackendPath, OperationBackend, OperationContext, OperationError, PathKind,
};
use platform_deployment::limits::AgentLimits;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::sync::{Mutex, RwLock};

pub(crate) const TOOLS: &[&str] = &["shell", "read", "write", "edit", "glob", "grep"];
pub(crate) const WEB_TOOLS: &[&str] = &["websearch", "webfetch"];

pub(crate) struct Bridge {
    pub backend: Arc<dyn OperationBackend>,
    pub token: String,
    pub session: RwLock<String>,
    pub turn: RwLock<Option<String>>,
    pub activity: RwLock<()>,
    mutations: Mutex<()>,
    pub ready: AtomicBool,
    pub web_tools: &'static [&'static str],
    control_password: String,
    limits: AgentLimits,
}

impl Bridge {
    pub(super) fn new(
        backend: Arc<dyn OperationBackend>,
        control_password: String,
        limits: AgentLimits,
        web_tools: &'static [&'static str],
    ) -> Arc<Self> {
        Arc::new(Self {
            backend,
            token: uuid::Uuid::new_v4().to_string(),
            session: RwLock::new(String::new()),
            turn: RwLock::new(None),
            activity: RwLock::new(()),
            mutations: Mutex::new(()),
            ready: AtomicBool::new(false),
            web_tools,
            control_password,
            limits,
        })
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
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(self.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Ok((url, task))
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
                .as_deref()
                .is_some_and(|t| turn.is_none() || turn == Some(t))
    }
    async fn path(&self, raw: &str) -> Result<BackendPath, String> {
        self.backend
            .paths()
            .resolve_path(ResolvePathRequest {
                raw_path: raw.into(),
                base: ResolveBase::WorkspaceRoot,
            })
            .await
            .map_err(|error| self.operation_error(error))
    }
    fn safe_tool_output(&self, mut output: String, terminal: bool) -> String {
        for secret in [&self.token, &self.control_password] {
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
        let backend = &self.backend;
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
    let expected = TOOLS.iter().chain(b.web_tools);
    if v["tools"].as_array().is_none_or(|tools| {
        tools.len() != expected.clone().count()
            || !expected
                .clone()
                .all(|id| tools.iter().any(|tool| tool.as_str() == Some(id)))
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
    Json(json!({"turn":*b.turn.read().await})).into_response()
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
