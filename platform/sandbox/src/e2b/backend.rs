use async_trait::async_trait;
use base64::Engine;
use platform_contracts_operation::{
    capability::{
        OperationExec, OperationExport, OperationFileSystem, OperationPathResolver, OperationSearch,
    },
    BackendPath, OperationBackend, OperationBackendCapabilities, OperationError,
    OperationExecutionControl,
};
use reqwest::header::{HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Method, StatusCode};
use serde_json::Value;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Mutex as AsyncMutex, Notify};

use super::error::E2bFailure;
use super::exec::E2bExec;
use super::filesystem::E2bFileSystem;
use super::http::send_replayable;
use super::path::E2bPathResolver;
use super::search::E2bSearch;
use crate::exec_control::CommandControl;

pub(crate) const E2B_PROVIDER_KIND: &str = "e2b";
pub(crate) const DEFAULT_DOMAIN: &str = "e2b.app";
pub(crate) const DEFAULT_API_BASE: &str = "https://api.e2b.app";
pub(crate) const DEFAULT_TEMPLATE_ID: &str = "base";
pub(crate) const DEFAULT_ENVD_PORT: u16 = 49983;
pub(crate) const DEFAULT_WORKSPACE_ROOT: &str = "/home/user/workspace";
pub(crate) const DEFAULT_HOME_DIR: &str = "/home/user";
pub(crate) const DEFAULT_TEMP_ROOT: &str = "/tmp";
pub(crate) const DEFAULT_SHELL: &str = "/bin/sh";
pub(super) use platform_deployment::limits::e2b_refresh_interval as configured_activity_refresh_throttle;

#[derive(Default)]
pub(crate) struct E2bLifecycle {
    phase: Phase,
    users: usize,
    turn: Option<String>,
    renewing: bool,
}

#[derive(Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Active,
    ShuttingDown,
    Closed,
}

pub(crate) struct LeaseUse(Arc<E2bBackendState>);

impl Drop for LeaseUse {
    fn drop(&mut self) {
        let mut lifecycle = self.0.lifecycle.lock().unwrap();
        lifecycle.users -= 1;
        if lifecycle.users == 0 && lifecycle.turn.is_none() {
            self.0.lease_changed.notify_one();
        }
    }
}

pub(crate) struct E2bBackendState {
    pub(crate) backend_id: String,
    pub(crate) api_base: String,
    pub(crate) api_key: String,
    pub(crate) sandbox_id: String,
    pub(crate) sandbox_domain: String,
    pub(crate) envd_access_token: Option<String>,
    pub(crate) envd_port: u16,
    pub(crate) envd_scheme: String,
    pub(crate) workspace_root: BackendPath,
    pub(crate) home_dir: Option<BackendPath>,
    pub(crate) temp_root: BackendPath,
    pub(crate) default_shell: Option<String>,
    pub(crate) username: Option<String>,
    /// When true, POST /files uses multipart (legacy envd); default is octet-stream.
    pub(crate) envd_file_upload_multipart: bool,
    pub(crate) http: reqwest::Client,
    pub(crate) lifecycle: Mutex<E2bLifecycle>,
    pub(crate) execution: CommandControl,
    /// Configured lease in seconds, renewed on activity once the sandbox ID
    /// is known. The initial create can request a shorter lease.
    pub(crate) timeout_secs: u64,
    pub(crate) activity_refresh_throttle: Duration,
    pub(crate) last_refresh: AsyncMutex<Option<Instant>>,
    pub(crate) lease_changed: Notify,
    pub(crate) lease_failure: watch::Sender<Option<String>>,
    pub(crate) self_weak: Weak<E2bBackendState>,
}

pub struct E2bOperationBackend {
    backend_id: String,
    capabilities: OperationBackendCapabilities,
    state: Arc<E2bBackendState>,
    paths: E2bPathResolver,
    files: E2bFileSystem,
    search: E2bSearch,
    exec: E2bExec,
}

impl E2bOperationBackend {
    pub(crate) fn new(state: Arc<E2bBackendState>) -> Self {
        Self {
            backend_id: state.backend_id.clone(),
            capabilities: OperationBackendCapabilities {
                supports_atomic_write: false,
                supports_grep: true,
                supports_export_file: true,
                supports_lsp: false,
            },
            paths: E2bPathResolver::new(Arc::clone(&state)),
            files: E2bFileSystem::new(Arc::clone(&state)),
            search: E2bSearch::new(Arc::clone(&state)),
            exec: E2bExec::new(state.clone()),
            state,
        }
    }
}

impl E2bBackendState {
    pub(crate) fn ensure_active(&self) -> Result<(), OperationError> {
        self.execution.check_context()?;
        let lifecycle = self
            .lifecycle
            .lock()
            .map_err(|_| OperationError::Transport {
                message: "e2b backend state lock poisoned".to_string(),
            })?;
        match lifecycle.phase {
            Phase::Active => self.lease_status(),
            Phase::ShuttingDown => Err(OperationError::Transport {
                message: format!("e2b backend {} is shutting down", self.backend_id),
            }),
            Phase::Closed => Err(OperationError::Transport {
                message: format!("e2b backend {} is already closed", self.backend_id),
            }),
        }
    }

    fn begin_shutdown(&self) -> Result<bool, OperationError> {
        let mut lifecycle = self
            .lifecycle
            .lock()
            .map_err(|_| OperationError::Transport {
                message: "e2b backend state lock poisoned".to_string(),
            })?;
        match lifecycle.phase {
            Phase::Active => {
                lifecycle.phase = Phase::ShuttingDown;
                Ok(true)
            }
            Phase::ShuttingDown | Phase::Closed => Ok(false),
        }
    }

    pub(super) fn confirm_deleted(&self) -> Result<(), OperationError> {
        self.execution.confirm_shutdown();
        let mut lifecycle = self
            .lifecycle
            .lock()
            .map_err(|_| OperationError::Transport {
                message: "e2b backend state lock poisoned".to_string(),
            })?;
        lifecycle.phase = Phase::Closed;
        self.lease_changed.notify_one();
        Ok(())
    }

    fn abort_shutdown(&self) -> Result<(), OperationError> {
        let mut lifecycle = self
            .lifecycle
            .lock()
            .map_err(|_| OperationError::Transport {
                message: "e2b backend state lock poisoned".to_string(),
            })?;
        if lifecycle.phase == Phase::ShuttingDown {
            lifecycle.phase = Phase::Active;
        }
        Ok(())
    }

    pub(crate) fn resolve_backend_path(
        &self,
        raw_path: &str,
        base: &BackendPath,
    ) -> Result<BackendPath, OperationError> {
        if raw_path == "~" || raw_path.starts_with("~/") {
            let home_dir = self
                .home_dir
                .as_ref()
                .ok_or_else(|| OperationError::Unsupported {
                    message: "home_dir is not configured".to_string(),
                })?;
            let suffix = raw_path.strip_prefix("~/").unwrap_or_default();
            return normalize_backend_path(Path::new(home_dir.0.as_str()).join(suffix).as_path());
        }

        let candidate = Path::new(raw_path);
        if candidate.is_absolute() {
            return normalize_backend_path(candidate);
        }
        normalize_backend_path(Path::new(base.0.as_str()).join(candidate).as_path())
    }

    pub(crate) fn envd_url(&self, path: &str) -> String {
        let path = path.trim_start_matches('/');
        format!(
            "{}://{}/{}",
            self.envd_scheme,
            envd_host(
                self.envd_port,
                self.sandbox_id.as_str(),
                self.sandbox_domain.as_str()
            ),
            path
        )
    }

    pub(crate) fn platform_url(&self, path: &str) -> String {
        join_url(self.api_base.as_str(), path)
    }

    pub(crate) fn envd_request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        let mut request = self.http.request(method, self.envd_url(path));
        if let Some(token) = self
            .envd_access_token
            .as_deref()
            .filter(|token| !token.trim().is_empty())
        {
            request = request.header("X-Access-Token", token);
        }
        if let Some(username) = self.username.as_deref().filter(|name| !name.is_empty()) {
            let encoded = base64::engine::general_purpose::STANDARD.encode(format!("{username}:"));
            if let Ok(value) = HeaderValue::from_str(format!("Basic {encoded}").as_str()) {
                request = request.header(AUTHORIZATION, value);
            }
        }
        request
    }

    pub(crate) async fn delete_sandbox(&self) -> Result<(), OperationError> {
        let started_at = Instant::now();
        let request = self
            .http
            .delete(self.platform_url(format!("/sandboxes/{}", self.sandbox_id).as_str()))
            .header("X-API-Key", self.api_key.as_str())
            .timeout(Duration::from_secs(30));
        let response = send_replayable(
            request,
            "delete_sandbox",
            "failed to call e2b delete sandbox",
        )
        .await
        .map_err(|error| {
            error.log(
                "delete_sandbox",
                Some(self.sandbox_id.as_str()),
                None,
                started_at.elapsed().as_millis(),
            );
            OperationError::Transport {
                message: error.message,
            }
        })?;

        if response.status() == StatusCode::NO_CONTENT || response.status() == StatusCode::NOT_FOUND
        {
            return self.confirm_deleted();
        }

        Err(http_error("delete e2b sandbox", response).await)
    }

    pub(crate) fn lease_use(&self) -> LeaseUse {
        let state = self.self_weak.upgrade().expect("live E2B backend");
        let mut lifecycle = self.lifecycle.lock().unwrap();
        lifecycle.users += 1;
        self.start_renewal(&mut lifecycle);
        LeaseUse(state)
    }

    fn start_renewal(&self, lifecycle: &mut E2bLifecycle) {
        if !lifecycle.renewing {
            lifecycle.renewing = true;
            let state = self.self_weak.upgrade().expect("live E2B backend");
            tokio::spawn(async move { state.renew_while_used().await });
        }
    }

    pub(crate) fn lease_status(&self) -> Result<(), OperationError> {
        match self.lease_failure.borrow().as_ref() {
            Some(message) => Err(OperationError::Transport {
                message: message.clone(),
            }),
            None => Ok(()),
        }
    }

    pub(crate) async fn lease_failed(&self) -> String {
        let mut failure = self.lease_failure.subscribe();
        let message = failure
            .wait_for(Option::is_some)
            .await
            .expect("live E2B backend")
            .clone()
            .expect("lease failure");
        message
    }

    async fn renew_while_used(&self) {
        let ttl = Duration::from_secs(self.timeout_secs);
        let interval = self.activity_refresh_throttle.min(ttl / 2);
        let mut next = self
            .last_refresh
            .lock()
            .await
            .map_or_else(Instant::now, |last| last + interval);
        loop {
            let changed = self.lease_changed.notified();
            {
                let mut lifecycle = self.lifecycle.lock().unwrap();
                if lifecycle.phase == Phase::Closed
                    || (lifecycle.users == 0 && lifecycle.turn.is_none())
                {
                    lifecycle.renewing = false;
                    return;
                }
            }
            tokio::select! {
                biased;
                _ = changed => continue,
                _ = tokio::time::sleep_until(next.into()) => {}
            }
            let mut last = self.last_refresh.lock().await;
            let renewed = tokio::select! {
                biased;
                _ = self.lease_changed.notified() => continue,
                renewed = self.refresh_timeout(&mut last) => renewed,
            };
            next = Instant::now() + interval;
            if let Err(error) = renewed {
                if matches!(error, OperationError::NotFound { .. }) {
                    self.lease_failure
                        .send_replace(Some("E2B sandbox disappeared during lease renewal".into()));
                    let _ = self.confirm_deleted();
                } else if last.is_none_or(|last| last.elapsed() >= ttl) {
                    self.lease_failure.send_replace(Some(format!(
                        "E2B lease renewal failed before the {ttl:?} lease expired: {error}"
                    )));
                }
                if let Some(expiry) = last
                    .map(|last| last + ttl)
                    .filter(|end| *end > Instant::now())
                {
                    next = next.min(expiry);
                }
            } else if let Some(last) = *last {
                next = last + interval;
            }
        }
    }

    pub(crate) async fn renew_configured_lease(&self) -> Result<(), OperationError> {
        let mut last_refresh = self.last_refresh.lock().await;
        self.refresh_timeout(&mut last_refresh).await
    }

    /// `POST /sandboxes/{id}/timeout` — E2B's timeout is absolute ("kill at
    /// last-set + timeout", not additive), so this resends the sandbox's
    /// full `timeout_secs` to push the deadline back out.
    async fn refresh_timeout(
        &self,
        last_refresh: &mut Option<Instant>,
    ) -> Result<(), OperationError> {
        let started_at = Instant::now();
        let response = self
            .http
            .post(self.platform_url(format!("/sandboxes/{}/timeout", self.sandbox_id).as_str()))
            .header("X-API-Key", self.api_key.as_str())
            .json(&serde_json::json!({ "timeout": self.timeout_secs }))
            .timeout(Duration::from_secs(10).min(Duration::from_secs(self.timeout_secs) / 2))
            .send()
            .await
            .map_err(|error| {
                let failure = E2bFailure::from_reqwest("failed to call e2b refresh timeout", error);
                failure.log(
                    "refresh_timeout",
                    Some(self.sandbox_id.as_str()),
                    None,
                    started_at.elapsed().as_millis(),
                );
                OperationError::Transport {
                    message: failure.message,
                }
            })?;

        if response.status().is_success() {
            *last_refresh = Some(started_at);
            if self.lifecycle.lock().unwrap().phase != Phase::Closed {
                self.lease_failure
                    .send_if_modified(|failure| failure.take().is_some());
            }
            return Ok(());
        }

        Err(http_error("refresh e2b sandbox timeout", response).await)
    }
}

#[async_trait]
impl OperationBackend for E2bOperationBackend {
    fn backend_id(&self) -> &str {
        self.backend_id.as_str()
    }

    fn capabilities(&self) -> OperationBackendCapabilities {
        self.capabilities
    }

    fn paths(&self) -> &dyn OperationPathResolver {
        &self.paths as &dyn OperationPathResolver
    }

    fn files(&self) -> &dyn OperationFileSystem {
        &self.files as &dyn OperationFileSystem
    }

    fn search(&self) -> &dyn OperationSearch {
        &self.search as &dyn OperationSearch
    }

    fn exec(&self) -> &dyn OperationExec {
        &self.exec as &dyn OperationExec
    }

    fn export(&self) -> &dyn OperationExport {
        &self.files as &dyn OperationExport
    }

    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        Some(self)
    }

    async fn shutdown(&self) -> Result<(), OperationError> {
        if !self.state.begin_shutdown()? {
            return Ok(());
        }
        match self.state.delete_sandbox().await {
            Ok(()) => Ok(()),
            Err(error) => {
                self.state.abort_shutdown()?;
                Err(error)
            }
        }
    }
}

#[async_trait]
impl OperationExecutionControl for E2bOperationBackend {
    async fn begin_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.state.ensure_active()?;
        let mut lifecycle = self.state.lifecycle.lock().unwrap();
        if lifecycle.phase != Phase::Active {
            return Err(OperationError::Transport {
                message: "E2B sandbox is closing".into(),
            });
        }
        self.state.execution.begin_turn(turn_id)?;
        lifecycle.turn = Some(turn_id.into());
        self.state.start_renewal(&mut lifecycle);
        Ok(())
    }
    fn block_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.state.execution.block_turn(turn_id);
        Ok(())
    }
    async fn cancel_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.state.execution.drain(turn_id, false).await
    }
    async fn finish_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        let result = self.state.execution.drain(turn_id, true).await;
        let mut lifecycle = self.state.lifecycle.lock().unwrap();
        if lifecycle.turn.as_deref() == Some(turn_id) {
            lifecycle.turn = None;
            if lifecycle.users == 0 {
                self.state.lease_changed.notify_one();
            }
        }
        result.and_then(|()| self.state.lease_status())
    }
}

pub(crate) fn normalize_backend_path(path: &Path) -> Result<BackendPath, OperationError> {
    if !path.is_absolute() {
        return Err(OperationError::InvalidPath {
            message: format!("path must be absolute: {}", path.display()),
        });
    }

    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::RootDir => normalized.push(Path::new("/")),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    return Err(OperationError::InvalidPath {
                        message: format!("path escapes root: {}", path.display()),
                    });
                }
            }
            Component::Normal(part) => normalized.push(part),
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
        }
    }

    let text = normalized
        .to_str()
        .ok_or_else(|| OperationError::InvalidPath {
            message: format!("path is not valid utf-8: {}", normalized.display()),
        })?;
    Ok(BackendPath(text.to_string()))
}

pub(crate) fn shell_quote(value: &str) -> String {
    if value.is_empty() {
        return "''".to_string();
    }
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub(crate) fn join_url(base: &str, path: &str) -> String {
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    )
}

pub(crate) fn envd_host(port: u16, sandbox_id: &str, domain: &str) -> String {
    format!("{port}-{sandbox_id}.{domain}")
}

pub(crate) async fn http_error(context: &str, response: reqwest::Response) -> OperationError {
    let status = response.status();
    let E2bFailure { message, .. } = E2bFailure::from_response(context, response).await;
    match status {
        StatusCode::NOT_FOUND => OperationError::NotFound { path: message },
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            OperationError::PermissionDenied { path: message }
        }
        _ => OperationError::Transport { message },
    }
}

pub(crate) async fn connect_json<T: serde::de::DeserializeOwned>(
    state: &E2bBackendState,
    path: &str,
    body: Value,
) -> Result<T, OperationError> {
    let _lease = state.lease_use();
    let started_at = Instant::now();
    let request = state
        .envd_request(Method::POST, path)
        .header("Connect-Protocol-Version", "1")
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .json(&body);
    let context = format!("failed to call e2b envd {path}");
    let response = match path {
        "/filesystem.Filesystem/Stat" => send_replayable(request, "envd_stat", &context).await,
        _ => request
            .send()
            .await
            .map_err(|error| E2bFailure::from_reqwest(&context, error)),
    }
    .map_err(|failure| {
        failure.log(
            "envd_json",
            Some(state.sandbox_id.as_str()),
            None,
            started_at.elapsed().as_millis(),
        );
        OperationError::Transport {
            message: failure.message,
        }
    })?;

    if !response.status().is_success() {
        return Err(http_error(path, response).await);
    }

    response
        .json::<T>()
        .await
        .map_err(|error| OperationError::Transport {
            message: E2bFailure::from_reqwest(
                &format!("failed to decode e2b envd {path} response"),
                error,
            )
            .message,
        })
}
