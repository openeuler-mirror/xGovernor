use platform_agent_pi::{PiEnvironment, PiRuntime};
use platform_agent_xiaoo::{XiaooEnvironment, XiaooRuntime};
use platform_contracts_sandbox::{ProviderControlError, ProviderKind};
use platform_deployment::credential::{resolve_credential_ref, CredentialPurpose};
use platform_sandbox::docker::{DockerConfig, DockerProvider};
use platform_sandbox::e2b::E2bProvider;
use platform_sandbox::quota::{InstanceManager, InstanceManagerConfig};
use platform_sandbox::{ProviderInstanceLedger, SqliteProviderInstanceLedger};
use session_core::{
    spawn_orphan_reaper_with_config, spawn_reclaim_sweeper_with_config, Clock, OrphanReaperConfig,
    ReclaimSweeperConfig, RuntimeIdGenerator, RuntimeRegistration, SessionApplication,
    SessionEnvironment, SessionLeaseTable, SqliteSessionRepository, TurnIdGenerator,
};
use session_server::httpserver::deployment::{is_https_endpoint, SessionDeployment};
use session_server::{create_router, ServiceToken, SessionHttpState};
use std::collections::HashMap;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

const FORCED_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

const DEFAULT_MAX_SANDBOXES_GLOBAL: usize = 1024;

fn configured_sandbox_limit(name: &str, default: usize) -> usize {
    let invalid = || {
        eprintln!(
            "refusing to start: {name} must be an integer between 1 and {}",
            u32::MAX
        );
        std::process::exit(1);
    };
    match std::env::var(name) {
        Ok(value) => match value.parse::<u32>() {
            Ok(limit) if limit > 0 => limit as usize,
            _ => invalid(),
        },
        Err(std::env::VarError::NotPresent) => default,
        Err(std::env::VarError::NotUnicode(_)) => invalid(),
    }
}

fn configured_duration_secs(name: &str, default_secs: u64) -> Duration {
    match std::env::var(name) {
        Ok(value) => match value.parse::<u64>() {
            Ok(secs) if secs > 0 => Duration::from_secs(secs),
            _ => {
                tracing::warn!(variable = name, value = %value, default_secs, "invalid positive duration; using default");
                Duration::from_secs(default_secs)
            }
        },
        Err(_) => Duration::from_secs(default_secs),
    }
}

fn open_provider_ledger(db_path: &Path, backend_id: &str) -> Arc<dyn ProviderInstanceLedger> {
    Arc::new(SqliteProviderInstanceLedger::open(db_path).unwrap_or_else(|error| {
        eprintln!(
            "refusing to start: failed to open {backend_id} provider-instance ledger at {}: {error}",
            db_path.display()
        );
        std::process::exit(1);
    }))
}

fn warn_docker_recovery(image: &str, error: &ProviderControlError) {
    if matches!(error, ProviderControlError::NotFound { resource_ref } if resource_ref == image) {
        tracing::warn!(%image, "Docker unavailable: tool image is missing locally; provision the image or set XGOVERNOR_DOCKER_IMAGE to an installed image");
    } else {
        tracing::warn!(%error, "Docker unavailable or recovery pending");
    }
}

fn new_docker_recovery_error(
    last_error: &mut Option<ProviderControlError>,
    result: Result<(), ProviderControlError>,
) -> Option<&ProviderControlError> {
    let error = result.err();
    if *last_error == error {
        return None;
    }
    *last_error = error;
    last_error.as_ref()
}

fn build_e2b_instance_manager(
    db_path: &Path,
    deployment: &SessionDeployment,
) -> Arc<InstanceManager> {
    let config = InstanceManagerConfig::new(configured_sandbox_limit(
        "XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL",
        DEFAULT_MAX_SANDBOXES_GLOBAL,
    ));
    tracing::info!(
        max_sandboxes_global = config.max_sandboxes_global,
        "configured E2B sandbox limits"
    );
    let deployments = deployment.provider_deployments("e2b");
    let cleanup_options = deployments
        .first()
        .map(|entry| entry.options.clone())
        .unwrap_or(serde_json::Value::Null);
    let provider = Arc::new(E2bProvider::new().with_cleanup_options(cleanup_options));
    Arc::new(
        InstanceManager::new(
            provider.clone(),
            provider,
            open_provider_ledger(db_path, "e2b"),
            ProviderKind("e2b".into()),
            config,
        )
        .with_deployments(deployments),
    )
}

/// Reconciles `manager` against its ledger (`InstanceManager::reconcile` —
/// see `apps/runtime-mock`'s own startup-reconcile usage for why this must
/// run once before a manager serves real traffic) and spawns
/// its pending-release retry loop. Exits the process on a reconcile failure,
/// matching the fail-closed treatment `SqliteSessionRepository::open` above
/// already gets: a `InstanceManager` that can't be trusted to agree with its
/// own ledger at startup must not silently serve traffic with stale
/// quota/registry state. Returns the retry loop's `JoinHandle` so `main` can
/// keep it alive for the process's lifetime (dropping it does not stop the
/// loop, but the binding must still outlive `main`'s local scope — same
/// convention as `_orphan_reaper`/`_stream_sweeper` below).
async fn reconcile_and_spawn_retry_loop(
    label: &str,
    manager: &Arc<InstanceManager>,
) -> tokio::task::JoinHandle<()> {
    if let Err(error) = manager.reconcile().await {
        eprintln!(
            "refusing to start: failed to reconcile '{label}' provider-instance ledger: {error}"
        );
        std::process::exit(1);
    }
    Arc::clone(manager).spawn_retry_loop()
}

fn xgovernor_data_dir() -> std::path::PathBuf {
    if let Ok(dir) = std::env::var("XGOVERNOR_DATA_DIR") {
        return std::path::PathBuf::from(dir);
    }
    dirs::home_dir()
        .map(|home| home.join(".xgovernor"))
        .unwrap_or_else(|| std::env::temp_dir().join(".xgovernor"))
}

fn xgovernor_db_path() -> std::path::PathBuf {
    xgovernor_data_dir().join("xgovernor.db")
}

fn xgovernor_pi_session_root() -> std::path::PathBuf {
    xgovernor_data_dir().join("pi-sessions")
}

fn install_logging(data_dir: &Path) -> Option<tracing_appender::non_blocking::WorkerGuard> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    // Default `SystemTime` timer (RFC3339 UTC) instead of the chrono-backed
    // `ChronoLocal`: keeping chrono in the tree dragged in
    // iana-time-zone → android_system_properties, which the local crates.io
    // mirror fails to serve. Timestamps are now UTC rather than local-time
    // with offset; the format is otherwise equivalent.
    let stderr_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal());

    let log_dir = data_dir.join("logs");
    let mut file_guard = None;
    let file_layer = match std::fs::create_dir_all(&log_dir) {
        Ok(()) => {
            let file_appender = tracing_appender::rolling::daily(&log_dir, "xg-server.log");
            let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
            file_guard = Some(guard);
            Some(
                tracing_subscriber::fmt::layer()
                    .with_writer(non_blocking)
                    .with_ansi(false),
            )
        }
        Err(error) => {
            eprintln!(
                "xg-server: cannot create log directory {} ({error}); logging to stderr only",
                log_dir.display()
            );
            None
        }
    };

    tracing_subscriber::registry()
        .with(filter)
        .with(stderr_layer)
        .with(file_layer)
        .init();

    if file_guard.is_some() {
        tracing::info!(
            dir = %log_dir.display(),
            "file logging enabled (xg-server.log.<date>, daily rolling)"
        );
    }

    file_guard
}

/// Wall-clock `Clock` plus UUID-backed id generators, bundled behind one
/// type since none of them carry state beyond `std`/`uuid`.
struct SystemClockAndUuidIds;

impl TurnIdGenerator for SystemClockAndUuidIds {
    fn next_turn_id(&self) -> String {
        format!("turn-{}", uuid::Uuid::new_v4())
    }
}

impl RuntimeIdGenerator for SystemClockAndUuidIds {
    fn next_runtime_id(&self) -> String {
        format!("runtime-{}", uuid::Uuid::new_v4())
    }
}

impl Clock for SystemClockAndUuidIds {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock is before the unix epoch")
            .as_millis() as u64
    }
}

/// Resolves on SIGINT or SIGTERM; graceful shutdown drains in-flight requests.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install the ctrl_c signal handler");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install the SIGTERM signal handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

/// Outcome of [`wait_for_shutdown`]. Kept as data rather than having that
/// function call `tracing`/`std::process::exit` directly, so the shutdown
/// orchestration itself stays testable — `main` is the only caller that
/// turns this into logging and (for [`ShutdownOutcome::TimedOut`]) a forced
/// process exit.
enum ShutdownOutcome {
    /// The listener stopped accepting new connections and finished
    /// draining every in-flight request before the forced-exit deadline.
    Drained,
    /// The `axum::serve(..)` future returned an error
    /// (e.g. the underlying `TcpListener::accept` failed).
    ServerError(std::io::Error),
    /// The task driving the server panicked.
    ServerTaskPanicked(tokio::task::JoinError),
    /// [`FORCED_SHUTDOWN_TIMEOUT`] elapsed before the servers finished
    /// draining — `main` force-exits on this outcome.
    TimedOut,
}

/// Signals the listener, then waits up to `forced_timeout` for in-flight
/// requests to drain before reporting [`ShutdownOutcome::TimedOut`].
///
/// Generic over `shutdown_signal` (rather than always being the real
/// [`shutdown_signal`] function) so tests can trigger shutdown deterministically
/// instead of sending the process a real OS signal.
async fn wait_for_shutdown<S>(
    shutdown_signal: S,
    shutdown_tx: tokio::sync::broadcast::Sender<()>,
    server: tokio::task::JoinHandle<Result<(), std::io::Error>>,
    forced_timeout: Duration,
) -> ShutdownOutcome
where
    S: std::future::Future<Output = ()>,
{
    shutdown_signal.await;
    tracing::info!(
        drain_timeout_secs = forced_timeout.as_secs(),
        "shutdown signal received; no longer accepting new connections, draining in-flight requests"
    );
    let _ = shutdown_tx.send(());

    match tokio::time::timeout(forced_timeout, server).await {
        Ok(Ok(Ok(()))) => ShutdownOutcome::Drained,
        Ok(Ok(Err(error))) => ShutdownOutcome::ServerError(error),
        Ok(Err(join_error)) => ShutdownOutcome::ServerTaskPanicked(join_error),
        Err(_) => ShutdownOutcome::TimedOut,
    }
}

fn hosted_worker_paths(
    home: Option<&Path>,
    server: &Path,
    config: Option<PathBuf>,
    worker: Option<PathBuf>,
) -> std::io::Result<Option<(PathBuf, PathBuf)>> {
    let explicit = config.is_some() || worker.is_some();
    let config = config.or_else(|| home.map(|home| home.join(".config/xg-go/config.json")));
    let Some(config) = config else {
        return if explicit {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "set XG_GO_CONFIG to the worker configuration path",
            ))
        } else {
            Ok(None)
        };
    };
    if !explicit && !config.try_exists()? {
        return Ok(None);
    }
    let worker = worker.unwrap_or_else(|| {
        let sibling = server.with_file_name("xg-go");
        if sibling.is_file() {
            sibling
        } else {
            home.map_or(sibling, |home| home.join(".local/share/xg-go/bin/xg-go"))
        }
    });
    if !explicit && !worker.is_file() {
        tracing::warn!(path = %worker.display(), "xg-go worker installation is unavailable");
        return Ok(None);
    }
    Ok(Some((config, worker)))
}

fn configured_hosted_runs(
    state: SessionHttpState,
    database: &std::path::Path,
) -> Result<SessionHttpState, Box<dyn std::error::Error + Send + Sync>> {
    use session_server::run_entry::SessionRunApplication;

    let Some((config, executable)) = hosted_worker_paths(
        dirs::home_dir().as_deref(),
        &std::env::current_exe()?,
        std::env::var_os("XG_GO_CONFIG").map(PathBuf::from),
        std::env::var_os("XG_GO_EXECUTABLE").map(PathBuf::from),
    )?
    else {
        return Ok(state);
    };
    let workspace_roots = std::env::var_os("XG_GO_WORKSPACE_ROOTS")
        .map(|roots| std::env::split_paths(&roots).collect())
        .unwrap_or_default();
    let origin = std::env::var("XG_GO_ALLOWED_ORIGIN").ok();
    if let Some(origin) = &origin {
        let url = reqwest::Url::parse(origin)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.origin().ascii_serialization() != *origin
        {
            return Err("XG_GO_ALLOWED_ORIGIN must be an HTTP(S) origin".into());
        }
    }
    let app = Arc::new(SessionRunApplication::open(
        state.application().clone(),
        &config,
        executable,
        database,
        workspace_roots,
    )?);
    let _progress = app.spawn();
    Ok(state.with_hosted_runs(app, origin))
}

#[tokio::main]
async fn main() {
    if std::env::args_os().any(|arg| arg == "--pi-worker") {
        if let Err(error) = platform_agent_pi::run_worker_from_env().await {
            eprintln!("Pi worker failed: {error}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(error) = session_server::httpserver::mcts_context::validate_model_config() {
        eprintln!("refusing to start: {error}");
        std::process::exit(1);
    }
    let _log_guard = install_logging(&xgovernor_data_dir());

    let bind_addr =
        std::env::var("XGOVERNOR_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8787".to_string());
    let token = std::env::var("XGOVERNOR_BEARER_TOKEN")
        .map_err(|_| "XGOVERNOR_BEARER_TOKEN is required")
        .and_then(ServiceToken::new)
        .unwrap_or_else(|error| {
            eprintln!("refusing to start: {error}");
            std::process::exit(1);
        });
    let default_workspace_root = std::env::var("XGOVERNOR_DEFAULT_WORKSPACE_ROOT")
        .unwrap_or_else(|_| std::env::temp_dir().to_string_lossy().into_owned());

    let deployment = Arc::new(SessionDeployment::from_env().unwrap_or_else(|error| {
        eprintln!("refusing to start: {error}");
        std::process::exit(1);
    }));
    let db_path = xgovernor_db_path();
    let session_repository = SqliteSessionRepository::open(&db_path).unwrap_or_else(|error| {
        eprintln!(
            "refusing to start: failed to open session repository at {}: {error}",
            db_path.display()
        );
        std::process::exit(1);
    });

    let session_configured = deployment.model_configuration_error().is_none();
    if let Some(message) = deployment.template_configuration_error() {
        tracing::warn!("{message}");
    }

    if let Some(message) = deployment.docker_template_configuration_error() {
        tracing::warn!("{message}");
    }

    let mut runtime_managers: HashMap<String, Arc<InstanceManager>> = HashMap::new();
    let e2b_configured = session_configured
        && deployment.has_e2b_templates()
        && std::env::var("E2B_API_URL").is_ok_and(|url| is_https_endpoint(&url))
        && resolve_credential_ref("env:E2B_API_KEY", CredentialPurpose::E2b).is_ok();
    let _e2b_retry_loop = if e2b_configured {
        let e2b_manager = build_e2b_instance_manager(&db_path, &deployment);
        let retry_loop = reconcile_and_spawn_retry_loop("e2b", &e2b_manager).await;
        runtime_managers.insert("e2b".to_string(), e2b_manager);
        Some(retry_loop)
    } else {
        tracing::info!("E2B sessions require an explicit E2B_API_URL, E2B_API_KEY, and XGOVERNOR_E2B_TEMPLATES");
        None
    };

    let (docker_snapshots, _docker_retry_loop) = if let Some(image) = deployment
        .docker_preflight_image()
        .filter(|_| session_configured)
    {
        let mut config = DockerConfig::from_env().expect("invalid Docker configuration");
        config.image = image.to_owned();
        if std::env::var_os("XGOVERNOR_DOCKER_STATE_DIR").is_none() {
            config.state_dir = xgovernor_data_dir().join("docker-state");
        }
        let snapshots = config.limits.snapshot_enabled;
        let max = config.limits.max_containers;
        let monitor_ms = config.limits.monitor_ms;
        let image = config.image.clone();
        let provider = Arc::new(DockerProvider::new(config).expect("invalid Docker provider"));
        let preflight = provider.preflight().await;
        let manager = Arc::new(
            InstanceManager::new(
                provider.clone(),
                provider.clone(),
                open_provider_ledger(&db_path, "docker"),
                ProviderKind("docker".into()),
                InstanceManagerConfig::new(max),
            )
            .with_deployments(deployment.provider_deployments("docker")),
        );
        let reconciliation = manager.reconcile().await;
        let mut last_error = None;
        if let Some(error) =
            new_docker_recovery_error(&mut last_error, preflight.and(reconciliation.map(|_| ())))
        {
            warn_docker_recovery(&image, error);
        }
        let recovering = manager.clone();
        let retry = tokio::spawn(async move {
            let mut delay = monitor_ms;
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                let result = async {
                    provider.preflight().await?;
                    recovering.reconcile().await?;
                    provider
                        .maintain_instances(recovering.verified_instances().await?)
                        .await?;
                    Ok::<(), ProviderControlError>(())
                }
                .await;
                recovering.retry_pending_releases_once().await;
                delay = if result.is_ok() {
                    monitor_ms
                } else {
                    (delay * 2).min(30_000)
                };
                if let Some(error) = new_docker_recovery_error(&mut last_error, result) {
                    warn_docker_recovery(&image, error);
                }
            }
        });
        runtime_managers.insert("docker".into(), manager);
        (snapshots, Some(retry))
    } else {
        (false, None)
    };

    // Snapshot the configured `backend_id`s before `PiRuntime::new` moves
    // the map — `PiEnvironment` must admit exactly the backends the
    // runtime can actually provision (and no others), so the two stay in
    // lockstep by construction.
    let configured_backend_ids: Vec<String> = runtime_managers.keys().cloned().collect();
    let pi_runtime = Arc::new(PiRuntime::new(xgovernor_pi_session_root()).unwrap_or_else(
        |error| {
            eprintln!("refusing to start: failed to initialize PiRuntime bridge: {error}");
            std::process::exit(1);
        },
    ));
    let xiaoo_runtime = Arc::new(XiaooRuntime::new());

    let mut lease_stale = configured_duration_secs("XGOVERNOR_LEASE_STALE_SECS", 45);
    let orphan_threshold = configured_duration_secs("XGOVERNOR_ORPHAN_THRESHOLD_SECS", 1_800);
    if lease_stale > orphan_threshold {
        tracing::warn!(
            lease_stale_secs = lease_stale.as_secs(),
            orphan_threshold_secs = orphan_threshold.as_secs(),
            "lease stale window exceeds orphan threshold; clamping lease stale window to the orphan threshold"
        );
        lease_stale = orphan_threshold;
    }
    let orphan_interval = configured_duration_secs("XGOVERNOR_ORPHAN_REAPER_INTERVAL_SECS", 600);
    let reclaim_interval = configured_duration_secs("XGOVERNOR_RECLAIM_SWEEP_INTERVAL_SECS", 300);
    // Validate the e2b duration knobs at startup too, so an invalid value is
    // reported when the server boots rather than only when the first e2b
    // instance is created. Defaults mirror platform_sandbox::e2b (DEFAULT_TIMEOUT_SECS,
    // ACTIVITY_REFRESH_THROTTLE); the e2b code keeps reading them itself.
    let _ = configured_duration_secs("XGOVERNOR_E2B_TIMEOUT_SECS", 3600);
    let _ = configured_duration_secs("XGOVERNOR_E2B_ACTIVITY_REFRESH_SECS", 60);
    let lease_table = Arc::new(SessionLeaseTable::with_stale_threshold_ms(
        lease_stale.as_millis().min(u64::MAX as u128) as u64,
    ));
    let pi_environment = PiEnvironment::new(
        default_workspace_root.clone(),
        configured_backend_ids.clone(),
    )
    .with_docker_snapshots(docker_snapshots);
    let xiaoo_environment = XiaooEnvironment::new(default_workspace_root, configured_backend_ids)
        .with_docker_snapshots(docker_snapshots);
    let (turn_timeout, interaction_timeout) = deployment.turn_timeouts();
    let application = SessionApplication::with_runtime_registry(
        "pi",
        [
            RuntimeRegistration::with_providers(
                pi_runtime.clone(),
                runtime_managers.clone(),
                Arc::new(SessionEnvironment::new(pi_environment).with_deployment_templates()),
            ),
            RuntimeRegistration::with_providers(
                xiaoo_runtime.clone(),
                runtime_managers.clone(),
                Arc::new(SessionEnvironment::new(xiaoo_environment).with_deployment_templates()),
            ),
        ],
        Arc::new(session_repository),
        Arc::new(SystemClockAndUuidIds),
        Arc::new(SystemClockAndUuidIds),
        Arc::new(SystemClockAndUuidIds),
    )
    .unwrap_or_else(|error| {
        eprintln!("refusing to start: invalid runtime registry: {error}");
        std::process::exit(1);
    })
    .with_deployment_policy(deployment.clone())
    .with_turn_timeouts(turn_timeout, interaction_timeout)
    .with_lease_table(lease_table.clone());
    let snapshot_recovery = application.clone();
    let _snapshot_recovery = tokio::spawn(async move {
        loop {
            if let Err(error) = snapshot_recovery.reconcile_snapshot_intents().await {
                tracing::warn!(%error,"snapshot operation recovery pending");
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    });

    // Component C (docs/session_orchestration_skeleton.md): force-close any
    // session whose lease has carried no live heartbeat for over the configured threshold, so a
    // client that crashes/disappears without detach/close doesn't leak a
    // sandbox forever. Detached from the request path on purpose — dropping
    // the returned JoinHandle does not stop it (see session_core::
    // spawn_orphan_reaper's doc comment); it runs for the life of this
    // process. Deliberately NOT aborted during graceful shutdown below: it's
    // a stateless periodic sweep with nothing to hand back to a client
    // (unlike an in-flight HTTP request), so there is no drain-completeness
    // reason to stop it early — it simply stops existing when the process
    // exits, same as before this task added shutdown handling at all.
    let _orphan_reaper = spawn_orphan_reaper_with_config(
        application.clone(),
        lease_table,
        OrphanReaperConfig {
            threshold: orphan_threshold,
            interval: orphan_interval,
        },
    );

    // Providers with a client-set idle timeout (e.g. E2B) can kill a sandbox
    // with no push notification to xGovernor — the platform just stops
    // answering. This sweep periodically re-verifies every active session's
    // runtime against its provider and force-closes the ones confirmed gone
    // as `SessionStatus::Closed`, so they don't sit stuck showing
    // idle/running forever (see `session_core::spawn_reclaim_sweeper`'s doc
    // comment). Same dropped-handle convention as `_orphan_reaper` above.
    let _reclaim_sweeper = spawn_reclaim_sweeper_with_config(
        application.clone(),
        ReclaimSweeperConfig {
            interval: reclaim_interval,
        },
    );

    let stream_entry_ttl = configured_duration_secs("XGOVERNOR_STREAM_ENTRY_TTL_SECS", 30);
    let state = SessionHttpState::with_deployment(application, deployment)
        .with_provider_ledger(open_provider_ledger(&db_path, "quarantine"))
        .with_stream_entry_ttl(stream_entry_ttl);
    let state = configured_hosted_runs(state, &db_path).unwrap_or_else(|error| {
        eprintln!("refusing to start hosted run service: {error}");
        std::process::exit(1);
    });
    let _stream_sweeper = state.spawn_stream_sweeper();
    let router = create_router(state, token);
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .unwrap_or_else(|error| panic!("failed to bind listener {bind_addr}: {error}"));
    tracing::info!(addr = %bind_addr, "session service listening");

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::broadcast::channel::<()>(1);
    let shutdown = async move {
        let _ = shutdown_rx.recv().await;
    };
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .await
    });

    match wait_for_shutdown(
        shutdown_signal(),
        shutdown_tx,
        server,
        FORCED_SHUTDOWN_TIMEOUT,
    )
    .await
    {
        ShutdownOutcome::Drained => {
            tracing::info!("graceful shutdown complete; listener drained")
        }
        ShutdownOutcome::ServerError(error) => {
            tracing::error!(%error, "http server exited with an error during shutdown")
        }
        ShutdownOutcome::ServerTaskPanicked(join_error) => {
            tracing::error!(%join_error, "server task panicked during shutdown")
        }
        ShutdownOutcome::TimedOut => {
            tracing::error!(
                "graceful shutdown did not finish draining within {}s; forcing exit",
                FORCED_SHUTDOWN_TIMEOUT.as_secs()
            );
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn docker_warns_once_per_failure_until_recovery() {
        let missing = ProviderControlError::NotFound {
            resource_ref: "tool-image".into(),
        };
        let mut last_error = None;
        assert_eq!(
            new_docker_recovery_error(&mut last_error, Err(missing.clone())),
            Some(&missing)
        );
        assert!(new_docker_recovery_error(&mut last_error, Err(missing.clone())).is_none());
        assert!(new_docker_recovery_error(&mut last_error, Ok(())).is_none());
        assert_eq!(
            new_docker_recovery_error(&mut last_error, Err(missing.clone())),
            Some(&missing)
        );
    }

    #[test]
    fn hosted_runs_discover_the_default_cli_installation() {
        let directory = tempfile::tempdir().unwrap();
        let home = directory.path();
        let server = home.join("server/bin/xg-server");
        let config = home.join(".config/xg-go/config.json");
        let worker = home.join(".local/share/xg-go/bin/xg-go");
        for path in [&config, &worker] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "").unwrap();
        }
        assert_eq!(
            hosted_worker_paths(Some(home), &server, None, None).unwrap(),
            Some((config, worker))
        );
    }
}
