use crate::lease::{current_time_ms, ExecutionLeaseTable, ORPHAN_THRESHOLD_MS, REAPER_INTERVAL};
use std::{fmt::Display, future::Future, sync::Arc, time::Duration};
use tokio::task::JoinHandle;

#[derive(Debug, Clone, Copy)]
pub struct OrphanReaperConfig {
    pub threshold: Duration,
    pub interval: Duration,
}

impl Default for OrphanReaperConfig {
    fn default() -> Self {
        Self {
            threshold: Duration::from_millis(ORPHAN_THRESHOLD_MS),
            interval: REAPER_INTERVAL,
        }
    }
}

pub const RECLAIM_SWEEP_INTERVAL: Duration = Duration::from_secs(300);
const RECLAIM_SWEEP_MAX_CANDIDATES: usize = 10_000;

#[derive(Debug, Clone, Copy)]
pub struct ReclaimSweeperConfig {
    pub interval: Duration,
}

impl Default for ReclaimSweeperConfig {
    fn default() -> Self {
        Self {
            interval: RECLAIM_SWEEP_INTERVAL,
        }
    }
}

/// Reap stale entries in the lease table supplied by the instance owner.
/// The caller closes the instance through its normal lease-checked path.
pub fn spawn_orphan_reaper<Close, CloseFuture, Error>(
    lease_table: Arc<ExecutionLeaseTable>,
    config: OrphanReaperConfig,
    close: Close,
) -> JoinHandle<()>
where
    Close: Fn(String) -> CloseFuture + Send + 'static,
    CloseFuture: Future<Output = Result<(), Error>> + Send,
    Error: Display,
{
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(config.interval);
        ticker.tick().await;
        let threshold_ms = config.threshold.as_millis().min(u64::MAX as u128) as u64;
        loop {
            ticker.tick().await;
            let Ok(now) = current_time_ms() else {
                tracing::error!("orphan reaper sweep skipped: wall clock is before UNIX_EPOCH");
                continue;
            };
            for (instance_id, holder_client_id, last_heartbeat_ms) in lease_table.snapshot().await {
                if now.saturating_sub(last_heartbeat_ms) <= threshold_ms {
                    continue;
                }
                if lease_table.has_live_lease(&instance_id, threshold_ms).await {
                    tracing::debug!(%instance_id, "orphan reaper found a live lease");
                    continue;
                }
                match close(instance_id.clone()).await {
                    Ok(()) => tracing::warn!(
                        %instance_id, %holder_client_id, last_heartbeat_ms, threshold_ms,
                        "orphan reaper closed an execution instance with an expired lease"
                    ),
                    Err(error) => {
                        tracing::warn!(%instance_id, %error, "orphan reaper close failed")
                    }
                }
            }
        }
    })
}

pub struct ReclaimCandidates {
    pub instance_ids: Vec<String>,
    pub total_active: usize,
}

/// Sweep the caller's active instances. Reclaim only after liveness is known
/// to be false. A failed probe leaves the entry eligible for a future sweep.
pub fn spawn_reclaim_sweeper<List, ListFuture, Probe, ProbeFuture, Reclaim, ReclaimFuture, Error>(
    config: ReclaimSweeperConfig,
    list: List,
    probe: Probe,
    reclaim: Reclaim,
) -> JoinHandle<()>
where
    List: Fn(usize) -> ListFuture + Send + 'static,
    ListFuture: Future<Output = Result<ReclaimCandidates, Error>> + Send,
    Probe: Fn(String) -> ProbeFuture + Send + 'static,
    ProbeFuture: Future<Output = Result<bool, Error>> + Send,
    Reclaim: Fn(String) -> ReclaimFuture + Send + 'static,
    ReclaimFuture: Future<Output = Result<(), Error>> + Send,
    Error: Display + Send,
{
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(config.interval);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let candidates = match list(RECLAIM_SWEEP_MAX_CANDIDATES).await {
                Ok(candidates) => candidates,
                Err(error) => {
                    tracing::warn!(%error, "reclaim sweep failed to list active instances");
                    continue;
                }
            };
            if candidates.total_active > candidates.instance_ids.len() {
                tracing::warn!(
                    total_active = candidates.total_active,
                    fetched = candidates.instance_ids.len(),
                    limit = RECLAIM_SWEEP_MAX_CANDIDATES,
                    "reclaim sweep candidate cap exceeded"
                );
            }
            for instance_id in candidates.instance_ids {
                match probe(instance_id.clone()).await {
                    Ok(true) => tracing::debug!(%instance_id, "reclaim sweep confirmed liveness"),
                    Ok(false) => match reclaim(instance_id.clone()).await {
                        Ok(()) => {
                            tracing::warn!(%instance_id, "reclaim sweep closed a missing instance")
                        }
                        Err(error) => {
                            tracing::warn!(%instance_id, %error, "reclaim sweep failed to close instance")
                        }
                    },
                    Err(error) => {
                        tracing::debug!(%instance_id, %error, "reclaim sweep could not confirm liveness")
                    }
                }
            }
        }
    })
}
