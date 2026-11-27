use crate::{SecurityContext, SessionApplication, SessionDomainError};
use platform_execution::maintenance::{self, ReclaimCandidates};

pub use platform_execution::maintenance::{ReclaimSweeperConfig, RECLAIM_SWEEP_INTERVAL};

pub fn spawn_reclaim_sweeper(app: SessionApplication) -> tokio::task::JoinHandle<()> {
    spawn_reclaim_sweeper_with_config(app, ReclaimSweeperConfig::default())
}

pub fn spawn_reclaim_sweeper_with_config(
    app: SessionApplication,
    config: ReclaimSweeperConfig,
) -> tokio::task::JoinHandle<()> {
    let list = app.clone();
    let probe = app.clone();
    maintenance::spawn_reclaim_sweeper(
        config,
        move |limit| {
            let app = list.clone();
            async move {
                let page = app.list_active_sessions_for_reclaim_sweep(limit).await?;
                Ok::<_, SessionDomainError>(ReclaimCandidates {
                    total_active: page.total_active as usize,
                    instance_ids: page.sessions.into_iter().map(|r| r.runtime_id).collect(),
                })
            }
        },
        move |runtime_id| {
            let app = probe.clone();
            async move {
                let ctx = SecurityContext::new("system:reclaim-sweeper");
                app.check_alive(&ctx, &runtime_id).await
            }
        },
        move |runtime_id| {
            let app = app.clone();
            async move {
                let ctx = SecurityContext::new("system:reclaim-sweeper");
                app.reclaim(&ctx, &runtime_id).await.map(|_| ())
            }
        },
    )
}
