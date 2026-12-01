use crate::{SecurityContext, SessionApplication, SessionLeaseTable};
use session_contract::SessionLeaseClaim;
use std::sync::Arc;

pub use platform_execution::maintenance::OrphanReaperConfig;

pub fn spawn_orphan_reaper(
    app: SessionApplication,
    lease_table: Arc<SessionLeaseTable>,
) -> tokio::task::JoinHandle<()> {
    spawn_orphan_reaper_with_config(app, lease_table, OrphanReaperConfig::default())
}

pub fn spawn_orphan_reaper_with_config(
    app: SessionApplication,
    lease_table: Arc<SessionLeaseTable>,
    config: OrphanReaperConfig,
) -> tokio::task::JoinHandle<()> {
    platform_execution::maintenance::spawn_orphan_reaper(lease_table, config, move |runtime_id| {
        let app = app.clone();
        async move {
            let ctx = SecurityContext::new("system:orphan-reaper");
            app.close(&ctx, &runtime_id, SessionLeaseClaim::default())
                .await
                .map(|_| ())
        }
    })
}
