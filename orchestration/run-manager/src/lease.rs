//! Run lease maintenance alongside the worker's asynchronous operations.
use std::{sync::Arc, time::Duration};

use orchestration_contract::execution::{
    BackendError, CallContext, Capability, ExecutionBackend, MutationContext, MutationResult,
    OperationIdentity, OperationResolution, RenewRunLeaseRequest,
};
use tokio::{
    sync::oneshot,
    task::JoinHandle,
    time::{interval_at, timeout, Instant, MissedTickBehavior},
};

use crate::Result;

const METHOD: &str = "host.renew_run_lease";

type LeaseError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) struct LeaseMonitor {
    stop: oneshot::Sender<()>,
    failed: oneshot::Receiver<LeaseError>,
    task: JoinHandle<()>,
}

impl LeaseMonitor {
    pub(crate) async fn failure(&mut self) -> LeaseError {
        (&mut self.failed)
            .await
            .unwrap_or_else(|_| "run lease monitor stopped".into())
    }

    pub(crate) async fn stop(mut self) -> Result<()> {
        let _ = self.stop.send(());
        self.task.await?;
        match self.failed.try_recv() {
            Ok(error) => Err(error),
            Err(_) => Ok(()),
        }
    }
}

pub(crate) struct Heartbeat {
    backend: Arc<dyn ExecutionBackend>,
    context: CallContext,
    ttl_ms: u64,
    period: Duration,
    next: Instant,
    sequence: u64,
    enabled: bool,
}

impl Heartbeat {
    pub(crate) async fn start(
        backend: Arc<dyn ExecutionBackend>,
        mut context: CallContext,
        ttl_ms: u64,
    ) -> Result<Self> {
        let enabled = backend
            .capabilities()
            .capabilities
            .contains(&Capability::RenewRunLease);
        let interval_ms = (ttl_ms / 6).max(1);
        let period = Duration::from_millis(interval_ms);
        context.timeout_ms = Some(
            context
                .timeout_ms
                .map_or(interval_ms, |ms| ms.min(interval_ms)),
        );
        let mut heartbeat = Self {
            backend,
            context,
            ttl_ms,
            period,
            next: Instant::now() + period,
            sequence: 0,
            enabled,
        };
        if enabled {
            heartbeat.renew().await?;
        }
        Ok(heartbeat)
    }

    pub(crate) fn monitor(self) -> Option<LeaseMonitor> {
        if !self.enabled {
            return None;
        }
        let (stop, shutdown) = oneshot::channel();
        let (report, failed) = oneshot::channel();
        let task = tokio::spawn(async move {
            if let Err(error) = self.run(shutdown).await {
                let _ = report.send(error);
            }
        });
        Some(LeaseMonitor { stop, failed, task })
    }

    async fn run(mut self, mut shutdown: oneshot::Receiver<()>) -> Result<()> {
        let mut tick = interval_at(self.next, self.period);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => return Ok(()),
                _ = tick.tick() => {}
            }
            // Stop between renewals so an active mutation can finish or reconcile.
            self.renew().await?;
        }
    }

    async fn renew(&mut self) -> Result<()> {
        self.sequence += 1;
        let operation = OperationIdentity {
            run_id: self.context.run_id.clone(),
            method: METHOD.into(),
            idempotency_key: format!("manager-lease-{}", self.sequence),
        };
        // A worker never resumes a previous owner's lease. The backend keeps
        // each renewal's operation record for same-key reconciliation.
        let request = RenewRunLeaseRequest {
            context: MutationContext {
                call: self.context.clone(),
                idempotency_key: operation.idempotency_key.clone(),
            },
            ttl_ms: self.ttl_ms,
        };
        let deadline = Duration::from_millis(self.context.timeout_ms.expect("bounded heartbeat"));
        let reason = match timeout(deadline, self.backend.renew_run_lease(request)).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(error @ BackendError::Rejected { .. })) => error.to_string(),
            _ => match timeout(
                deadline,
                self.backend
                    .reconcile(self.context.clone(), operation.clone()),
            )
            .await
            {
                Ok(Ok(OperationResolution::Succeeded(MutationResult::RenewRunLease(_)))) => {
                    return Ok(())
                }
                Ok(Ok(OperationResolution::Rejected { code, message })) => {
                    BackendError::Rejected { code, message }.to_string()
                }
                Ok(Ok(resolution)) => {
                    format!("renewal unconfirmed after reconciliation: {resolution:?}")
                }
                Ok(Err(error)) => format!("renewal unconfirmed: reconciliation failed: {error}"),
                Err(_) => "renewal unconfirmed: reconciliation timed out".into(),
            },
        };
        Err(format!("run lease renewal failed ({operation:?}): {reason}").into())
    }
}
