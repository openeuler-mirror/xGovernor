pub use platform_execution::lease::{
    ClockSkew, LeaseAcquireOutcome, LeaseCheckFailure, REAPER_INTERVAL, STALE_LEASE_THRESHOLD_MS,
};
pub use platform_execution::lease::{
    ExecutionLease as SessionLease, ExecutionLeaseTable as SessionLeaseTable,
    ORPHAN_THRESHOLD_MS as ORPHAN_SESSION_THRESHOLD_MS,
};

/// Prefix for daemon-internal principal ids (cron / hooks / channel ingress).
/// Daemon principals are meant to be cooperative background callers trusted
/// not to race user turns, distinguished from real `client_id`s by this
/// prefix rather than the old implicit `client_id = None` bypass (which was
/// unauditable — any caller who omitted `client_id` got the same silent
/// pass).
///
/// Carried over from the pre-split xiaoO design (see `[[xiaoo-two-repo-split]]`
/// in project memory) along with [`is_daemon_principal`] and the
/// `daemon_*_principal` builders below. Their only would-be callers —
/// `session/server/src/cron/`, `httpserver/action_sink.rs`,
/// `httpserver/channel_ingress.rs` — import from the old `xiaoo_shared::gateway`
/// crate, not this one, and are not wired into `session/server`'s module tree at
/// all (`httpserver/mod.rs`: "the former monolithic runtime router is no
/// longer part of the active workspace"). This crate's actual lease check
/// (`SessionApplication::check_lease_holder` /
/// `SessionLeaseTable::check_holder`) does not special-case this prefix
/// today — a `client_id` built with it is checked exactly like any other.
pub const DAEMON_PRINCIPAL_PREFIX: &str = "daemon:";

/// Whether `client_id` is a daemon-internal principal, by prefix only. Not
/// currently called by anything in this crate — see the caveat on
/// [`DAEMON_PRINCIPAL_PREFIX`]. If/when a real daemon-principal bypass is
/// wired into `check_lease_holder`, that bypass should emit its own
/// `tracing` event (mirroring `application::audit_log`'s target = "audit"
/// convention) rather than relying on this doc comment's word for it.
pub fn is_daemon_principal(client_id: &str) -> bool {
    client_id.starts_with(DAEMON_PRINCIPAL_PREFIX)
}

/// Build a daemon-internal principal id from its `suffix`.
fn daemon_principal(suffix: &str) -> String {
    format!("{DAEMON_PRINCIPAL_PREFIX}{suffix}")
}

/// Principal id for the cron scheduler's daemon-internal turns.
pub fn daemon_cron_principal() -> String {
    daemon_principal("cron")
}

/// Principal id for a hook action's daemon-internal turn.
pub fn daemon_hook_principal(hook_id: &str) -> String {
    daemon_principal(&format!("hook:{hook_id}"))
}

/// Principal id for a channel-ingress daemon-internal turn.
pub fn daemon_channel_principal(channel_id: &str) -> String {
    daemon_principal(&format!("channel:{channel_id}"))
}
