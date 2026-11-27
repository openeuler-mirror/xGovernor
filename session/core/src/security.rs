//! Trusted identity produced by server credential validation, separate from wire requests.

/// The authenticated service or an internal service principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityContext {
    pub principal: String,
}

impl SecurityContext {
    pub fn new(principal: impl Into<String>) -> Self {
        Self {
            principal: principal.into(),
        }
    }

    /// Provider ownership is bookkeeping, independent of admission limits.
    pub fn owner_ref(&self) -> String {
        self.principal.clone()
    }
}
