//! HTTP transport assembly.
//!
//! The former monolithic runtime router is no longer part of the active
//! workspace: its xiaoO-specific dependencies were removed with the old app
//! surface. New protocol-native session traffic is assembled through
//! [`router::create_router`], and the actual session handlers live in
//! [`session`]. This keeps route composition separate from wire handlers.

pub mod auth;
pub mod mcts;
pub mod mcts_context;
pub mod mcts_host;
pub mod mcts_materialize;
pub mod mcts_root_state;
pub mod response;
pub mod router;
pub mod session;

pub use auth::ServiceToken;
pub use mcts::{mcts_router, MctsHttpState, MctsLaunchConfig};
pub use router::create_router;
pub use session::{session_router, SessionHttpState};
