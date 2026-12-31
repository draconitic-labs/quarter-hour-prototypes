//! Process-level configuration, capture, replay, shadow, and live orchestration.
//!
//! Configuration validation and replay inspection are read-only with respect to
//! the exchange. Network and credential construction remain behind explicit
//! operator-selected commands.

pub mod capture_mode;
pub mod desktop_session;
pub mod live_mode;
pub mod live_sink;
mod manifest_identity;
pub mod preflight;
pub mod replay_mode;
