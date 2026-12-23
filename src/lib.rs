//! Cancellation-safe, two-phase streaming LLM token and micro-dollar quota middleware
//! for Tower, Axum, Hyper, and Tonic.
//!
//! See `docs/tower_token_quota_architecture_blueprint.md` for the full architecture
//! specification and phased implementation plan.

pub mod body;
pub mod error;
pub mod lease;
pub mod observer;
#[cfg(feature = "sse")]
pub mod parser;
pub mod policy;
pub mod store;
pub mod tower;
pub mod units;
