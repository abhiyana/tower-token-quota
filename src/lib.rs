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

pub use error::QuotaError;
pub use lease::LeaseGuard;
#[cfg(feature = "metrics")]
pub use observer::MetricsObserver;
pub use observer::{NoopObserver, QuotaObserver, SettleEvent, TerminationReason};
pub use policy::{BudgetLedgerSpec, BudgetPeriod, QuotaPolicy, RateLimitSpec, ScopeKey};
#[cfg(feature = "memory")]
pub use store::memory::{Clock, MemoryStore, MockClock, SystemClock};
pub use store::{Grant, LeaseId, QuotaStore, Rejection, ScopedPolicy};
pub use units::{ModelPricing, QuotaUnits, TokenUsage};
