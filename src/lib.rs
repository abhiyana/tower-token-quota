//! Cancellation-safe, two-phase streaming LLM token and micro-dollar quota middleware
//! for Tower, Axum, Hyper, and Tonic.
//!
//! See `docs/tower_token_quota_architecture_blueprint.md` for the full architecture
//! specification and phased implementation plan.

pub mod body;
pub mod error;
pub mod lease;
pub mod observer;
pub mod parser;
pub mod policy;
pub mod store;
pub mod tower;
pub mod units;

pub use body::{MeteredBody, MeteredBodyConfig, MeteredBodyError, MidStreamAction};
pub use error::QuotaError;
pub use lease::LeaseGuard;
#[cfg(feature = "metrics")]
pub use observer::MetricsObserver;
pub use observer::{NoopObserver, QuotaObserver, SettleEvent, TerminationReason};
#[cfg(feature = "sse")]
pub use parser::anthropic::AnthropicParser;
#[cfg(feature = "tiktoken")]
pub use parser::estimator::TiktokenEstimator;
pub use parser::estimator::{ByteRatioEstimator, TokenEstimator};
#[cfg(feature = "sse")]
pub use parser::gemini::GeminiParser;
#[cfg(feature = "sse")]
pub use parser::openai::OpenAiParser;
pub use parser::{ByteRatioParser, UsageParser};
pub use policy::{BudgetLedgerSpec, BudgetPeriod, QuotaPolicy, RateLimitSpec, ScopeKey};
#[cfg(feature = "memory")]
pub use store::memory::{Clock, MemoryStore, MockClock, SystemClock};
pub use store::{Grant, LeaseId, QuotaStore, Rejection, ScopedPolicy};
pub use tower::key::{
    ExtractionError, FnPolicyResolver, FnScopeExtractor, HeaderPartsEstimator,
    HeaderScopeExtractor, ModelMapPricingResolver, ParserFactory, PartsEstimator, PolicyResolver,
    PreFlightEstimate, PricingResolver, ProviderFormat, ScopeExtractor, StaticPolicyResolver,
    StaticPricingResolver, StaticScopeExtractor,
};
pub use tower::response::{QuotaBody, ResponseHeaderMode};
#[cfg(feature = "json")]
pub use tower::{JsonQuotaLayer, JsonQuotaService, DEFAULT_MAX_REQUEST_BYTES};
pub use tower::{FailureMode, TokenQuotaLayer, TokenQuotaService};
pub use units::{ModelPricing, QuotaUnits, TokenUsage};
