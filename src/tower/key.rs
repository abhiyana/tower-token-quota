//! Scope extractors, policy/pricing resolvers, and pre-flight estimators for Tower middleware.

use std::collections::HashMap;
use std::sync::Arc;

use http::header::{CONTENT_LENGTH, HeaderName};
use http::request::Parts;
use http::StatusCode;

use crate::parser::{ByteRatioParser, UsageParser};
use crate::policy::{QuotaPolicy, ScopeKey};
use crate::store::ScopedPolicy;
use crate::units::ModelPricing;

/// Error returned when [`ScopeExtractor::extract`] cannot identify a caller scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractionError {
    /// HTTP status code to return (typically `401 Unauthorized` or `400 Bad Request`).
    pub status: StatusCode,
    /// Human-readable error message serialized in the rejection JSON body.
    pub message: String,
}

impl ExtractionError {
    /// Create a `401 Unauthorized` extraction error.
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: message.into(),
        }
    }

    /// Create a `400 Bad Request` extraction error.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }
}

/// Extracts one or more hierarchical [`ScopeKey`]s from incoming HTTP request parts.
pub trait ScopeExtractor: Send + Sync + 'static {
    /// Resolve all quota scopes that must be enforced for this request.
    fn extract(&self, parts: &Parts) -> Result<Vec<ScopeKey>, ExtractionError>;
}

/// Extracts a single fixed [`ScopeKey`] for every request.
#[derive(Debug, Clone)]
pub struct StaticScopeExtractor {
    scopes: Vec<ScopeKey>,
}

impl StaticScopeExtractor {
    /// Enforce quota against a single static [`ScopeKey`].
    pub fn new(scope: ScopeKey) -> Self {
        Self {
            scopes: vec![scope],
        }
    }

    /// Enforce quota against multiple static [`ScopeKey`]s.
    pub fn multiple(scopes: Vec<ScopeKey>) -> Self {
        Self { scopes }
    }
}

impl ScopeExtractor for StaticScopeExtractor {
    fn extract(&self, _parts: &Parts) -> Result<Vec<ScopeKey>, ExtractionError> {
        Ok(self.scopes.clone())
    }
}

/// Extracts tenant (and optional user) scopes from HTTP headers.
///
/// When `user_header` is configured and present, emits both `[Org, User]` scopes sharing
/// the same `cluster_tag` so Redis Cluster multi-scope reservations co-locate on one slot.
#[derive(Debug, Clone)]
pub struct HeaderScopeExtractor {
    tenant_header: HeaderName,
    user_header: Option<HeaderName>,
    missing_status: StatusCode,
}

impl HeaderScopeExtractor {
    /// Extract a single tenant scope from `tenant_header` (e.g., `x-tenant-id` or `x-api-key`).
    pub fn new(tenant_header: HeaderName) -> Self {
        Self {
            tenant_header,
            user_header: None,
            missing_status: StatusCode::UNAUTHORIZED,
        }
    }

    /// Also extract a per-user sub-scope from `user_header` (e.g., `x-user-id`), sharing the
    /// tenant's `cluster_tag`.
    pub fn with_user_header(mut self, user_header: HeaderName) -> Self {
        self.user_header = Some(user_header);
        self
    }

    /// Override the HTTP status code returned when `tenant_header` is missing (default `401`).
    pub fn with_missing_status(mut self, status: StatusCode) -> Self {
        self.missing_status = status;
        self
    }
}

impl ScopeExtractor for HeaderScopeExtractor {
    fn extract(&self, parts: &Parts) -> Result<Vec<ScopeKey>, ExtractionError> {
        let tenant = parts
            .headers
            .get(&self.tenant_header)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| ExtractionError {
                status: self.missing_status,
                message: format!("missing required header `{}`", self.tenant_header),
            })?;

        let mut scopes = Vec::with_capacity(2);
        scopes.push(ScopeKey::tenant_scoped(tenant, "org"));

        if let Some(user_hdr) = &self.user_header {
            if let Some(user) = parts
                .headers
                .get(user_hdr)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|v| !v.is_empty())
            {
                scopes.push(ScopeKey::tenant_scoped(tenant, format!("user:{user}")));
            }
        }

        Ok(scopes)
    }
}

/// Closure-backed [`ScopeExtractor`] (e.g., for reading Axum auth `Extensions`).
pub struct FnScopeExtractor<F>(pub F);

impl<F> ScopeExtractor for FnScopeExtractor<F>
where
    F: Fn(&Parts) -> Result<Vec<ScopeKey>, ExtractionError> + Send + Sync + 'static,
{
    fn extract(&self, parts: &Parts) -> Result<Vec<ScopeKey>, ExtractionError> {
        (self.0)(parts)
    }
}

/// Maps extracted [`ScopeKey`]s (and optional model name) to concrete [`ScopedPolicy`] entries.
pub trait PolicyResolver: Send + Sync + 'static {
    /// Resolve the [`ScopedPolicy`] list to enforce for the given scopes and model.
    fn resolve(&self, scopes: &[ScopeKey], model: Option<&str>) -> Vec<ScopedPolicy>;
}

/// Applies the same [`QuotaPolicy`] to every extracted scope.
#[derive(Debug, Clone)]
pub struct StaticPolicyResolver {
    policy: QuotaPolicy,
}

impl StaticPolicyResolver {
    /// Create a [`StaticPolicyResolver`] returning `policy` for every scope.
    pub fn new(policy: QuotaPolicy) -> Self {
        Self { policy }
    }
}

impl PolicyResolver for StaticPolicyResolver {
    fn resolve(&self, scopes: &[ScopeKey], _model: Option<&str>) -> Vec<ScopedPolicy> {
        scopes
            .iter()
            .cloned()
            .map(|scope| ScopedPolicy::new(scope, self.policy.clone()))
            .collect()
    }
}

/// Closure-backed [`PolicyResolver`] for dynamic tier/org/user policy lookup.
pub struct FnPolicyResolver<F>(pub F);

impl<F> PolicyResolver for FnPolicyResolver<F>
where
    F: Fn(&[ScopeKey], Option<&str>) -> Vec<ScopedPolicy> + Send + Sync + 'static,
{
    fn resolve(&self, scopes: &[ScopeKey], model: Option<&str>) -> Vec<ScopedPolicy> {
        (self.0)(scopes, model)
    }
}

/// Resolves per-token [`ModelPricing`] for a given request model name.
pub trait PricingResolver: Send + Sync + 'static {
    /// Return the [`ModelPricing`] to apply for `model`.
    fn pricing_for(&self, model: Option<&str>) -> ModelPricing;
}

/// Returns a single fixed [`ModelPricing`] regardless of model name.
#[derive(Debug, Clone, Copy)]
pub struct StaticPricingResolver {
    pricing: ModelPricing,
}

impl StaticPricingResolver {
    /// Create a [`StaticPricingResolver`] with fixed `pricing`.
    pub const fn new(pricing: ModelPricing) -> Self {
        Self { pricing }
    }
}

impl PricingResolver for StaticPricingResolver {
    #[inline]
    fn pricing_for(&self, _model: Option<&str>) -> ModelPricing {
        self.pricing
    }
}

/// Map-based [`PricingResolver`] with a default fallback pricing.
#[derive(Debug, Clone)]
pub struct ModelMapPricingResolver {
    models: HashMap<String, ModelPricing>,
    default: ModelPricing,
}

impl ModelMapPricingResolver {
    /// Create an empty model pricing map with a fallback `default` pricing.
    pub fn new(default: ModelPricing) -> Self {
        Self {
            models: HashMap::new(),
            default,
        }
    }

    /// Register pricing for a specific `model` name.
    pub fn with_model(mut self, model: impl Into<String>, pricing: ModelPricing) -> Self {
        self.models.insert(model.into(), pricing);
        self
    }
}

impl PricingResolver for ModelMapPricingResolver {
    fn pricing_for(&self, model: Option<&str>) -> ModelPricing {
        model
            .and_then(|m| self.models.get(m).copied())
            .unwrap_or(self.default)
    }
}

/// Pre-flight token reservation parameters computed before calling the upstream service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreFlightEstimate {
    /// Optional model identifier for pricing & policy lookup.
    pub model: Option<String>,
    /// Estimated prompt input tokens.
    pub input_tokens: u64,
    /// Initial output tranche tokens to reserve up front.
    pub initial_output_tokens: u64,
    /// Incremental output tranche tokens for mid-stream progressive top-ups (`0` disables top-ups).
    pub tranche_tokens: u64,
}

/// Zero-buffer pre-flight estimator inspecting only `&http::request::Parts`.
///
/// Used by [`crate::tower::TokenQuotaLayer`] so streaming/gRPC/arbitrary bodies require
/// zero request buffering.
pub trait PartsEstimator: Send + Sync + 'static {
    /// Compute [`PreFlightEstimate`] solely from request headers/URI/extensions.
    fn estimate(&self, parts: &Parts) -> PreFlightEstimate;
}

/// Default header-based [`PartsEstimator`] for [`crate::tower::TokenQuotaLayer`].
///
/// Reads:
/// - `x-model` header (if present) for model pricing lookup,
/// - `Content-Length` header divided by `bytes_per_token` (default `4`) for input token estimate,
/// - `default_output_tranche` for both initial output reserve and progressive top-up tranche.
#[derive(Debug, Clone)]
pub struct HeaderPartsEstimator {
    model_header: HeaderName,
    bytes_per_token: u64,
    default_input_tokens: u64,
    default_output_tranche: u64,
}

impl HeaderPartsEstimator {
    /// Create a [`HeaderPartsEstimator`] with `x-model`, `4` bytes/token, and `1_024`-token tranches.
    pub fn new() -> Self {
        Self {
            model_header: HeaderName::from_static("x-model"),
            bytes_per_token: 4,
            default_input_tokens: 0,
            default_output_tranche: QuotaPolicy::DEFAULT_OUTPUT_TRANCHE_TOKENS,
        }
    }

    /// Override the model header name (default `x-model`).
    pub fn with_model_header(mut self, header: HeaderName) -> Self {
        self.model_header = header;
        self
    }

    /// Override the fallback input token count when `Content-Length` is absent.
    pub fn with_default_input_tokens(mut self, tokens: u64) -> Self {
        self.default_input_tokens = tokens;
        self
    }

    /// Override the initial and incremental output tranche size (in output tokens).
    pub fn with_output_tranche(mut self, tokens: u64) -> Self {
        self.default_output_tranche = tokens;
        self
    }
}

impl Default for HeaderPartsEstimator {
    fn default() -> Self {
        Self::new()
    }
}

impl PartsEstimator for HeaderPartsEstimator {
    fn estimate(&self, parts: &Parts) -> PreFlightEstimate {
        let model = parts
            .headers
            .get(&self.model_header)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let input_tokens = parts
            .headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .map(|len| len.div_ceil(self.bytes_per_token.max(1)))
            .unwrap_or(self.default_input_tokens);

        PreFlightEstimate {
            model,
            input_tokens,
            initial_output_tokens: self.default_output_tranche,
            tranche_tokens: self.default_output_tranche,
        }
    }
}

/// Built-in provider wire format selector for constructing streaming [`UsageParser`] instances.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderFormat {
    /// OpenAI Chat Completions (`/v1/chat/completions`), Responses API (`/v1/responses`), and vLLM.
    #[cfg(feature = "sse")]
    OpenAi,
    /// Anthropic Messages API (`/v1/messages`).
    #[cfg(feature = "sse")]
    Anthropic,
    /// Google Gemini (`streamGenerateContent` / `generateContent`).
    #[cfg(feature = "sse")]
    Gemini,
    /// Raw byte-ratio fallback (`ceil(bytes / 4)`).
    ByteRatio,
}

impl ProviderFormat {
    /// Instantiate a fresh [`UsageParser`] for this wire format.
    pub fn make_parser(self) -> Box<dyn UsageParser> {
        match self {
            #[cfg(feature = "sse")]
            Self::OpenAi => Box::new(crate::parser::openai::OpenAiParser::new()),
            #[cfg(feature = "sse")]
            Self::Anthropic => Box::new(crate::parser::anthropic::AnthropicParser::new()),
            #[cfg(feature = "sse")]
            Self::Gemini => Box::new(crate::parser::gemini::GeminiParser::new()),
            Self::ByteRatio => Box::new(ByteRatioParser::new()),
        }
    }
}

/// Trait allowing dynamic selection of a [`UsageParser`] per request/response.
pub trait ParserFactory: Send + Sync + 'static {
    /// Create a [`UsageParser`] for a `2xx` upstream response.
    fn create_parser(&self, response_headers: &http::HeaderMap) -> Box<dyn UsageParser>;
}

impl ParserFactory for ProviderFormat {
    fn create_parser(&self, _response_headers: &http::HeaderMap) -> Box<dyn UsageParser> {
        (*self).make_parser()
    }
}

/// Type alias for a shared [`ScopeExtractor`].
pub type SharedScopeExtractor = Arc<dyn ScopeExtractor>;
/// Type alias for a shared [`PolicyResolver`].
pub type SharedPolicyResolver = Arc<dyn PolicyResolver>;
/// Type alias for a shared [`PricingResolver`].
pub type SharedPricingResolver = Arc<dyn PricingResolver>;
/// Type alias for a shared [`PartsEstimator`].
pub type SharedPartsEstimator = Arc<dyn PartsEstimator>;
/// Type alias for a shared [`ParserFactory`].
pub type SharedParserFactory = Arc<dyn ParserFactory>;
