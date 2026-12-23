//! Tower and Axum middleware layers (`TokenQuotaLayer` and `JsonQuotaLayer`).
//!
//! - [`TokenQuotaLayer`]: Zero-buffer stream-through layer compatible with any `http_body::Body`
//!   (Axum, Hyper, Tonic gRPC). Preserves Tower's strict `poll_ready` contract and avoids
//!   `Box::pin` entirely on the synchronous `MemoryStore` fast path.
//! - [`JsonQuotaLayer`] (`feature = "json"`): Bounded pre-flight JSON inspector with a `413` OOM
//!   guard, automatic OpenAI `stream_options.include_usage = true` injection, and model/token
//!   extraction.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::header::ACCEPT_ENCODING;
use http::{Request, Response};
use http_body::Body;
use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;

use crate::body::{MeteredBody, MeteredBodyConfig, MidStreamAction};
use crate::lease::LeaseGuard;
use crate::observer::{QuotaObserver, TerminationReason};
use crate::parser::ByteRatioParser;
use crate::store::{Grant, LeaseId, QuotaStore, ScopedPolicy};
use crate::tower::key::{
    HeaderPartsEstimator, ParserFactory, PartsEstimator, PolicyResolver, PreFlightEstimate,
    PricingResolver, ProviderFormat, ScopeExtractor, SharedParserFactory, SharedPartsEstimator,
    SharedPolicyResolver, SharedPricingResolver, SharedScopeExtractor, StaticPricingResolver,
};
use crate::tower::response::{
    apply_grant_headers, build_429_response, build_503_response, build_extraction_error_response,
    is_compressed_response, QuotaBody, ResponseHeaderMode,
};
use crate::units::ModelPricing;

pub mod key;
pub mod response;

/// Behavior when an async [`QuotaStore`] returns a backend error (e.g., transient network failure).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailureMode {
    /// Reject requests with `503 Service Unavailable` when the store is unreachable.
    #[default]
    FailClosed,
    /// Allow requests through unmetered when the store is unreachable (log warning).
    FailOpen,
}

#[derive(Clone)]
struct SharedMiddlewareConfig {
    store: Arc<dyn QuotaStore>,
    extractor: SharedScopeExtractor,
    policy_resolver: SharedPolicyResolver,
    pricing_resolver: SharedPricingResolver,
    parser_factory: SharedParserFactory,
    observer: Option<Arc<dyn QuotaObserver>>,
    mid_stream_action: MidStreamAction,
    header_mode: ResponseHeaderMode,
    strip_accept_encoding: bool,
    failure_mode: FailureMode,
}

/// Zero-buffer Tower [`Layer`] enforcing two-phase streaming LLM quotas.
///
/// Generic over any request body `ReqBody` and any response body `ResBody: Body<Data = Bytes>`,
/// making it compatible with Axum, Hyper, and Tonic gRPC services without buffering request payloads.
#[derive(Clone)]
pub struct TokenQuotaLayer {
    config: Arc<SharedMiddlewareConfig>,
    parts_estimator: SharedPartsEstimator,
}

impl TokenQuotaLayer {
    /// Create a new [`TokenQuotaLayer`] with required store, scope extractor, and policy resolver.
    ///
    /// Defaults:
    /// - Pricing: [`ModelPricing::RAW_TOKENS`] (1 token = 1 `QuotaUnit`)
    /// - Parts estimator: [`HeaderPartsEstimator::new()`] (`x-model` + `Content-Length / 4`)
    /// - Parser: `ProviderFormat::OpenAi` (when `sse` feature is enabled) or `ProviderFormat::ByteRatio`
    /// - Mid-stream action: [`MidStreamAction::InjectSseErrorAndClose`]
    /// - `strip_accept_encoding`: `true`
    /// - `failure_mode`: [`FailureMode::FailClosed`]
    pub fn new(
        store: Arc<dyn QuotaStore>,
        extractor: impl ScopeExtractor,
        policy_resolver: impl PolicyResolver,
    ) -> Self {
        #[cfg(feature = "sse")]
        let default_parser: SharedParserFactory = Arc::new(ProviderFormat::OpenAi);
        #[cfg(not(feature = "sse"))]
        let default_parser: SharedParserFactory = Arc::new(ProviderFormat::ByteRatio);

        Self {
            config: Arc::new(SharedMiddlewareConfig {
                store,
                extractor: Arc::new(extractor),
                policy_resolver: Arc::new(policy_resolver),
                pricing_resolver: Arc::new(StaticPricingResolver::new(ModelPricing::RAW_TOKENS)),
                parser_factory: default_parser,
                observer: None,
                mid_stream_action: MidStreamAction::InjectSseErrorAndClose,
                header_mode: ResponseHeaderMode::XQuotaOnly,
                strip_accept_encoding: true,
                failure_mode: FailureMode::FailClosed,
            }),
            parts_estimator: Arc::new(HeaderPartsEstimator::new()),
        }
    }

    /// Configure a custom [`PricingResolver`] (e.g., NanoUsd per-model pricing).
    pub fn with_pricing_resolver(mut self, resolver: impl PricingResolver) -> Self {
        Arc::make_mut(&mut self.config).pricing_resolver = Arc::new(resolver);
        self
    }

    /// Configure a custom [`PartsEstimator`] for pre-flight token estimation.
    pub fn with_parts_estimator(mut self, estimator: impl PartsEstimator) -> Self {
        self.parts_estimator = Arc::new(estimator);
        self
    }

    /// Configure a [`ParserFactory`] (or [`ProviderFormat`]) for upstream response parsing.
    pub fn with_parser_factory(mut self, factory: impl ParserFactory) -> Self {
        Arc::make_mut(&mut self.config).parser_factory = Arc::new(factory);
        self
    }

    /// Attach a [`QuotaObserver`] for settlement billing ledgers and metrics.
    pub fn with_observer(mut self, observer: Arc<dyn QuotaObserver>) -> Self {
        Arc::make_mut(&mut self.config).observer = Some(observer);
        self
    }

    /// Configure [`MidStreamAction`] on progressive top-up rejection.
    pub fn with_mid_stream_action(mut self, action: MidStreamAction) -> Self {
        Arc::make_mut(&mut self.config).mid_stream_action = action;
        self
    }

    /// Configure quota response header mode (`X-Quota-*` only or also IETF `RateLimit-*`).
    pub fn with_header_mode(mut self, mode: ResponseHeaderMode) -> Self {
        Arc::make_mut(&mut self.config).header_mode = mode;
        self
    }

    /// Control whether `Accept-Encoding` is stripped before forwarding upstream (default `true`).
    pub fn with_strip_accept_encoding(mut self, strip: bool) -> Self {
        Arc::make_mut(&mut self.config).strip_accept_encoding = strip;
        self
    }

    /// Configure behavior when an async store returns a backend error.
    pub fn with_failure_mode(mut self, mode: FailureMode) -> Self {
        Arc::make_mut(&mut self.config).failure_mode = mode;
        self
    }
}

impl<S> Layer<S> for TokenQuotaLayer {
    type Service = TokenQuotaService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        TokenQuotaService {
            inner,
            config: self.config.clone(),
            parts_estimator: self.parts_estimator.clone(),
        }
    }
}

/// Tower [`Service`] produced by [`TokenQuotaLayer`].
#[derive(Clone)]
pub struct TokenQuotaService<S> {
    inner: S,
    config: Arc<SharedMiddlewareConfig>,
    parts_estimator: SharedPartsEstimator,
}

#[derive(Clone)]
struct InFlightMeta {
    grant: Grant,
    pricing: ModelPricing,
    pre_flight_input_tokens: u64,
    initial_output_tokens: u64,
    tranche_tokens: u64,
    config: Arc<SharedMiddlewareConfig>,
}

fn wrap_upstream_response<ResBody>(
    resp: Response<ResBody>,
    lease: LeaseGuard,
    meta: InFlightMeta,
) -> Response<QuotaBody<ResBody>>
where
    ResBody: Body<Data = Bytes>,
{
    let status = resp.status();
    if !status.is_success() {
        lease.refund_full(TerminationReason::UpstreamError {
            status: status.as_u16(),
        });
        let (parts, body) = resp.into_parts();
        return Response::from_parts(parts, QuotaBody::Passthrough { body });
    }

    let (mut parts, body) = resp.into_parts();
    apply_grant_headers(&mut parts.headers, &meta.grant, meta.config.header_mode);

    let parser = if is_compressed_response(&parts.headers) {
        tracing::warn!(
            content_encoding = ?parts.headers.get(http::header::CONTENT_ENCODING),
            "upstream response is compressed; falling back to ByteRatioParser"
        );
        Box::new(ByteRatioParser::new())
    } else {
        meta.config.parser_factory.create_parser(&parts.headers)
    };

    let metered_cfg = MeteredBodyConfig::new(
        meta.pricing,
        meta.pre_flight_input_tokens,
        meta.initial_output_tokens,
        meta.tranche_tokens,
    )
    .with_mid_stream_action(meta.config.mid_stream_action.clone());

    let metered = MeteredBody::new(body, lease, parser, metered_cfg);
    Response::from_parts(parts, QuotaBody::Metered { body: metered })
}

type AsyncResponseFuture<ResBody, E> =
    Pin<Box<dyn Future<Output = Result<Response<QuotaBody<ResBody>>, E>> + Send>>;

pin_project! {
    /// Future returned by [`TokenQuotaService::call`].
    ///
    /// On the synchronous `MemoryStore` fast path (`SyncInFlight` / `Immediate`), executes
    /// with **zero `Box::pin` heap allocation** and preserves Tower's exact `poll_ready` slot.
    #[project = TokenQuotaFutureProj]
    pub enum TokenQuotaFuture<F, ResBody, E> {
        /// Immediate rejection response (`429`, `401`, `400`) without calling inner service.
        Immediate {
            response: Option<Response<QuotaBody<ResBody>>>,
        },
        /// Zero-box synchronous reservation fast path.
        SyncInFlight {
            #[pin]
            inner_fut: F,
            lease: Option<LeaseGuard>,
            meta: Option<InFlightMeta>,
        },
        /// Async reservation fallback (used when `QuotaStore::try_reserve_sync` returns `None`).
        AsyncReserve {
            #[pin]
            fut: AsyncResponseFuture<ResBody, E>,
        },
    }
}

impl<F, ResBody, E> Future for TokenQuotaFuture<F, ResBody, E>
where
    F: Future<Output = Result<Response<ResBody>, E>>,
    ResBody: Body<Data = Bytes>,
{
    type Output = Result<Response<QuotaBody<ResBody>>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            TokenQuotaFutureProj::Immediate { response } => {
                Poll::Ready(Ok(response.take().expect("polled after completion")))
            }
            TokenQuotaFutureProj::SyncInFlight {
                inner_fut,
                lease,
                meta,
            } => match inner_fut.poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => {
                    // Explicit drop refunds 100% (fallback_cost_so_far == 0 pre-headers).
                    drop(lease.take());
                    Poll::Ready(Err(e))
                }
                Poll::Ready(Ok(resp)) => {
                    let lease = lease.take().expect("lease missing on response");
                    let meta = meta.take().expect("meta missing on response");
                    Poll::Ready(Ok(wrap_upstream_response(resp, lease, meta)))
                }
            },
            TokenQuotaFutureProj::AsyncReserve { fut } => fut.poll(cx),
        }
    }
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for TokenQuotaService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Body<Data = Bytes> + Send + 'static,
{
    type Response = Response<QuotaBody<ResBody>>;
    type Error = S::Error;
    type Future = TokenQuotaFuture<S::Future, ResBody, S::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<ReqBody>) -> Self::Future {
        if self.config.strip_accept_encoding {
            req.headers_mut().remove(ACCEPT_ENCODING);
        }

        let (parts, body) = req.into_parts();
        let scopes = match self.config.extractor.extract(&parts) {
            Ok(s) => s,
            Err(err) => {
                return TokenQuotaFuture::Immediate {
                    response: Some(build_extraction_error_response(&err)),
                };
            }
        };

        let est: PreFlightEstimate = self.parts_estimator.estimate(&parts);
        let pricing = self
            .config
            .pricing_resolver
            .pricing_for(est.model.as_deref());
        let scoped_policies: Arc<[ScopedPolicy]> = self
            .config
            .policy_resolver
            .resolve(&scopes, est.model.as_deref())
            .into();

        // Use the tightest policy's configured output tranche if smaller than estimate.
        let effective_tranche = scoped_policies
            .iter()
            .map(|sp| sp.policy.output_tranche_tokens)
            .min()
            .map(|t| {
                if est.tranche_tokens == 0 {
                    0
                } else {
                    est.tranche_tokens.min(t)
                }
            })
            .unwrap_or(est.tranche_tokens);
        let effective_initial_out = est.initial_output_tokens.min(if effective_tranche == 0 {
            est.initial_output_tokens
        } else {
            effective_tranche
        });

        let initial_reserve = pricing
            .input_cost(est.input_tokens)
            .saturating_add(pricing.output_cost(effective_initial_out));

        let req = Request::from_parts(parts, body);
        let lease_id = LeaseId::next();

        // Zero-box synchronous fast path (MemoryStore / HybridStore L1 hit).
        if let Some(sync_res) =
            self.config
                .store
                .try_reserve_sync(lease_id, &scoped_policies, initial_reserve)
        {
            return match sync_res {
                Ok(grant) => {
                    let lease = LeaseGuard::new(
                        lease_id,
                        self.config.store.clone(),
                        self.config.observer.clone(),
                        scoped_policies,
                        initial_reserve,
                    );
                    // Preserve exact Tower `poll_ready` slot by invoking `self.inner.call` directly!
                    let inner_fut = self.inner.call(req);
                    TokenQuotaFuture::SyncInFlight {
                        inner_fut,
                        lease: Some(lease),
                        meta: Some(InFlightMeta {
                            grant,
                            pricing,
                            pre_flight_input_tokens: est.input_tokens,
                            initial_output_tokens: effective_initial_out,
                            tranche_tokens: effective_tranche,
                            config: self.config.clone(),
                        }),
                    }
                }
                Err(rej) => {
                    if let Some(obs) = &self.config.observer {
                        obs.on_reject(&scopes, &rej);
                    }
                    TokenQuotaFuture::Immediate {
                        response: Some(build_429_response(&rej, self.config.header_mode)),
                    }
                }
            };
        }

        // Async fallback path: swap ready inner service per Tower's readiness contract.
        let clone = self.inner.clone();
        let mut ready_inner = std::mem::replace(&mut self.inner, clone);
        let config = self.config.clone();

        let fut = Box::pin(async move {
            match config
                .store
                .reserve_async(lease_id, &scoped_policies, initial_reserve)
                .await
            {
                Ok(Ok(grant)) => {
                    let lease = LeaseGuard::new(
                        lease_id,
                        config.store.clone(),
                        config.observer.clone(),
                        scoped_policies,
                        initial_reserve,
                    );
                    std::future::poll_fn(|cx| ready_inner.poll_ready(cx)).await?;
                    let resp = ready_inner.call(req).await?;
                    Ok(wrap_upstream_response(
                        resp,
                        lease,
                        InFlightMeta {
                            grant,
                            pricing,
                            pre_flight_input_tokens: est.input_tokens,
                            initial_output_tokens: effective_initial_out,
                            tranche_tokens: effective_tranche,
                            config,
                        },
                    ))
                }
                Ok(Err(rej)) => {
                    if let Some(obs) = &config.observer {
                        obs.on_reject(&scopes, &rej);
                    }
                    Ok(build_429_response(&rej, config.header_mode))
                }
                Err(err) => match config.failure_mode {
                    FailureMode::FailClosed => Ok(build_503_response(&err.to_string())),
                    FailureMode::FailOpen => {
                        tracing::warn!(error = %err, "quota store unavailable; failing open");
                        std::future::poll_fn(|cx| ready_inner.poll_ready(cx)).await?;
                        let resp = ready_inner.call(req).await?;
                        let (parts, body) = resp.into_parts();
                        Ok(Response::from_parts(parts, QuotaBody::Passthrough { body }))
                    }
                },
            }
        });

        TokenQuotaFuture::AsyncReserve { fut }
    }
}

// ---------------------------------------------------------------------------
// JsonQuotaLayer (feature = "json") — Bounded Pre-Flight JSON Inspector
// ---------------------------------------------------------------------------

#[cfg(feature = "json")]
mod json_layer {
    use std::sync::Arc;
    use std::task::{Context, Poll};

    use bytes::Bytes;
    use http::header::{HeaderValue, ACCEPT_ENCODING, CONTENT_LENGTH};
    use http::{Request, Response};
    use http_body::Body;
    use http_body_util::{BodyExt, Limited};
    use tower_layer::Layer;
    use tower_service::Service;

    use crate::body::MidStreamAction;
    use crate::lease::LeaseGuard;
    use crate::observer::QuotaObserver;
    use crate::parser::estimator::{
        extract_request_metadata, inject_openai_include_usage, ByteRatioEstimator, TokenEstimator,
    };
    use crate::store::{LeaseId, QuotaStore, ScopedPolicy};
    use crate::tower::key::{
        ParserFactory, PolicyResolver, PricingResolver, ProviderFormat, ScopeExtractor,
        StaticPricingResolver,
    };
    use crate::tower::response::{
        build_400_response, build_413_response, build_429_response, build_503_response,
        build_extraction_error_response, QuotaBody, ResponseHeaderMode,
    };
    use crate::tower::{
        wrap_upstream_response, AsyncResponseFuture, FailureMode, InFlightMeta,
        SharedMiddlewareConfig,
    };
    use crate::units::ModelPricing;

    /// Default maximum JSON request body size (`2 MiB`) enforced by [`JsonQuotaLayer`].
    pub const DEFAULT_MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024;

    /// Bounded pre-flight JSON inspecting Tower [`Layer`] for OpenAI/Anthropic/Gemini LLM proxies.
    ///
    /// Features:
    /// - Strict `max_request_bytes` OOM guard (checks `Content-Length` header + `http_body_util::Limited`
    ///   streaming cap, returning `413 Payload Too Large` immediately when exceeded).
    /// - Extracts `model`, `max_tokens`/`max_completion_tokens`, and `stream`.
    /// - Optionally injects `"stream_options": {"include_usage": true}` on streaming requests.
    /// - Compatible out-of-the-box with `axum::Router::layer(...)` and `http_body_util::Full<Bytes>`
    ///   (any `ReqBody: Body<Data = Bytes> + From<Bytes>`).
    #[derive(Clone)]
    pub struct JsonQuotaLayer {
        config: Arc<SharedMiddlewareConfig>,
        token_estimator: Arc<dyn TokenEstimator>,
        max_request_bytes: usize,
        enforce_include_usage: bool,
    }

    impl JsonQuotaLayer {
        /// Create a new [`JsonQuotaLayer`] with `2 MiB` max body guard and `include_usage` injection enabled.
        pub fn new(
            store: Arc<dyn QuotaStore>,
            extractor: impl ScopeExtractor,
            policy_resolver: impl PolicyResolver,
        ) -> Self {
            Self {
                config: Arc::new(SharedMiddlewareConfig {
                    store,
                    extractor: Arc::new(extractor),
                    policy_resolver: Arc::new(policy_resolver),
                    pricing_resolver: Arc::new(StaticPricingResolver::new(
                        ModelPricing::RAW_TOKENS,
                    )),
                    parser_factory: Arc::new(ProviderFormat::OpenAi),
                    observer: None,
                    mid_stream_action: MidStreamAction::InjectSseErrorAndClose,
                    header_mode: ResponseHeaderMode::XQuotaOnly,
                    strip_accept_encoding: true,
                    failure_mode: FailureMode::FailClosed,
                }),
                token_estimator: Arc::new(ByteRatioEstimator::new()),
                max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
                enforce_include_usage: true,
            }
        }

        /// Override the maximum allowed request body size in bytes (default `2 MiB`).
        pub fn with_max_request_bytes(mut self, max_bytes: usize) -> Self {
            self.max_request_bytes = max_bytes;
            self
        }

        /// Toggle automatic injection of `stream_options.include_usage = true` on streaming
        /// requests (default `true`; disable for Anthropic/Gemini upstreams).
        pub fn with_enforce_include_usage(mut self, enabled: bool) -> Self {
            self.enforce_include_usage = enabled;
            self
        }

        /// Configure a custom pre-flight [`TokenEstimator`] (e.g., `TiktokenEstimator`).
        pub fn with_token_estimator(mut self, estimator: impl TokenEstimator) -> Self {
            self.token_estimator = Arc::new(estimator);
            self
        }

        /// Configure a custom [`PricingResolver`].
        pub fn with_pricing_resolver(mut self, resolver: impl PricingResolver) -> Self {
            Arc::make_mut(&mut self.config).pricing_resolver = Arc::new(resolver);
            self
        }

        /// Configure a [`ParserFactory`] (or [`ProviderFormat`]).
        pub fn with_parser_factory(mut self, factory: impl ParserFactory) -> Self {
            Arc::make_mut(&mut self.config).parser_factory = Arc::new(factory);
            self
        }

        /// Attach a [`QuotaObserver`].
        pub fn with_observer(mut self, observer: Arc<dyn QuotaObserver>) -> Self {
            Arc::make_mut(&mut self.config).observer = Some(observer);
            self
        }

        /// Configure [`MidStreamAction`] on progressive top-up rejection.
        pub fn with_mid_stream_action(mut self, action: MidStreamAction) -> Self {
            Arc::make_mut(&mut self.config).mid_stream_action = action;
            self
        }

        /// Configure quota response header mode.
        pub fn with_header_mode(mut self, mode: ResponseHeaderMode) -> Self {
            Arc::make_mut(&mut self.config).header_mode = mode;
            self
        }

        /// Control whether `Accept-Encoding` is stripped before forwarding upstream (default `true`).
        pub fn with_strip_accept_encoding(mut self, strip: bool) -> Self {
            Arc::make_mut(&mut self.config).strip_accept_encoding = strip;
            self
        }

        /// Configure behavior when an async store returns a backend error.
        pub fn with_failure_mode(mut self, mode: FailureMode) -> Self {
            Arc::make_mut(&mut self.config).failure_mode = mode;
            self
        }
    }

    impl<S> Layer<S> for JsonQuotaLayer {
        type Service = JsonQuotaService<S>;

        fn layer(&self, inner: S) -> Self::Service {
            JsonQuotaService {
                inner,
                config: self.config.clone(),
                token_estimator: self.token_estimator.clone(),
                max_request_bytes: self.max_request_bytes,
                enforce_include_usage: self.enforce_include_usage,
            }
        }
    }

    /// Tower [`Service`] produced by [`JsonQuotaLayer`].
    #[derive(Clone)]
    pub struct JsonQuotaService<S> {
        inner: S,
        config: Arc<SharedMiddlewareConfig>,
        token_estimator: Arc<dyn TokenEstimator>,
        max_request_bytes: usize,
        enforce_include_usage: bool,
    }

    impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for JsonQuotaService<S>
    where
        S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
        S::Future: Send + 'static,
        S::Error: Send + 'static,
        ReqBody: Body<Data = Bytes> + From<Bytes> + Send + 'static,
        ReqBody::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
        ResBody: Body<Data = Bytes> + Send + 'static,
    {
        type Response = Response<QuotaBody<ResBody>>;
        type Error = S::Error;
        type Future = AsyncResponseFuture<ResBody, S::Error>;

        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }

        fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
            // Preserve Tower's readiness contract before entering async body buffering.
            let clone = self.inner.clone();
            let mut ready_inner = std::mem::replace(&mut self.inner, clone);
            let config = self.config.clone();
            let estimator = self.token_estimator.clone();
            let max_bytes = self.max_request_bytes;
            let enforce_include_usage = self.enforce_include_usage;

            Box::pin(async move {
                let (mut parts, body) = req.into_parts();

                if config.strip_accept_encoding {
                    parts.headers.remove(ACCEPT_ENCODING);
                }

                // 1. Extract scopes before reading request body bytes.
                let scopes = match config.extractor.extract(&parts) {
                    Ok(s) => s,
                    Err(err) => return Ok(build_extraction_error_response(&err)),
                };

                // 2. Fast-path OOM check via Content-Length header.
                if let Some(cl) = parts
                    .headers
                    .get(CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<usize>().ok())
                {
                    if cl > max_bytes {
                        return Ok(build_413_response(max_bytes));
                    }
                }

                // 3. Streaming bounded collect with `http_body_util::Limited`.
                let limited = Limited::new(body, max_bytes);
                let collected = match limited.collect().await {
                    Ok(c) => c.to_bytes(),
                    Err(err) => {
                        if err.is::<http_body_util::LengthLimitError>() {
                            return Ok(build_413_response(max_bytes));
                        }
                        return Ok(build_400_response(&format!(
                            "failed to read request body: {err}"
                        )));
                    }
                };

                // 4. Parse minimal JSON metadata (`model`, `max_tokens`, `stream`).
                let meta = match extract_request_metadata(&collected) {
                    Ok(m) => m,
                    Err(err) => return Ok(build_400_response(&err.to_string())),
                };

                // 5. Optional OpenAI `stream_options.include_usage = true` injection.
                let final_bytes = if enforce_include_usage && meta.stream {
                    match inject_openai_include_usage(&collected) {
                        Ok(Some(rewritten)) => {
                            let bytes = Bytes::from(rewritten);
                            if let Ok(val) = HeaderValue::from_str(&bytes.len().to_string()) {
                                parts.headers.insert(CONTENT_LENGTH, val);
                            }
                            bytes
                        }
                        Ok(None) => collected,
                        Err(err) => return Ok(build_400_response(&err.to_string())),
                    }
                } else {
                    collected
                };

                // 6. Compute pre-flight progressive tranche reservation.
                let input_tokens =
                    estimator.estimate_input_tokens(&final_bytes, meta.model.as_deref());
                let pricing = config.pricing_resolver.pricing_for(meta.model.as_deref());
                let scoped_policies: Arc<[ScopedPolicy]> = config
                    .policy_resolver
                    .resolve(&scopes, meta.model.as_deref())
                    .into();

                let policy_tranche = scoped_policies
                    .iter()
                    .map(|sp| sp.policy.output_tranche_tokens)
                    .min()
                    .unwrap_or(crate::policy::QuotaPolicy::DEFAULT_OUTPUT_TRANCHE_TOKENS);

                // Avoid 128k monolithic starvation: cap initial reserve at `policy_tranche`,
                // or smaller if the request explicitly asked for a smaller `max_tokens`.
                let initial_output_tokens = match meta.max_tokens {
                    Some(req_max) if policy_tranche > 0 => req_max.min(policy_tranche),
                    Some(req_max) => req_max,
                    None => policy_tranche,
                };
                let tranche_tokens = if meta.stream { policy_tranche } else { 0 };

                let initial_reserve = pricing
                    .input_cost(input_tokens)
                    .saturating_add(pricing.output_cost(initial_output_tokens));

                // 7. Reserve quota (sync fast path first, async fallback second).
                let lease_id = LeaseId::next();
                let grant =
                    match config
                        .store
                        .try_reserve_sync(lease_id, &scoped_policies, initial_reserve)
                    {
                        Some(Ok(g)) => g,
                        Some(Err(rej)) => {
                            if let Some(obs) = &config.observer {
                                obs.on_reject(&scopes, &rej);
                            }
                            return Ok(build_429_response(&rej, config.header_mode));
                        }
                        None => match config
                            .store
                            .reserve_async(lease_id, &scoped_policies, initial_reserve)
                            .await
                        {
                            Ok(Ok(g)) => g,
                            Ok(Err(rej)) => {
                                if let Some(obs) = &config.observer {
                                    obs.on_reject(&scopes, &rej);
                                }
                                return Ok(build_429_response(&rej, config.header_mode));
                            }
                            Err(err) => match config.failure_mode {
                                FailureMode::FailClosed => {
                                    return Ok(build_503_response(&err.to_string()));
                                }
                                FailureMode::FailOpen => {
                                    tracing::warn!(
                                        error = %err,
                                        "quota store unavailable; failing open"
                                    );
                                    let rebuilt =
                                        Request::from_parts(parts, ReqBody::from(final_bytes));
                                    std::future::poll_fn(|cx| ready_inner.poll_ready(cx)).await?;
                                    let resp = ready_inner.call(rebuilt).await?;
                                    let (rparts, rbody) = resp.into_parts();
                                    return Ok(Response::from_parts(
                                        rparts,
                                        QuotaBody::Passthrough { body: rbody },
                                    ));
                                }
                            },
                        },
                    };

                let lease = LeaseGuard::new(
                    lease_id,
                    config.store.clone(),
                    config.observer.clone(),
                    scoped_policies,
                    initial_reserve,
                );

                // 8. Call upstream service & wrap 2xx response in MeteredBody.
                let rebuilt_req = Request::from_parts(parts, ReqBody::from(final_bytes));
                std::future::poll_fn(|cx| ready_inner.poll_ready(cx)).await?;
                let resp = ready_inner.call(rebuilt_req).await?;

                Ok(wrap_upstream_response(
                    resp,
                    lease,
                    InFlightMeta {
                        grant,
                        pricing,
                        pre_flight_input_tokens: input_tokens,
                        initial_output_tokens,
                        tranche_tokens,
                        config,
                    },
                ))
            })
        }
    }
}

#[cfg(feature = "json")]
pub use json_layer::{JsonQuotaLayer, JsonQuotaService, DEFAULT_MAX_REQUEST_BYTES};
