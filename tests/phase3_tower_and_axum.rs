use std::convert::Infallible;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body as AxumBody;
use axum::routing::post;
use axum::Router;
use bytes::Bytes;
use futures_util::stream;
use http::header::{
    HeaderName, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, RETRY_AFTER,
};
use http::{HeaderValue, Request, Response, StatusCode};
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody};
use tower::{Service, ServiceBuilder, ServiceExt};

use tower_token_quota::store::BoxFuture;
use tower_token_quota::tower::response::{
    RATELIMIT_LIMIT, RATELIMIT_REMAINING, X_QUOTA_LIMIT, X_QUOTA_REMAINING,
};
use tower_token_quota::{
    BudgetLedgerSpec, Grant, HeaderPartsEstimator, HeaderScopeExtractor, JsonQuotaLayer, LeaseId,
    MemoryStore, ModelMapPricingResolver, ModelPricing, ProviderFormat, QuotaError, QuotaObserver,
    QuotaPolicy, QuotaStore, QuotaUnits, RateLimitSpec, Rejection, ResponseHeaderMode, ScopeKey,
    ScopedPolicy, SettleEvent, StaticPolicyResolver, StaticScopeExtractor, TerminationReason,
    TokenQuotaLayer,
};

#[derive(Default)]
struct RecordingObserver {
    events: Mutex<Vec<(QuotaUnits, QuotaUnits, TerminationReason)>>,
}

impl QuotaObserver for RecordingObserver {
    fn on_settle(&self, event: &SettleEvent<'_>) {
        self.events
            .lock()
            .unwrap()
            .push((event.reserved, event.actual_cost, event.reason));
    }
}

/// Async-only wrapper around `MemoryStore` to exercise the async `poll_ready` swap path.
struct AsyncOnlyStore {
    inner: MemoryStore,
}

impl QuotaStore for AsyncOnlyStore {
    fn try_reserve_sync(
        &self,
        _lease_id: LeaseId,
        _scopes: &[ScopedPolicy],
        _amount: QuotaUnits,
    ) -> Option<Result<Grant, Rejection>> {
        None
    }

    fn try_top_up_sync(
        &self,
        _lease_id: LeaseId,
        _scopes: &[ScopedPolicy],
        _extra: QuotaUnits,
    ) -> Option<Result<QuotaUnits, Rejection>> {
        None
    }

    fn settle_nonblocking(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopeKey],
        total_reserved: QuotaUnits,
        actual_used: QuotaUnits,
    ) {
        self.inner
            .settle_nonblocking(lease_id, scopes, total_reserved, actual_used);
    }

    fn reserve_async<'a>(
        &'a self,
        lease_id: LeaseId,
        scopes: &'a [ScopedPolicy],
        amount: QuotaUnits,
    ) -> BoxFuture<'a, Result<Result<Grant, Rejection>, QuotaError>> {
        let res = self
            .inner
            .try_reserve_sync(lease_id, scopes, amount)
            .unwrap();
        Box::pin(async move {
            tokio::task::yield_now().await;
            Ok(res)
        })
    }

    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>> {
        let res = self
            .inner
            .try_top_up_sync(lease_id, &scopes, extra)
            .unwrap();
        Box::pin(async move {
            tokio::task::yield_now().await;
            Ok(res)
        })
    }

    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>> {
        self.inner.flush()
    }
}

// ---------------------------------------------------------------------------
// 1. Tower Buffer + ConcurrencyLimit composition (proves zero poll_ready panics!)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tower_buffer_and_concurrency_limit_composition_sync_and_async() {
    for use_async_store in [false, true] {
        let mem = Arc::new(MemoryStore::new());
        let store: Arc<dyn QuotaStore> = if use_async_store {
            Arc::new(AsyncOnlyStore {
                inner: MemoryStore::new(),
            })
        } else {
            mem.clone()
        };

        let scope = ScopeKey::tenant_scoped("org_buf", "org");
        let policy =
            QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(100_000)))
                .with_output_tranche_tokens(100);

        let layer = TokenQuotaLayer::new(
            store,
            StaticScopeExtractor::new(scope),
            StaticPolicyResolver::new(policy),
        )
        .with_parts_estimator(HeaderPartsEstimator::new().with_output_tranche(100));

        let upstream = tower::service_fn(|_req: Request<Full<Bytes>>| async move {
            tokio::task::yield_now().await;
            let sse = Bytes::from_static(
                b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":15}}\n\n",
            );
            Ok::<_, Infallible>(Response::new(Full::new(sse)))
        });

        // Wrap TokenQuotaLayer INSIDE Buffer + ConcurrencyLimit (strictest Tower poll_ready test).
        let svc = ServiceBuilder::new()
            .buffer(64)
            .concurrency_limit(4)
            .layer(layer)
            .service(upstream);

        let mut handles = Vec::new();
        for _ in 0..32 {
            let mut s = svc.clone();
            handles.push(tokio::spawn(async move {
                let req = Request::builder()
                    .uri("/v1/chat/completions")
                    .header(CONTENT_LENGTH, "40")
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap();
                let resp = s.ready().await.unwrap().call(req).await.unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                let _ = resp.into_body().collect().await.unwrap();
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        if !use_async_store {
            assert_eq!(mem.active_lease_count(), 0);
            // 32 requests * (10 + 15) = 800 tokens charged.
            assert_eq!(
                mem.remaining_budget(&ScopeKey::tenant_scoped("org_buf", "org")),
                Some(100_000 - 800)
            );
        }
    }
}

// ---------------------------------------------------------------------------
// 2. 413 Payload Too Large OOM guard (both Content-Length & chunked stream!)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn json_quota_layer_413_oom_guard_blocks_oversized_content_length_and_stream() {
    let store = Arc::new(MemoryStore::new());
    let scope = ScopeKey::tenant_scoped("org_oom", "org");
    let policy =
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(10_000)));

    let max_bytes = 256usize;
    let layer = JsonQuotaLayer::new(
        store.clone(),
        StaticScopeExtractor::new(scope.clone()),
        StaticPolicyResolver::new(policy),
    )
    .with_max_request_bytes(max_bytes);

    let app = Router::new()
        .route(
            "/v1/chat/completions",
            post(|| async {
                panic!("upstream must never be called for 413 payloads");
                #[allow(unreachable_code)]
                ""
            }),
        )
        .layer(layer);

    // Case A: Oversized Content-Length header -> immediate 413.
    let req_cl = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header(CONTENT_LENGTH, "3000000")
        .body(AxumBody::from(vec![b'a'; 16]))
        .unwrap();
    let resp_cl = app.clone().oneshot(req_cl).await.unwrap();
    assert_eq!(resp_cl.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body_cl = resp_cl.into_body().collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&body_cl).contains("payload_too_large"));

    // Case B: Streaming chunked body with NO Content-Length header exceeding max_bytes -> 413.
    let big_chunks = vec![
        Ok::<_, Infallible>(Frame::data(Bytes::from(vec![b'x'; 150]))),
        Ok::<_, Infallible>(Frame::data(Bytes::from(vec![b'y'; 150]))),
    ];
    let streaming_body = AxumBody::new(StreamBody::new(stream::iter(big_chunks)));
    let req_stream = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .body(streaming_body)
        .unwrap();
    let resp_stream = app.oneshot(req_stream).await.unwrap();
    assert_eq!(resp_stream.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Zero quota touched or leaked.
    assert_eq!(store.active_lease_count(), 0);
    assert_eq!(store.remaining_budget(&scope), None);
}

// ---------------------------------------------------------------------------
// 3. Upstream 502 / 400 full refund test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn upstream_4xx_and_5xx_errors_refund_100_percent_of_reservation() {
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());
    let scope = ScopeKey::tenant_scoped("org_err", "org");
    let limit = QuotaUnits::from_tokens(5_000);
    let policy =
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(limit)).with_output_tranche_tokens(500);

    let layer = JsonQuotaLayer::new(
        store.clone(),
        StaticScopeExtractor::new(scope.clone()),
        StaticPolicyResolver::new(policy),
    )
    .with_observer(observer.clone());

    let app = Router::new()
        .route(
            "/bad-gateway",
            post(|| async { (StatusCode::BAD_GATEWAY, "upstream 502") }),
        )
        .route(
            "/bad-request",
            post(|| async { (StatusCode::BAD_REQUEST, "upstream 400") }),
        )
        .layer(layer);

    for (path, expected_status) in [
        ("/bad-gateway", StatusCode::BAD_GATEWAY),
        ("/bad-request", StatusCode::BAD_REQUEST),
    ] {
        let req = Request::builder()
            .method("POST")
            .uri(path)
            .body(AxumBody::from(
                r#"{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hello"}]}"#,
            ))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), expected_status);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert!(!body.is_empty());
    }

    // Both reservations must be 100% refunded!
    assert_eq!(store.active_lease_count(), 0);
    assert_eq!(store.remaining_budget(&scope), Some(5_000));

    let events = observer.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].1, QuotaUnits::ZERO);
    assert_eq!(
        events[0].2,
        TerminationReason::UpstreamError { status: 502 }
    );
    assert_eq!(events[1].1, QuotaUnits::ZERO);
    assert_eq!(
        events[1].2,
        TerminationReason::UpstreamError { status: 400 }
    );
}

// ---------------------------------------------------------------------------
// 4. Content-Encoding: gzip safe-fallback & Accept-Encoding stripping test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn accept_encoding_stripped_by_default_and_gzip_response_uses_byte_ratio_fallback() {
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());
    let scope = ScopeKey::tenant_scoped("org_gzip", "org");
    let policy =
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(10_000)))
            .with_output_tranche_tokens(500);

    // Part A: Verify Accept-Encoding is stripped by default.
    let saw_accept_encoding = Arc::new(Mutex::new(None::<String>));
    let saw_clone = saw_accept_encoding.clone();

    let default_layer = TokenQuotaLayer::new(
        store.clone(),
        StaticScopeExtractor::new(scope.clone()),
        StaticPolicyResolver::new(policy.clone()),
    );
    let mut svc_default =
        tower::ServiceBuilder::new()
            .layer(default_layer)
            .service(tower::service_fn(move |req: Request<Full<Bytes>>| {
                let saw_clone = saw_clone.clone();
                async move {
                    *saw_clone.lock().unwrap() = req
                        .headers()
                        .get(ACCEPT_ENCODING)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                        b"data: {\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":5}}\n\n",
                    ))))
                }
            }));

    let req = Request::builder()
        .header(ACCEPT_ENCODING, "gzip, br")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = svc_default.ready().await.unwrap().call(req).await.unwrap();
    let _ = resp.into_body().collect().await.unwrap();
    assert_eq!(
        *saw_accept_encoding.lock().unwrap(),
        None,
        "Accept-Encoding must be stripped by default"
    );

    // Part B: Upstream returns `Content-Encoding: gzip` binary bytes -> falls back to ByteRatioParser.
    let gzip_layer = TokenQuotaLayer::new(
        store.clone(),
        StaticScopeExtractor::new(scope.clone()),
        StaticPolicyResolver::new(policy),
    )
    .with_strip_accept_encoding(false)
    .with_parts_estimator(HeaderPartsEstimator::new().with_default_input_tokens(50))
    .with_observer(observer.clone());

    let mut svc_gzip = tower::ServiceBuilder::new()
        .layer(gzip_layer)
        .service(tower::service_fn(|_req: Request<Full<Bytes>>| async move {
            // 400 opaque gzip-like bytes -> ByteRatioParser estimates 400 / 4 = 100 output tokens.
            let mut resp =
                Response::new(Full::new(Bytes::from([0x1f, 0x8b, 0x08, 0x00].repeat(100))));
            resp.headers_mut()
                .insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            Ok::<_, Infallible>(resp)
        }));

    let req2 = Request::builder()
        .header(ACCEPT_ENCODING, "gzip")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp2 = svc_gzip.ready().await.unwrap().call(req2).await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let _ = resp2.into_body().collect().await.unwrap();

    let events = observer.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    // 50 input + 100 byte-ratio output = 150 tokens, settled via CompletedEstimated (not 0!).
    assert_eq!(events[0].1, QuotaUnits::from_tokens(150));
    assert_eq!(events[0].2, TerminationReason::CompletedEstimated);
}

// ---------------------------------------------------------------------------
// 5. End-to-end Axum Router: include_usage injection, NanoUsd billing, headers & 429
// ---------------------------------------------------------------------------

#[tokio::test]
async fn axum_router_end_to_end_include_usage_headers_and_429() {
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());

    // Prepaid $0.05 budget (50_000_000 NanoUsd) + rate limit ($0.05 burst, $0.01/sec refill).
    let policy = QuotaPolicy::rate_and_budget(
        RateLimitSpec::new(QuotaUnits::from_usd_cents(5), QuotaUnits::from_usd_cents(1)),
        BudgetLedgerSpec::prepaid(QuotaUnits::from_usd_cents(5)),
    )
    .with_output_tranche_tokens(500);

    // $10 / 1M input (10_000 NanoUsd/tok), $20 / 1M output (20_000 NanoUsd/tok)
    let pricing =
        ModelMapPricingResolver::new(ModelPricing::from_usd_per_mtok(10.0, 5.0, 0.0, 20.0, 20.0));

    let layer = JsonQuotaLayer::new(
        store.clone(),
        HeaderScopeExtractor::new(HeaderName::from_static("x-tenant-id")),
        StaticPolicyResolver::new(policy),
    )
    .with_pricing_resolver(pricing)
    .with_parser_factory(ProviderFormat::OpenAi)
    .with_header_mode(ResponseHeaderMode::XQuotaAndIetf)
    .with_observer(observer.clone());

    let app = Router::new()
        .route(
            "/v1/chat/completions",
            post(|body: Bytes| async move {
                // Verify JsonQuotaLayer auto-injected include_usage: true!
                let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(
                    v["stream_options"]["include_usage"],
                    serde_json::Value::Bool(true),
                    "JsonQuotaLayer must inject include_usage=true on streaming OpenAI requests"
                );
                // 1_000 input ($0.01) + 1_000 output ($0.02) = $0.03 total (30_000_000 NanoUsd)
                let sse = Bytes::from_static(
                    b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":1000}}\n\ndata: [DONE]\n\n",
                );
                let mut resp = Response::new(AxumBody::from(sse));
                resp.headers_mut()
                    .insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
                resp
            }),
        )
        .layer(layer);

    // Missing header -> 401 Unauthorized.
    let req_no_auth = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .body(AxumBody::from(r#"{"model":"gpt-4o","stream":true}"#))
        .unwrap();
    let resp_401 = app.clone().oneshot(req_no_auth).await.unwrap();
    assert_eq!(resp_401.status(), StatusCode::UNAUTHORIZED);

    // Valid request -> 200 OK with X-Quota-* and IETF RateLimit-* headers.
    let req1 = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("x-tenant-id", "org_axum")
        .body(AxumBody::from(
            r#"{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hello"}]}"#,
        ))
        .unwrap();
    let resp1 = app.clone().oneshot(req1).await.unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    assert!(resp1.headers().contains_key(X_QUOTA_LIMIT));
    assert!(resp1.headers().contains_key(X_QUOTA_REMAINING));
    assert!(resp1.headers().contains_key(RATELIMIT_LIMIT));
    assert!(resp1.headers().contains_key(RATELIMIT_REMAINING));
    let _ = resp1.into_body().collect().await.unwrap();

    // Settled exact $0.03 -> $0.02 (20_000_000 NanoUsd) remaining in budget!
    let scope = ScopeKey::tenant_scoped("org_axum", "org");
    assert_eq!(store.remaining_budget(&scope), Some(20_000_000));

    // Request 2 with max_tokens=2000 (clamped to tranche 500 -> $0.01 output + input):
    // Let's send a larger prompt (~$0.025 input) -> exceeds remaining $0.02 -> 429 Too Many Requests!
    let large_prompt = "a".repeat(10_000); // ~2_500 input tokens = $0.025 > $0.02 remaining
    let req2 = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("x-tenant-id", "org_axum")
        .body(AxumBody::from(format!(
            r#"{{"model":"gpt-4o","stream":true,"messages":[{{"role":"user","content":"{large_prompt}"}}]}}"#
        )))
        .unwrap();
    let resp_429 = app.oneshot(req2).await.unwrap();
    assert_eq!(resp_429.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(resp_429.headers().contains_key(X_QUOTA_LIMIT));
    assert!(resp_429.headers().contains_key(X_QUOTA_REMAINING));
    // Note: rate bucket exhausted first ($0.02 available, $0.01/s refill) -> Retry-After MUST be present!
    assert!(resp_429.headers().contains_key(RETRY_AFTER));
}

// Verify TokenQuotaService's `poll_ready` works with raw custom Tower services too.
#[tokio::test]
async fn token_quota_pre_headers_cancellation_refunds_100_percent() {
    struct NeverReadyBodyService;

    impl Service<Request<Full<Bytes>>> for NeverReadyBodyService {
        type Response = Response<Full<Bytes>>;
        type Error = Infallible;
        type Future =
            Pin<Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: Request<Full<Bytes>>) -> Self::Future {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(Response::new(Full::new(Bytes::new())))
            })
        }
    }

    impl Clone for NeverReadyBodyService {
        fn clone(&self) -> Self {
            Self
        }
    }

    let store = Arc::new(MemoryStore::new());
    let scope = ScopeKey::tenant_scoped("org_pre_cancel", "org");
    let policy =
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(1_000)))
            .with_output_tranche_tokens(400);

    let layer = TokenQuotaLayer::new(
        store.clone(),
        StaticScopeExtractor::new(scope.clone()),
        StaticPolicyResolver::new(policy),
    )
    .with_parts_estimator(HeaderPartsEstimator::new().with_output_tranche(400));

    let mut svc = tower::ServiceBuilder::new()
        .layer(layer)
        .service(NeverReadyBodyService);

    let req = Request::builder()
        .header(CONTENT_LENGTH, "400") // 100 input + 400 output = 500 reserved
        .body(Full::new(Bytes::new()))
        .unwrap();

    // Start call, poll once, then drop future before upstream headers return!
    let fut = svc.ready().await.unwrap().call(req);
    assert_eq!(store.remaining_budget(&scope), Some(500));
    let timed_out = tokio::time::timeout(Duration::from_millis(10), fut).await;
    assert!(timed_out.is_err());

    // Future was dropped -> 100% refunded synchronously!
    assert_eq!(store.active_lease_count(), 0);
    assert_eq!(store.remaining_budget(&scope), Some(1_000));
}
