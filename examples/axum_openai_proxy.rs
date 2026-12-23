//! Minimal Axum 0.8 OpenAI-compatible streaming SSE server protected by `JsonQuotaLayer`.
//!
//! Run with:
//! ```bash
//! cargo run --example axum_openai_proxy
//! ```
//!
//! Then send a streaming chat completion request:
//! ```bash
//! curl -N http://127.0.0.1:3000/v1/chat/completions \
//!   -H "content-type: application/json" \
//!   -H "x-tenant-id: org_acme" \
//!   -H "x-user-id: user_42" \
//!   -d '{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"Hello!"}]}'
//! ```

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::header::{HeaderName, CONTENT_TYPE};
use axum::http::{HeaderValue, Response};
use axum::routing::post;
use axum::Router;
use bytes::Bytes;
use futures_util::stream;
use tower_token_quota::{
    BudgetLedgerSpec, HeaderScopeExtractor, JsonQuotaLayer, MemoryStore, MidStreamAction,
    ModelMapPricingResolver, ModelPricing, ProviderFormat, QuotaObserver, QuotaPolicy, QuotaUnits,
    RateLimitSpec, ResponseHeaderMode, SettleEvent, StaticPolicyResolver,
};

struct LoggingObserver;

impl QuotaObserver for LoggingObserver {
    fn on_settle(&self, event: &SettleEvent<'_>) {
        println!(
            "[settle] lease={:?} scopes={:?} reserved={} actual={} refunded={} reason={:?}",
            event.lease_id,
            event.scopes,
            event.reserved,
            event.actual_cost,
            event.refunded(),
            event.reason,
        );
    }
}

async fn mock_chat_completions(body: Bytes) -> Response<Body> {
    // Notice `JsonQuotaLayer` automatically injected `"stream_options":{"include_usage":true}`!
    let body_preview = String::from_utf8_lossy(&body);
    let saw_include_usage = body_preview.contains("\"include_usage\":true");

    let chunks: Vec<Result<Bytes, Infallible>> = vec![
        Ok(Bytes::from(format!(
            "data: {{\"id\":\"chatcmpl-demo\",\"choices\":[{{\"delta\":{{\"content\":\"Hello from Axum! (include_usage={saw_include_usage}) \"}}}}]}}\n\n"
        ))),
        Ok(Bytes::from_static(
            b"data: {\"id\":\"chatcmpl-demo\",\"choices\":[{\"delta\":{\"content\":\"Streaming under zero-leak NanoUsd quota.\"}}]}\n\n",
        )),
        Ok(Bytes::from_static(
            b"data: {\"id\":\"chatcmpl-demo\",\"choices\":[],\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":32,\"prompt_tokens_details\":{\"cached_tokens\":40}}}\n\n",
        )),
        Ok(Bytes::from_static(b"data: [DONE]\n\n")),
    ];

    let mut resp = Response::new(Body::from_stream(stream::iter(chunks)));
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    resp
}

#[tokio::main]
async fn main() {
    let store = Arc::new(MemoryStore::new());

    // $1.00 daily budget + $0.25/s burst rate limit per scope, 1,024-token progressive tranches.
    let policy = QuotaPolicy::rate_and_budget(
        RateLimitSpec::new(
            QuotaUnits::from_usd_cents(25),
            QuotaUnits::from_usd_cents(5),
        ),
        BudgetLedgerSpec::fixed_window(QuotaUnits::from_usd(1), Duration::from_secs(86_400)),
    )
    .with_output_tranche_tokens(1_024);

    let pricing = ModelMapPricingResolver::new(ModelPricing::from_usd_per_mtok(
        2.50, 1.25, 0.0, 10.00, 10.00,
    ))
    .with_model(
        "gpt-4o-mini",
        ModelPricing::from_usd_per_mtok(0.15, 0.075, 0.0, 0.60, 0.60),
    );

    let quota_layer = JsonQuotaLayer::new(
        store,
        HeaderScopeExtractor::new(HeaderName::from_static("x-tenant-id"))
            .with_user_header(HeaderName::from_static("x-user-id")),
        StaticPolicyResolver::new(policy),
    )
    .with_pricing_resolver(pricing)
    .with_parser_factory(ProviderFormat::OpenAi)
    .with_mid_stream_action(MidStreamAction::InjectSseErrorAndClose)
    .with_header_mode(ResponseHeaderMode::XQuotaAndIetf)
    .with_observer(Arc::new(LoggingObserver));

    let app = Router::new()
        .route("/v1/chat/completions", post(mock_chat_completions))
        .layer(quota_layer);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000")
        .await
        .expect("bind 127.0.0.1:3000");
    println!("Listening on http://127.0.0.1:3000/v1/chat/completions");
    axum::serve(listener, app).await.expect("serve axum");
}
