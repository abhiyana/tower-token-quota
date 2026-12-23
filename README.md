# `tower-token-quota`

Cancellation-safe, two-phase streaming LLM token and micro-dollar (`NanoUsd`) quota middleware for **Tower**, **Axum**, **Hyper**, and **Tonic**.

Standard HTTP rate limiters (`1 request = 1 unit`) break on LLM endpoints: a 40-token prompt (`$0.0001`) and a 120k-token reasoning stream (`$1.80`) differ by **18,000x**, concurrent SSE streams race past post-hoc limits, monolithic `max_tokens` pre-reservation starves short chat traffic, and mid-stream TCP disconnects leak reservations or enable free-token exploits.

`tower-token-quota` fixes all five with **integer `NanoUsd` accounting**, **progressive streaming tranche leasing**, **75% proactive lookahead top-ups**, **split-chunk provider SSE parsing**, and **`Drop`-guaranteed settlement**.

---

## Reproducible Proof: 50-Stream Burst-Leak & Starvation Benchmark

Reproduce locally with `cargo run --release --example burst_leak_demo`:

- **Scenario**: **50 concurrent SSE agent streams** hitting a tenant with a hard **$1.00** budget (`$3.00 / 1M` input, `$15.00 / 1M` output) + **20 abrupt mid-stream TCP disconnects**, plus a **50-stream concurrent short `"Hi"` chat burst**.

| Strategy | Spent vs $1.00 Cap | Budget Overrun | Short-Chat False `429`s | Leaked Leases |
|---|---:|---:|---:|---:|
| **Naive Post-Hoc Limiter** | $6.9750 | **597.5%** | 0.0% | 0 |
| **Monolithic 64k Pre-Reserve** | $0.2115 | 0.0% | **98.0%** | 0* |
| **`tower-token-quota` (1k Tranche + `Drop` Guard)** | **$0.9940** | **0.0%** | **0.0%** | **0** |

*\*Monolithic 64k pre-reservation admits only 1 of 50 streams at a time; when that stream aborts without a `Drop` guard, its entire $0.96 reservation leaks permanently.*

### Hot-Path Latency (`cargo bench`)

Measured via Criterion (`benches/throughput_and_leak.rs`, Apple Silicon):

| Benchmark | Median Time |
|---|---:|
| `MemoryStore` single-scope **reserve + settle** | **431 ns** |
| `MemoryStore` multi-scope (`Org + User`) atomic **reserve + settle** | **641 ns** |
| `OpenAiParser` SSE delta frame (zero `serde_json` Pass 1) | **325 ns** |
| `OpenAiParser` final `"usage"` frame | **454 ns** |

---

## Quick Start (Axum 0.8 + `JsonQuotaLayer`)

```rust
use std::sync::Arc;
use std::time::Duration;
use axum::{routing::post, Router};
use http::header::HeaderName;
use tower_token_quota::{
    BudgetLedgerSpec, HeaderScopeExtractor, JsonQuotaLayer, MemoryStore,
    MidStreamAction, ModelMapPricingResolver, ModelPricing, ProviderFormat,
    QuotaPolicy, QuotaUnits, RateLimitSpec, ResponseHeaderMode,
    StaticPolicyResolver,
};

# async fn chat_handler(body: bytes::Bytes) -> String { String::from_utf8_lossy(&body).into_owned() }
# fn build_router() -> Router {
let store = Arc::new(MemoryStore::new());

// $1.00 daily budget + $0.25 burst ($0.05/sec refill), 1,024-token progressive tranches
let policy = QuotaPolicy::rate_and_budget(
    RateLimitSpec::new(QuotaUnits::from_usd_cents(25), QuotaUnits::from_usd_cents(5)),
    BudgetLedgerSpec::fixed_window(QuotaUnits::from_usd(1), Duration::from_secs(86_400)),
)
.with_output_tranche_tokens(1_024);

// Exact NanoUsd rates (1 USD = 1_000_000_000 units; zero floating-point drift)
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
.with_header_mode(ResponseHeaderMode::XQuotaAndIetf);

Router::new()
    .route("/v1/chat/completions", post(chat_handler))
    .layer(quota_layer)
# }
```

For zero-buffer stream-through on arbitrary `http_body::Body` types (raw Hyper, Axum, or Tonic gRPC), use [`TokenQuotaLayer`](src/tower/mod.rs) instead of `JsonQuotaLayer`.

Run the full runnable Axum proxy example:

```bash
cargo run --example axum_openai_proxy
```

---

## Key Architecture Highlights

- **Zero-Float Financial Accounting (`NanoUsd`)**: All balances use integer `QuotaUnits(u64)` (`1 USD = 1_000_000_000` NanoUsd — exact down to `$0.01 / 1M` tokens with zero float drift) and `u128` lazy token-bucket refill math (immune to 100-year idle overflow and high-RPS fractional tick loss).
- **Provider Double-Billing Prevention**: Normalizes provider wire formats into 5 mutually exclusive buckets (`uncached_input`, `cache_read`, `cache_write`, `output`, `reasoning`):

| Provider & Endpoint | Cached / Reasoning Normalization |
|---|---|
| **OpenAI Chat Completions** (`/v1/chat/completions`) | `uncached = prompt_tokens - cached_tokens`; `output = completion_tokens - reasoning_tokens` |
| **OpenAI Responses API** (`/v1/responses`) | `uncached = input_tokens - cached_tokens`; `output = output_tokens - reasoning_tokens` |
| **Anthropic Messages API** (`/v1/messages`) | `input_tokens` already excludes `cache_read_input_tokens` & `cache_creation_input_tokens`; merges `message_start` + `message_delta` |
| **Google Gemini** (`streamGenerateContent`) | `uncached = promptTokenCount - cachedContentTokenCount`; `reasoning = thoughtsTokenCount` |

- **Split-Chunk SSE Scanner & Anti-Exploit Fallback**: Zero-copy `memchr` line scanner (with 64 KiB line DoS cap) tolerates arbitrary TCP chunk splits (tested at every 1-byte boundary). Automatically injects `stream_options.include_usage = true` in `JsonQuotaLayer`, and keeps an always-on Pass-1 live delta counter so missing `"usage"` frames or mid-stream aborts never bill as `0`.
- **Proactive 75% Lookahead & `Drop`-Safe `LeaseGuard`**: Synchronous `MemoryStore` top-ups run in `<500ns` inside `Body::poll_frame` without `Box::pin`; async stores launch lookahead top-ups at 75% utilization while forwarding the remaining 25% of paid tokens without stalling. Abrupt client disconnects settle synchronously in `Drop` with zero leaked leases.
- **Strict Tower Readiness & OOM/Compression Guards**: Preserves Tower's `poll_ready` contract under `Buffer` + `ConcurrencyLimit`, enforces a `2 MiB` bounded `413 Payload Too Large` cap in `JsonQuotaLayer`, strips `Accept-Encoding` by default, and falls back safely to `ByteRatioParser` if upstream sends compressed responses.
- **Billing Ledger Hook (`QuotaObserver`)**: Emits `SettleEvent` (with `lease_id`, 5-bucket `TokenUsage`, `reserved`, `actual_cost`, `refunded()`, and `TerminationReason`) for Stripe Meters, ClickHouse, Postgres, or `--features metrics` (`gen_ai.client.token.usage`).

---

## Feature Flags

| Feature | Default | Description |
|---|---:|---|
| `memory` | Yes | Sharded, deadlock-free in-memory `MemoryStore` (64 cache-line-padded shards) |
| `sse` | Yes | Zero-copy `SseLineAccumulator` + OpenAI, Anthropic, and Gemini usage parsers |
| `json` | Yes | `JsonQuotaLayer` bounded pre-flight JSON inspector & `include_usage` injector |
| `redis` | No | Distributed `RedisStore` (Cluster `{tag}` atomic Lua scripts, TTL reaper, disconnect-storm batch coalescer) |
| `hybrid` | No | L1/L2 `HybridStore` (`<500ns` local block leasing + remote `RedisStore` + `FallbackLocal`/`FailClosed`/`FailOpen`) |
| `tiktoken` | No | Exact BPE pre-flight estimation via `TiktokenEstimator` (`tiktoken-rs`) |
| `metrics` | No | `MetricsObserver` exporting `gen_ai.client.token.usage` and `token_quota.*` counters |

---

## License

Dual-licensed under [MIT](https://opensource.org/licenses/MIT) or [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0), at your option.
