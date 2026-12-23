//! Reproducible 50-stream concurrent burst-leak & false-429 starvation benchmark.
//!
//! Run with:
//! ```bash
//! cargo run --release --example burst_leak_demo
//! ```

use std::convert::Infallible;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::stream;
use http::header::CONTENT_TYPE;
use http::{HeaderValue, Request, Response, StatusCode};
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody};
use tokio::sync::Barrier;
use tower::{Service, ServiceBuilder, ServiceExt};
use tower_token_quota::{
    BudgetLedgerSpec, JsonQuotaLayer, MemoryStore, MidStreamAction, ModelPricing, ProviderFormat,
    QuotaObserver, QuotaPolicy, QuotaUnits, ScopeKey, SettleEvent, StaticPolicyResolver,
    StaticPricingResolver, StaticScopeExtractor, TerminationReason,
};

const BUDGET_USD_CENTS: u64 = 100; // $1.00 hard tenant budget
const TOTAL_STREAMS: usize = 50;
const DISCONNECT_COUNT: usize = 20;

// Frontier-tier pricing: $3.00 / 1M input (3_000 NanoUsd/tok), $15.00 / 1M output (15_000 NanoUsd/tok).
fn frontier_pricing() -> ModelPricing {
    ModelPricing::from_usd_per_mtok(3.0, 0.30, 3.75, 15.0, 15.0)
}

fn fmt_usd(nanos: u64) -> String {
    format!("${:.4}", nanos as f64 / QuotaUnits::NANO_PER_USD as f64)
}

#[derive(Default)]
struct DemoObserver {
    billed_nanos: AtomicU64,
    refunded_nanos: AtomicU64,
    cancelled: AtomicUsize,
    cutoffs: AtomicUsize,
}

impl QuotaObserver for DemoObserver {
    fn on_settle(&self, event: &SettleEvent<'_>) {
        self.billed_nanos
            .fetch_add(event.actual_cost.as_u64(), Ordering::Relaxed);
        self.refunded_nanos
            .fetch_add(event.refunded().as_u64(), Ordering::Relaxed);
        match event.reason {
            TerminationReason::ClientCancelled => {
                self.cancelled.fetch_add(1, Ordering::Relaxed);
            }
            TerminationReason::QuotaCutOff => {
                self.cutoffs.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

/// Build an async OpenAI SSE stream of `output_tokens` tokens (emitted in 250-token chunks
/// with a tiny async delay to model real concurrent streaming overlap).
fn make_sse_stream(
    input_tokens: u64,
    output_tokens: u64,
    chunk_tokens: u64,
    chunk_delay: Duration,
) -> StreamBody<impl futures_util::Stream<Item = Result<Frame<Bytes>, Infallible>>> {
    let chunk_count = (output_tokens / chunk_tokens).max(1);
    let chunk_text = "a".repeat((chunk_tokens * 4) as usize);

    let s = stream::unfold(0u64, move |step| {
        let chunk_text = chunk_text.clone();
        async move {
            if step < chunk_count {
                tokio::time::sleep(chunk_delay).await;
                let frame = Bytes::from(format!(
                    "data: {{\"id\":\"chatcmpl-bench\",\"choices\":[{{\"delta\":{{\"content\":\"{chunk_text}\"}}}}]}}\n\n"
                ));
                Some((Ok(Frame::data(frame)), step + 1))
            } else if step == chunk_count {
                let usage = Bytes::from(format!(
                    "data: {{\"id\":\"chatcmpl-bench\",\"choices\":[],\"usage\":{{\"prompt_tokens\":{input_tokens},\"completion_tokens\":{output_tokens}}}}}\n\ndata: [DONE]\n\n"
                ));
                Some((Ok(Frame::data(usage)), step + 1))
            } else {
                None
            }
        }
    });

    StreamBody::new(s)
}

struct BurstStats {
    actual_upstream_spent_nanos: u64,
    admitted: usize,
    rejected_429: usize,
    leaked_leases: usize,
    short_chat_false_429_pct: f64,
}

/// 1. Naive Post-Hoc Limiter: checks `balance > 0` before calling upstream, debits only at EOF.
async fn run_naive_post_hoc(pricing: ModelPricing) -> BurstStats {
    let budget = QuotaUnits::from_usd_cents(BUDGET_USD_CENTS).as_u64() as i64;
    let remaining = Arc::new(AtomicI64::new(budget));
    let upstream_burned = Arc::new(AtomicU64::new(0));
    let admitted = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(TOTAL_STREAMS));

    let mut handles = Vec::with_capacity(TOTAL_STREAMS);
    for idx in 0..TOTAL_STREAMS {
        let remaining = remaining.clone();
        let upstream_burned = upstream_burned.clone();
        let admitted = admitted.clone();
        let rejected = rejected.clone();
        let barrier = barrier.clone();

        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            // Naive pre-check: all 50 concurrent streams see balance > 0 before stream #1 finishes!
            if remaining.load(Ordering::SeqCst) <= 0 {
                rejected.fetch_add(1, Ordering::Relaxed);
                return;
            }
            admitted.fetch_add(1, Ordering::Relaxed);

            let input_tokens = 500u64;
            let disconnects_early = idx < DISCONNECT_COUNT;
            let streamed_out = if disconnects_early { 2_000 } else { 14_000 };

            tokio::time::sleep(Duration::from_millis(if disconnects_early {
                10
            } else {
                40
            }))
            .await;

            let actual_cost = pricing
                .input_cost(input_tokens)
                .saturating_add(pricing.output_cost(streamed_out))
                .as_u64();
            upstream_burned.fetch_add(actual_cost, Ordering::Relaxed);

            // Post-hoc limiter only debits on completed streams (disconnected streams aren't even billed).
            if !disconnects_early {
                remaining.fetch_sub(actual_cost as i64, Ordering::SeqCst);
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    BurstStats {
        actual_upstream_spent_nanos: upstream_burned.load(Ordering::SeqCst),
        admitted: admitted.load(Ordering::SeqCst),
        rejected_429: rejected.load(Ordering::SeqCst),
        leaked_leases: 0,
        short_chat_false_429_pct: 0.0,
    }
}

fn try_deduct(atomic: &AtomicU64, amount: u64) -> bool {
    let mut cur = atomic.load(Ordering::SeqCst);
    loop {
        let Some(next) = cur.checked_sub(amount) else {
            return false;
        };
        match atomic.compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(observed) => cur = observed,
        }
    }
}

/// 2. Monolithic 32k/64k Pre-Reservation (no progressive tranches, no Drop guard on client abort).
async fn run_monolithic_pre_reserve(pricing: ModelPricing) -> BurstStats {
    let budget = QuotaUnits::from_usd_cents(BUDGET_USD_CENTS);
    // Reserving a 64k output window up front = 64_000 * $15/1M = $0.96 per concurrent stream!
    let monolithic_reserve = pricing
        .input_cost(500)
        .saturating_add(pricing.output_cost(64_000));

    // Part A: 50-stream burst with 20 disconnects (no Drop refund -> leaked reservations!).
    let remaining = Arc::new(AtomicU64::new(budget.as_u64()));
    let upstream_burned = Arc::new(AtomicU64::new(0));
    let admitted = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let leaked = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(TOTAL_STREAMS));

    let mut handles = Vec::with_capacity(TOTAL_STREAMS);
    for idx in 0..TOTAL_STREAMS {
        let remaining = remaining.clone();
        let upstream_burned = upstream_burned.clone();
        let admitted = admitted.clone();
        let rejected = rejected.clone();
        let leaked = leaked.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let reserved = try_deduct(&remaining, monolithic_reserve.as_u64());
            if !reserved {
                rejected.fetch_add(1, Ordering::Relaxed);
                return;
            }
            admitted.fetch_add(1, Ordering::Relaxed);
            let disconnects_early = idx < DISCONNECT_COUNT;
            let out_toks = if disconnects_early { 2_000 } else { 14_000 };
            let actual = pricing
                .input_cost(500)
                .saturating_add(pricing.output_cost(out_toks))
                .as_u64();
            upstream_burned.fetch_add(actual, Ordering::Relaxed);
            if disconnects_early {
                // Without a Drop guard, cancelled future leaks the monolithic reservation!
                leaked.fetch_add(1, Ordering::Relaxed);
            } else {
                let refund = monolithic_reserve.as_u64().saturating_sub(actual);
                remaining.fetch_add(refund, Ordering::SeqCst);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Part B: 50 concurrent short "Hi" prompts (each actually costs $0.001) hitting $1.00 budget.
    // Because each reserves 64k ($0.96), only 1 of 50 fits -> 98% false 429 starvation!
    let rem_short = Arc::new(AtomicU64::new(budget.as_u64()));
    let short_rejected = Arc::new(AtomicUsize::new(0));
    let barrier_short = Arc::new(Barrier::new(TOTAL_STREAMS));
    let mut short_handles = Vec::with_capacity(TOTAL_STREAMS);
    for _ in 0..TOTAL_STREAMS {
        let rem_short = rem_short.clone();
        let short_rejected = short_rejected.clone();
        let barrier_short = barrier_short.clone();
        short_handles.push(tokio::spawn(async move {
            barrier_short.wait().await;
            let ok = try_deduct(&rem_short, monolithic_reserve.as_u64());
            if !ok {
                short_rejected.fetch_add(1, Ordering::Relaxed);
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
            let actual = pricing
                .input_cost(20)
                .saturating_add(pricing.output_cost(40))
                .as_u64();
            rem_short.fetch_add(
                monolithic_reserve.as_u64().saturating_sub(actual),
                Ordering::SeqCst,
            );
        }));
    }
    for h in short_handles {
        h.await.unwrap();
    }

    BurstStats {
        actual_upstream_spent_nanos: upstream_burned.load(Ordering::SeqCst),
        admitted: admitted.load(Ordering::SeqCst),
        rejected_429: rejected.load(Ordering::SeqCst),
        leaked_leases: leaked.load(Ordering::SeqCst),
        short_chat_false_429_pct: (short_rejected.load(Ordering::SeqCst) as f64
            / TOTAL_STREAMS as f64)
            * 100.0,
    }
}

/// 3. `tower-token-quota`: Progressive 1,024-token tranches + 75% lookahead + Drop-safe refunds.
async fn run_tower_token_quota(pricing: ModelPricing) -> (BurstStats, Duration) {
    let budget = QuotaUnits::from_usd_cents(BUDGET_USD_CENTS);
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(DemoObserver::default());
    let scope = ScopeKey::tenant_scoped("org_demo", "org");

    let policy = QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(budget))
        .with_output_tranche_tokens(1_024);

    let layer = JsonQuotaLayer::new(
        store.clone(),
        StaticScopeExtractor::new(scope.clone()),
        StaticPolicyResolver::new(policy),
    )
    .with_pricing_resolver(StaticPricingResolver::new(pricing))
    .with_parser_factory(ProviderFormat::OpenAi)
    .with_mid_stream_action(MidStreamAction::InjectSseErrorAndClose)
    .with_observer(observer.clone());

    let svc = ServiceBuilder::new()
        .layer(layer)
        .service(tower::service_fn(|_req: Request<Full<Bytes>>| async move {
            let body = make_sse_stream(500, 14_000, 250, Duration::from_millis(1));
            let mut resp = Response::new(body);
            resp.headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
            Ok::<_, Infallible>(resp)
        }));

    let admitted = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(TOTAL_STREAMS));
    let start = Instant::now();

    let mut handles = Vec::with_capacity(TOTAL_STREAMS);
    for idx in 0..TOTAL_STREAMS {
        let mut s = svc.clone();
        let admitted = admitted.clone();
        let rejected = rejected.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let req = Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .body(Full::new(Bytes::from(format!(
                    r#"{{"model":"claude-sonnet","stream":true,"messages":[{{"role":"user","content":"{}"}}]}}"#,
                    "p".repeat(2_000) // ~500 input tokens
                ))))
                .unwrap();

            let resp = s.ready().await.unwrap().call(req).await.unwrap();
            if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                rejected.fetch_add(1, Ordering::Relaxed);
                return;
            }
            admitted.fetch_add(1, Ordering::Relaxed);

            let mut body = Box::pin(resp.into_body());
            if idx < DISCONNECT_COUNT {
                // Abrupt client TCP disconnect after 4 SSE frames (~1,000 tokens)!
                for _ in 0..4 {
                    if body.frame().await.is_none() {
                        break;
                    }
                }
                drop(body);
            } else {
                while let Some(Ok(_)) = body.frame().await {}
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }
    let elapsed = start.elapsed();

    let total_billed = observer.billed_nanos.load(Ordering::SeqCst);
    let leaked_leases = store.active_lease_count();
    assert_eq!(leaked_leases, 0, "tower-token-quota must leak 0 leases");
    assert!(
        total_billed <= budget.as_u64(),
        "total billed ({total_billed}) must never exceed budget ({})",
        budget.as_u64()
    );

    // Part B: 50 concurrent short "Hi" prompts against a fresh $1.00 budget -> 0% false 429!
    let store_short = Arc::new(MemoryStore::new());
    let policy_short = QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(budget))
        .with_output_tranche_tokens(1_024);
    let layer_short = JsonQuotaLayer::new(
        store_short.clone(),
        StaticScopeExtractor::new(ScopeKey::tenant_scoped("org_short", "org")),
        StaticPolicyResolver::new(policy_short),
    )
    .with_pricing_resolver(StaticPricingResolver::new(pricing))
    .with_parser_factory(ProviderFormat::OpenAi);

    let svc_short = ServiceBuilder::new().layer(layer_short).service(tower::service_fn(
        |_req: Request<Full<Bytes>>| async move {
            let sse = Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"content\":\"Hi there!\"}}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":40}}\n\ndata: [DONE]\n\n",
            );
            Ok::<_, Infallible>(Response::new(Full::new(sse)))
        },
    ));

    let short_rejected = Arc::new(AtomicUsize::new(0));
    let barrier_short = Arc::new(Barrier::new(TOTAL_STREAMS));
    let mut short_handles = Vec::with_capacity(TOTAL_STREAMS);
    for _ in 0..TOTAL_STREAMS {
        let mut s = svc_short.clone();
        let short_rejected = short_rejected.clone();
        let barrier_short = barrier_short.clone();
        short_handles.push(tokio::spawn(async move {
            barrier_short.wait().await;
            let req = Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .body(Full::new(Bytes::from_static(
                    br#"{"model":"claude-sonnet","stream":true,"messages":[{"role":"user","content":"Hi"}]}"#,
                )))
                .unwrap();
            let resp = s.ready().await.unwrap().call(req).await.unwrap();
            if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                short_rejected.fetch_add(1, Ordering::Relaxed);
                return;
            }
            let _ = resp.into_body().collect().await.unwrap();
        }));
    }
    for h in short_handles {
        h.await.unwrap();
    }

    let stats = BurstStats {
        actual_upstream_spent_nanos: total_billed,
        admitted: admitted.load(Ordering::SeqCst),
        rejected_429: rejected.load(Ordering::SeqCst),
        leaked_leases,
        short_chat_false_429_pct: (short_rejected.load(Ordering::SeqCst) as f64
            / TOTAL_STREAMS as f64)
            * 100.0,
    };
    (stats, elapsed)
}

#[tokio::main]
async fn main() {
    let pricing = frontier_pricing();
    let budget_nanos = QuotaUnits::from_usd_cents(BUDGET_USD_CENTS).as_u64();

    println!("==========================================================================");
    println!("  tower-token-quota — 50-Stream Concurrent Burst-Leak & Starvation Demo");
    println!("==========================================================================");
    println!("Scenario:");
    println!("  • Hard Tenant Budget      : $1.00 (1,000,000,000 NanoUsd)");
    println!("  • Model Pricing           : $3.00 / 1M input · $15.00 / 1M output");
    println!("  • Concurrent Burst        : {TOTAL_STREAMS} parallel SSE streams ({DISCONNECT_COUNT} abrupt mid-stream drops)");
    println!("  • Short-Prompt Concurrency: {TOTAL_STREAMS} parallel \"Hi\" chat streams\n");

    let naive = run_naive_post_hoc(pricing).await;
    let mono = run_monolithic_pre_reserve(pricing).await;
    let (ttq, elapsed) = run_tower_token_quota(pricing).await;

    let overrun_pct = |spent: u64| -> f64 {
        if spent <= budget_nanos {
            0.0
        } else {
            ((spent - budget_nanos) as f64 / budget_nanos as f64) * 100.0
        }
    };

    println!("| Strategy | Spent vs $1.00 Cap | Budget Overrun | Short-Chat False 429s | Leaked Leases | Admitted / 429 |");
    println!("|---|---:|---:|---:|---:|---:|");
    println!(
        "| **Naive Post-Hoc Limiter** | {} | **{:.1}%** | {:.1}% | {} | {} / {} |",
        fmt_usd(naive.actual_upstream_spent_nanos),
        overrun_pct(naive.actual_upstream_spent_nanos),
        naive.short_chat_false_429_pct,
        naive.leaked_leases,
        naive.admitted,
        naive.rejected_429,
    );
    println!(
        "| **Monolithic 64k Pre-Reserve** | {} | {:.1}% | **{:.1}%** | **{}** | {} / {} |",
        fmt_usd(mono.actual_upstream_spent_nanos),
        overrun_pct(mono.actual_upstream_spent_nanos),
        mono.short_chat_false_429_pct,
        mono.leaked_leases,
        mono.admitted,
        mono.rejected_429,
    );
    println!(
        "| **`tower-token-quota` (1k Tranche + Drop Guard)** | **{}** | **{:.1}%** | **{:.1}%** | **{}** | {} / {} |",
        fmt_usd(ttq.actual_upstream_spent_nanos),
        overrun_pct(ttq.actual_upstream_spent_nanos),
        ttq.short_chat_false_429_pct,
        ttq.leaked_leases,
        ttq.admitted,
        ttq.rejected_429,
    );
    println!(
        "\nCompleted tower-token-quota 50-stream burst in {:.2?}.",
        elapsed
    );
}
