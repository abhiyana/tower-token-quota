use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use proptest::prelude::*;
use tower_token_quota::policy::RateBucketState;
use tower_token_quota::{
    BudgetLedgerSpec, LeaseGuard, LeaseId, MemoryStore, MockClock, ModelPricing, QuotaObserver,
    QuotaPolicy, QuotaStore, QuotaUnits, RateLimitSpec, ScopeKey, ScopedPolicy, SettleEvent,
    TerminationReason, TokenUsage,
};

#[derive(Default)]
struct RecordingObserver {
    events: Mutex<Vec<(LeaseId, QuotaUnits, QuotaUnits, TerminationReason)>>,
    rejections: AtomicU64,
}

impl QuotaObserver for RecordingObserver {
    fn on_settle(&self, event: &SettleEvent<'_>) {
        self.events.lock().unwrap().push((
            event.lease_id,
            event.reserved,
            event.actual_cost,
            event.reason,
        ));
    }

    fn on_reject(&self, _scopes: &[ScopeKey], _rejection: &tower_token_quota::Rejection) {
        self.rejections.fetch_add(1, Ordering::Relaxed);
    }
}

// ---------------------------------------------------------------------------
// 1. OpenAI vs. Anthropic vs. Gemini NanoUsd exact cost tests (zero double-billing)
// ---------------------------------------------------------------------------

#[test]
fn openai_vs_anthropic_nanousd_no_double_billing() {
    // Claude / OpenAI style price sheet:
    // Input: $3.00/MTok (3_000 NanoUsd/tok)
    // Cache read: $0.30/MTok (300 NanoUsd/tok)
    // Cache write: $3.75/MTok (3_750 NanoUsd/tok)
    // Output: $15.00/MTok (15_000 NanoUsd/tok)
    // Reasoning: $15.00/MTok (15_000 NanoUsd/tok)
    let pricing = ModelPricing::from_usd_per_mtok(3.0, 0.30, 3.75, 15.0, 15.0);
    assert_eq!(pricing.input_per_token, 3_000);
    assert_eq!(pricing.cache_read_per_token, 300);
    assert_eq!(pricing.cache_write_per_token, 3_750);
    assert_eq!(pricing.output_per_token, 15_000);
    assert_eq!(pricing.reasoning_per_token, 15_000);

    // OpenAI: prompt_tokens=10_000 INCLUDES cached_tokens=8_000 -> 2_000 uncached + 8_000 cached.
    // completion_tokens=1_500 INCLUDES reasoning_tokens=500 -> 1_000 output + 500 reasoning.
    let openai_usage = TokenUsage::from_openai_raw(10_000, 8_000, 1_500, 500);
    assert_eq!(openai_usage.uncached_input_tokens, 2_000);
    assert_eq!(openai_usage.cache_read_tokens, 8_000);
    assert_eq!(openai_usage.cache_write_tokens, 0);
    assert_eq!(openai_usage.output_tokens, 1_000);
    assert_eq!(openai_usage.reasoning_tokens, 500);
    assert_eq!(openai_usage.total_input(), 10_000);
    assert_eq!(openai_usage.total_billed_output(), 1_500);

    // Expected exact NanoUsd:
    // 2_000 * 3_000 = 6_000_000
    // 8_000 * 300   = 2_400_000
    // 1_000 * 15_000 = 15_000_000
    // 500   * 15_000 = 7_500_000
    // Total = 30_900_000 NanoUsd ($0.0309)
    assert_eq!(pricing.cost_of(&openai_usage), QuotaUnits(30_900_000));

    // Anthropic: input_tokens=2_000 ALREADY EXCLUDES cache_read=8_000 & cache_write=1_000.
    let anthropic_usage = TokenUsage::from_anthropic_raw(2_000, 8_000, 1_000, 1_500);
    assert_eq!(anthropic_usage.uncached_input_tokens, 2_000);
    assert_eq!(anthropic_usage.cache_read_tokens, 8_000);
    assert_eq!(anthropic_usage.cache_write_tokens, 1_000);
    assert_eq!(anthropic_usage.output_tokens, 1_500);
    assert_eq!(anthropic_usage.total_input(), 11_000);

    // Expected exact NanoUsd:
    // 2_000 * 3_000  = 6_000_000
    // 8_000 * 300    = 2_400_000
    // 1_000 * 3_750  = 3_750_000
    // 1_500 * 15_000 = 22_500_000
    // Total = 34_650_000 NanoUsd ($0.03465)
    assert_eq!(pricing.cost_of(&anthropic_usage), QuotaUnits(34_650_000));

    // Gemini: promptTokenCount=10_000 includes cached=8_000; thoughts=500 is separate from candidates=1_000.
    let gemini_usage = TokenUsage::from_gemini_raw(10_000, 8_000, 1_000, 500);
    assert_eq!(gemini_usage, openai_usage);
    assert_eq!(pricing.cost_of(&gemini_usage), QuotaUnits(30_900_000));

    // Sub-cent precision: $0.075 / 1M cached tokens = exact 75 NanoUsd per single token.
    let mini_pricing = ModelPricing::from_usd_per_mtok(0.15, 0.075, 0.0, 0.60, 0.60);
    assert_eq!(mini_pricing.input_per_token, 150);
    assert_eq!(mini_pricing.cache_read_per_token, 75);
    assert_eq!(
        mini_pricing.cost_of(&TokenUsage {
            cache_read_tokens: 1,
            ..Default::default()
        }),
        QuotaUnits(75)
    );
}

// ---------------------------------------------------------------------------
// 2. u128 100-year idle token-bucket overflow & fractional precision (proptest)
// ---------------------------------------------------------------------------

proptest! {
    #[test]
    fn rate_bucket_100_year_idle_never_overflows(
        burst in 1u64..=100_000_000_000_000u64,
        refill_per_sec in 0u64..=10_000_000_000_000u64,
        initial_ratio in 0u64..=100u64,
        // Up to ~300 years in nanoseconds (100 years ~= 3.1536e18 ns)
        elapsed_ns in 0u64..=10_000_000_000_000_000_000u64,
    ) {
        let spec = RateLimitSpec::new(QuotaUnits(burst), QuotaUnits(refill_per_sec));
        let start_avail = ((burst as u128 * initial_ratio as u128) / 100) as i128;
        let state = RateBucketState {
            available_units: start_avail,
            remainder_num: 0,
            last_refill_ns: 0,
        };

        let refilled = state.preview_refill(spec, elapsed_ns);
        prop_assert!(refilled.available_units >= start_avail);
        prop_assert!(refilled.available_units <= burst as i128);
        prop_assert!(refilled.remainder_num < 1_000_000_000);
        prop_assert_eq!(refilled.last_refill_ns, elapsed_ns);

        if refilled.available_units == burst as i128 {
            prop_assert_eq!(refilled.remainder_num, 0);
        }

        // Requesting full burst after waiting retry_after must succeed (when refill > 0).
        if refill_per_sec > 0 && refilled.available_units < burst as i128 {
            let wait = refilled.retry_after_for(spec, QuotaUnits(burst)).unwrap();
            let wait_ns = wait.as_nanos().min(u64::MAX as u128) as u64;
            if let Some(future_ns) = elapsed_ns.checked_add(wait_ns) {
                let after_wait = refilled.preview_refill(spec, future_ns);
                prop_assert_eq!(after_wait.available_units, burst as i128);
            }
        }
    }
}

#[test]
fn rate_bucket_high_rps_fractional_ticks_never_lose_refill() {
    // 10 units/sec => 1 unit every 100ms.
    // Poll every 10ms (100 times over 1s) and verify exact +10 units accumulated.
    let spec = RateLimitSpec::new(QuotaUnits(100), QuotaUnits(10));
    let mut state = RateBucketState {
        available_units: 0,
        remainder_num: 0,
        last_refill_ns: 0,
    };

    for step in 1..=100u64 {
        state = state.preview_refill(spec, step * 10_000_000); // +10ms per tick
    }
    assert_eq!(state.available_units, 10);
    assert_eq!(state.remainder_num, 0);
}

#[test]
fn rate_bucket_explicit_100_year_idle_with_mock_clock() {
    let clock = Arc::new(MockClock::new(0, 1_700_000_000_000));
    let store = MemoryStore::with_clock(clock.clone());
    let scope = ScopeKey::tenant_scoped("org_idle", "org");
    let policy = QuotaPolicy::rate_only(RateLimitSpec::new(
        QuotaUnits::from_usd(10),
        QuotaUnits::from_usd(1),
    ));
    let scopes = [ScopedPolicy::new(scope.clone(), policy)];

    // Drain the full $10 burst.
    let g = store
        .try_reserve_sync(LeaseId::next(), &scopes, QuotaUnits::from_usd(10))
        .unwrap()
        .unwrap();
    assert_eq!(g.min_remaining, QuotaUnits::ZERO);

    // Advance 100 years (3_153_600_000 seconds = 3.1536e18 ns).
    clock.advance(Duration::from_secs(100 * 365 * 24 * 3600));

    // Must refill cleanly to exact burst ($10), zero overflow.
    assert_eq!(
        store.available_rate(&scope),
        Some(QuotaUnits::from_usd(10).as_u64() as i128)
    );
    let g2 = store
        .try_reserve_sync(LeaseId::next(), &scopes, QuotaUnits::from_usd(10))
        .unwrap()
        .unwrap();
    assert_eq!(g2.min_remaining, QuotaUnits::ZERO);
}

// ---------------------------------------------------------------------------
// 3. 100-task tokio::spawn concurrent burst invariant (total_spent <= limit)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_100_task_burst_never_exceeds_budget() {
    let limit = QuotaUnits::from_usd(1); // $1.00 = 1_000_000_000 NanoUsd
    let reserve_per_req = QuotaUnits::from_usd_cents(10); // $0.10 per reservation
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());

    let scope = ScopeKey::tenant_scoped("org_burst", "org");
    let policy = QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(limit));
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(scope.clone(), policy)]);

    let total_settled = Arc::new(AtomicU64::new(0));
    let granted_count = Arc::new(AtomicU64::new(0));
    let rejected_count = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(100);
    for task_idx in 0..100u64 {
        let store = store.clone();
        let observer = observer.clone();
        let scopes = scopes.clone();
        let total_settled = total_settled.clone();
        let granted_count = granted_count.clone();
        let rejected_count = rejected_count.clone();

        handles.push(tokio::spawn(async move {
            let lease_id = LeaseId::next();
            match store
                .try_reserve_sync(lease_id, &scopes, reserve_per_req)
                .unwrap()
            {
                Ok(_grant) => {
                    granted_count.fetch_add(1, Ordering::Relaxed);
                    let mut guard = LeaseGuard::new(
                        lease_id,
                        store.clone(),
                        Some(observer.clone()),
                        scopes.clone(),
                        reserve_per_req,
                    );

                    // Simulate work & different settlement outcomes:
                    tokio::task::yield_now().await;
                    match task_idx % 3 {
                        0 => {
                            // Full settle of $0.06 (refund $0.04).
                            let actual = QuotaUnits::from_usd_cents(6);
                            total_settled.fetch_add(actual.as_u64(), Ordering::Relaxed);
                            guard.settle_exact(
                                actual,
                                TokenUsage::default(),
                                TerminationReason::CompletedAuthoritative,
                            );
                        }
                        1 => {
                            // Abrupt mid-stream disconnect after $0.03 live output.
                            let actual = QuotaUnits::from_usd_cents(3);
                            guard.update_live_fallback_cost(actual);
                            total_settled.fetch_add(actual.as_u64(), Ordering::Relaxed);
                            drop(guard);
                        }
                        _ => {
                            // Upstream 502 error -> 100% refund.
                            guard.refund_full(TerminationReason::UpstreamError { status: 502 });
                        }
                    }
                }
                Err(rej) => {
                    rejected_count.fetch_add(1, Ordering::Relaxed);
                    observer.on_reject(&[], &rej);
                }
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    let spent = total_settled.load(Ordering::SeqCst);
    let granted = granted_count.load(Ordering::SeqCst);
    let rejected = rejected_count.load(Ordering::SeqCst);

    assert_eq!(granted + rejected, 100);
    assert!(granted >= 10, "at least 10 x $0.10 reservations must pass");
    assert!(
        spent <= limit.as_u64(),
        "total spent ({spent}) must never exceed budget limit ({})",
        limit.as_u64()
    );
    assert_eq!(store.active_lease_count(), 0, "zero leaked leases");
    assert_eq!(
        store.remaining_budget(&scope),
        Some((limit.as_u64() - spent) as i128),
        "exact conservation of quota units"
    );
    assert_eq!(observer.events.lock().unwrap().len() as u64, granted);
}

// ---------------------------------------------------------------------------
// 4. Multi-scope (User + Org) atomic rollback & deadlock-free concurrency test
// ---------------------------------------------------------------------------

#[test]
fn multi_scope_atomic_rollback_on_partial_rejection() {
    let store = MemoryStore::new();
    let org_scope = ScopeKey::tenant_scoped("org_acme", "org");
    let user_scope = ScopeKey::tenant_scoped("org_acme", "user:42");

    // Org has $0.05 remaining; User has $1.00 remaining.
    let scopes = [
        ScopedPolicy::new(
            user_scope.clone(),
            QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_usd(1))),
        ),
        ScopedPolicy::new(
            org_scope.clone(),
            QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_usd_cents(5))),
        ),
    ];

    // Request $0.10: User would pass, Org fails -> MUST roll back User completely!
    let err = store
        .try_reserve_sync(LeaseId::next(), &scopes, QuotaUnits::from_usd_cents(10))
        .unwrap()
        .unwrap_err();

    assert_eq!(err.exhausted_scope, org_scope);
    assert_eq!(err.remaining, QuotaUnits::from_usd_cents(5));
    assert_eq!(err.retry_after, None);
    assert_eq!(store.active_lease_count(), 0);
    // Neither scope was mutated on rejection.
    assert_eq!(store.remaining_budget(&user_scope), None);
    assert_eq!(store.remaining_budget(&org_scope), None);

    // Now reserve $0.04 -> succeeds on both scopes.
    let l1 = LeaseId::next();
    let grant = store
        .try_reserve_sync(l1, &scopes, QuotaUnits::from_usd_cents(4))
        .unwrap()
        .unwrap();
    assert_eq!(grant.min_remaining, QuotaUnits::from_usd_cents(1));
    assert_eq!(
        store.remaining_budget(&user_scope),
        Some(QuotaUnits::from_usd_cents(96).as_u64() as i128)
    );
    assert_eq!(
        store.remaining_budget(&org_scope),
        Some(QuotaUnits::from_usd_cents(1).as_u64() as i128)
    );

    // Another $0.04 fails on Org; User must remain at exact $0.96!
    let err2 = store
        .try_reserve_sync(LeaseId::next(), &scopes, QuotaUnits::from_usd_cents(4))
        .unwrap()
        .unwrap_err();
    assert_eq!(err2.exhausted_scope, org_scope);
    assert_eq!(
        store.remaining_budget(&user_scope),
        Some(QuotaUnits::from_usd_cents(96).as_u64() as i128)
    );
    assert_eq!(
        store.remaining_budget(&org_scope),
        Some(QuotaUnits::from_usd_cents(1).as_u64() as i128)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_scope_opposite_order_concurrent_lock_is_deadlock_free() {
    let store = Arc::new(MemoryStore::new());
    let org_scope = ScopeKey::tenant_scoped("org_lock", "org");
    let user_a = ScopeKey::tenant_scoped("org_lock", "user:a");
    let user_b = ScopeKey::tenant_scoped("org_lock", "user:b");

    let big_budget = QuotaUnits::from_tokens(1_000_000);
    let p_org = ScopedPolicy::new(
        org_scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(big_budget)),
    );
    let p_a = ScopedPolicy::new(
        user_a.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(big_budget)),
    );
    let p_b = ScopedPolicy::new(
        user_b.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(big_budget)),
    );

    let mut handles = Vec::new();
    for worker in 0..16u64 {
        let store = store.clone();
        // Deliberately pass scopes in opposite orders across tasks to test canonical lock sorting.
        let scopes = match worker % 4 {
            0 => vec![p_org.clone(), p_a.clone(), p_b.clone()],
            1 => vec![p_b.clone(), p_a.clone(), p_org.clone()],
            2 => vec![p_a.clone(), p_org.clone()],
            _ => vec![p_org.clone(), p_b.clone()],
        };
        handles.push(tokio::spawn(async move {
            for _ in 0..500 {
                let id = LeaseId::next();
                store
                    .try_reserve_sync(id, &scopes, QuotaUnits::from_tokens(10))
                    .unwrap()
                    .unwrap();
                store.settle_nonblocking(
                    id,
                    &[],
                    QuotaUnits::from_tokens(10),
                    QuotaUnits::from_tokens(3),
                );
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(10), async {
        for h in handles {
            h.await.unwrap();
        }
    })
    .await
    .expect("multi-scope concurrent reservations must never deadlock");

    // 16 workers * 500 ops * 3 tokens settled = 24_000 tokens charged to org_scope.
    assert_eq!(store.active_lease_count(), 0);
    assert_eq!(
        store.remaining_budget(&org_scope),
        Some((1_000_000 - 16 * 500 * 3) as i128)
    );
}

// ---------------------------------------------------------------------------
// 5. LeaseGuard::drop sync refund, top-up, idempotency, fixed-window & overdraft
// ---------------------------------------------------------------------------

#[test]
fn lease_guard_drop_refunds_pre_headers_and_bills_mid_stream() {
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());
    let scope = ScopeKey::tenant_scoped("org_drop", "user:1");
    let limit = QuotaUnits::from_tokens(10_000);
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(limit)),
    )]);

    // Case A: Dropped before any output arrives -> 100% refunded.
    {
        let id = LeaseId::next();
        store
            .try_reserve_sync(id, &scopes, QuotaUnits::from_tokens(2_000))
            .unwrap()
            .unwrap();
        assert_eq!(store.remaining_budget(&scope), Some(8_000));
        let _guard = LeaseGuard::new(
            id,
            store.clone(),
            Some(observer.clone()),
            scopes.clone(),
            QuotaUnits::from_tokens(2_000),
        );
        // Dropped here without settling!
    }
    assert_eq!(store.remaining_budget(&scope), Some(10_000));
    assert_eq!(store.active_lease_count(), 0);

    // Case B: Mid-stream progressive top-up + drop after 2_300 live tokens -> bills 2_300, refunds 700.
    {
        let id = LeaseId::next();
        store
            .try_reserve_sync(id, &scopes, QuotaUnits::from_tokens(2_000))
            .unwrap()
            .unwrap();
        let mut guard = LeaseGuard::new(
            id,
            store.clone(),
            Some(observer.clone()),
            scopes.clone(),
            QuotaUnits::from_tokens(2_000),
        );

        // Top up another 1_000 tokens (total reserved = 3_000).
        store
            .try_top_up_sync(id, &scopes, QuotaUnits::from_tokens(1_000))
            .unwrap()
            .unwrap();
        guard.record_top_up(QuotaUnits::from_tokens(1_000));
        assert_eq!(store.remaining_budget(&scope), Some(7_000));

        // Stream observed 2_300 tokens before client TCP disconnect.
        guard.update_live_fallback_cost(QuotaUnits::from_tokens(2_300));
        // Dropped here!
    }
    assert_eq!(store.remaining_budget(&scope), Some(7_700));
    assert_eq!(store.active_lease_count(), 0);

    // Case C: Explicit settle_exact + idempotent duplicate settle_nonblocking.
    let id_c = LeaseId::next();
    store
        .try_reserve_sync(id_c, &scopes, QuotaUnits::from_tokens(1_000))
        .unwrap()
        .unwrap();
    let guard_c = LeaseGuard::new(
        id_c,
        store.clone(),
        Some(observer.clone()),
        scopes.clone(),
        QuotaUnits::from_tokens(1_000),
    );
    guard_c.settle_exact(
        QuotaUnits::from_tokens(400),
        TokenUsage {
            uncached_input_tokens: 100,
            output_tokens: 300,
            ..Default::default()
        },
        TerminationReason::CompletedAuthoritative,
    );
    // Calling settle_nonblocking again with same LeaseId must be a no-op.
    store.settle_nonblocking(
        id_c,
        std::slice::from_ref(&scope),
        QuotaUnits::from_tokens(1_000),
        QuotaUnits::ZERO,
    );
    assert_eq!(store.remaining_budget(&scope), Some(7_300));

    let events = observer.events.lock().unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].2, QuotaUnits::ZERO);
    assert_eq!(events[0].3, TerminationReason::ClientCancelled);
    assert_eq!(events[1].1, QuotaUnits::from_tokens(3_000));
    assert_eq!(events[1].2, QuotaUnits::from_tokens(2_300));
    assert_eq!(events[1].3, TerminationReason::ClientCancelled);
    assert_eq!(events[2].2, QuotaUnits::from_tokens(400));
    assert_eq!(events[2].3, TerminationReason::CompletedAuthoritative);
}

#[test]
fn fixed_window_rollover_and_prepaid_overdraft_credit() {
    let clock = Arc::new(MockClock::new(0, 60_000)); // Start of window 1 (60s windows)
    let store = MemoryStore::with_clock(clock.clone());

    // 1. FixedWindow rollover: refund from window 1 must NOT inflate window 2 above limit.
    let fw_scope = ScopeKey::tenant_scoped("org_fw", "daily");
    let fw_scopes = [ScopedPolicy::new(
        fw_scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::fixed_window(
            QuotaUnits::from_tokens(1_000),
            Duration::from_secs(60),
        )),
    )];

    let l_old = LeaseId::next();
    store
        .try_reserve_sync(l_old, &fw_scopes, QuotaUnits::from_tokens(600))
        .unwrap()
        .unwrap();
    assert_eq!(store.remaining_budget(&fw_scope), Some(400));

    // Roll into window 2 (t = 120_000 ms).
    clock.advance(Duration::from_secs(60));
    assert_eq!(store.remaining_budget(&fw_scope), Some(1_000));

    // Take 200 in window 2 -> remaining = 800.
    let l_new = LeaseId::next();
    store
        .try_reserve_sync(l_new, &fw_scopes, QuotaUnits::from_tokens(200))
        .unwrap()
        .unwrap();
    assert_eq!(store.remaining_budget(&fw_scope), Some(800));

    // Old lease from window 1 settles to 0 (refund 600) -> MUST NOT inflate window 2 back to 1000!
    store.settle_nonblocking(
        l_old,
        std::slice::from_ref(&fw_scope),
        QuotaUnits::from_tokens(600),
        QuotaUnits::ZERO,
    );
    assert_eq!(store.remaining_budget(&fw_scope), Some(800));

    // 2. PrepaidWallet overdraft + credit repayment.
    let wallet = ScopeKey::tenant_scoped("org_wallet", "wallet");
    let wallet_scopes = [ScopedPolicy::new(
        wallet.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(500))),
    )];
    let lw = LeaseId::next();
    store
        .try_reserve_sync(lw, &wallet_scopes, QuotaUnits::from_tokens(500))
        .unwrap()
        .unwrap();
    // Actual usage overshoots to 700 -> negative balance of -200.
    store.settle_nonblocking(
        lw,
        std::slice::from_ref(&wallet),
        QuotaUnits::from_tokens(500),
        QuotaUnits::from_tokens(700),
    );
    assert_eq!(store.remaining_budget(&wallet), Some(-200));

    // Next request must be rejected with remaining = 0.
    let rej = store
        .try_reserve_sync(LeaseId::next(), &wallet_scopes, QuotaUnits::from_tokens(1))
        .unwrap()
        .unwrap_err();
    assert_eq!(rej.remaining, QuotaUnits::ZERO);

    // Credit +500 pays off -200 overdraft -> net +300 available.
    store.credit(&wallet, QuotaUnits::from_tokens(500));
    assert_eq!(store.remaining_budget(&wallet), Some(300));
}
