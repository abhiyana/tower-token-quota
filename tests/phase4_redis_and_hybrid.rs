#![cfg(feature = "hybrid")]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tower_token_quota::store::redis::{
    expiry_key, leases_key, scope_state_key, RESERVE_LUA, SETTLE_BATCH_LUA,
};
use tower_token_quota::store::BoxFuture;
use tower_token_quota::{
    redis_cluster_slot, BudgetLedgerSpec, Grant, HybridConfig, HybridFailureMode, HybridStore,
    LeaseId, MemoryStore, QuotaError, QuotaPolicy, QuotaStore, QuotaUnits, RedisExecutor,
    RedisStore, RedisStoreConfig, Rejection, ScopeKey, ScopedPolicy,
};

// ---------------------------------------------------------------------------
// 1. Redis Cluster {cluster_tag} single-slot CRC16 verification
// ---------------------------------------------------------------------------

#[test]
fn redis_cluster_tag_colocates_leases_expiry_org_and_users_on_same_slot() {
    for tenant in ["org_acme", "tenant-42", "eu_west_corp", "startup:999"] {
        let org = ScopeKey::tenant_scoped(tenant, "org");
        let user_a = ScopeKey::tenant_scoped(tenant, "user:alice");
        let user_b = ScopeKey::tenant_scoped(tenant, "user:bob:agent:7");

        let k_leases = leases_key("quota", tenant);
        let k_exp = expiry_key("quota", tenant);
        let k_org = scope_state_key("quota", &org);
        let k_ua = scope_state_key("quota", &user_a);
        let k_ub = scope_state_key("quota", &user_b);

        let slot = redis_cluster_slot(&k_leases);
        assert!(slot < 16_384);
        assert_eq!(redis_cluster_slot(&k_exp), slot);
        assert_eq!(redis_cluster_slot(&k_org), slot);
        assert_eq!(redis_cluster_slot(&k_ua), slot);
        assert_eq!(redis_cluster_slot(&k_ub), slot);
    }

    // Verify known Redis Cluster CRC16 test vector ("123456789" -> CRC16 0x31C3 -> slot 12739).
    assert_eq!(redis_cluster_slot("123456789"), 0x31C3 & 0x3FFF);
    assert_eq!(redis_cluster_slot("foo{123456789}bar"), 0x31C3 & 0x3FFF);
}

// ---------------------------------------------------------------------------
// 2. 10,000-socket disconnect storm batch coalescer + flush().await test
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CountingMockExecutor {
    batch_rpc_calls: AtomicUsize,
    total_settled_records: AtomicUsize,
    max_batch_seen: AtomicUsize,
    settled_ids: Mutex<Vec<String>>,
    fail_all: AtomicBool,
    reject_tag: Mutex<Option<String>>,
    reserve_calls: AtomicUsize,
}

impl RedisExecutor for CountingMockExecutor {
    fn eval_script<'a>(
        &'a self,
        script: &'static str,
        keys: Vec<String>,
        args: Vec<String>,
    ) -> BoxFuture<'a, Result<Vec<i64>, QuotaError>> {
        if self.fail_all.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(QuotaError::StoreUnavailable(
                "simulated Redis outage".into(),
            ))));
        }

        if script == SETTLE_BATCH_LUA {
            let count = args.len() / 2;
            self.batch_rpc_calls.fetch_add(1, Ordering::SeqCst);
            self.total_settled_records
                .fetch_add(count, Ordering::SeqCst);
            self.max_batch_seen.fetch_max(count, Ordering::SeqCst);
            let mut ids = self.settled_ids.lock().unwrap();
            for pair in args.chunks_exact(2) {
                ids.push(pair[0].clone());
            }
            return Box::pin(std::future::ready(Ok(vec![count as i64])));
        }

        if script == RESERVE_LUA {
            self.reserve_calls.fetch_add(1, Ordering::SeqCst);
            let reject_match = self.reject_tag.lock().unwrap().as_ref().is_some_and(|tag| {
                keys.first()
                    .is_some_and(|k| k.contains(&format!("{{{tag}}}")))
            });
            if reject_match {
                return Box::pin(std::future::ready(Ok(vec![0, 1, 0, 1000, -1])));
            }
            return Box::pin(std::future::ready(Ok(vec![1, 900, 1000, -1])));
        }

        Box::pin(std::future::ready(Ok(vec![1, 900])))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_storm_10_000_sockets_coalesced_and_flushed_with_zero_drops() {
    let exec = Arc::new(CountingMockExecutor::default());
    let store = RedisStore::from_executor(
        exec.clone(),
        RedisStoreConfig {
            key_prefix: "quota".into(),
            max_pending_settlements: 262_144,
            settle_batch_size: 256,
        },
    );

    let scope = ScopeKey::tenant_scoped("org_storm", "user:1");
    let scope_slice = [scope];

    // Simulate 10,000 simultaneous TCP disconnects calling settle_nonblocking synchronously!
    for i in 0..10_000u64 {
        store.settle_nonblocking(
            LeaseId::next(),
            &scope_slice,
            QuotaUnits::from_tokens(1_024),
            QuotaUnits::from_tokens(i % 500),
        );
    }

    // Graceful shutdown flush drains every queued settlement.
    store.flush().await.unwrap();

    assert_eq!(store.dropped_settlements(), 0);
    assert_eq!(store.pending_settlements(), 0);
    assert_eq!(exec.total_settled_records.load(Ordering::SeqCst), 10_000);

    let rpcs = exec.batch_rpc_calls.load(Ordering::SeqCst);
    assert!(
        rpcs < 500,
        "10,000 settlements must coalesce into far fewer batched Lua RPCs (got {rpcs})"
    );
}

#[tokio::test]
async fn redis_cross_tag_saga_rolls_back_first_tag_when_second_tag_rejects() {
    let exec = Arc::new(CountingMockExecutor::default());
    *exec.reject_tag.lock().unwrap() = Some("org_second".to_string());

    let store = RedisStore::from_executor(exec.clone(), RedisStoreConfig::default());

    let scopes = [
        ScopedPolicy::new(
            ScopeKey::tenant_scoped("aaa_first", "org"),
            QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(1_000))),
        ),
        ScopedPolicy::new(
            ScopeKey::tenant_scoped("org_second", "org"),
            QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(1_000))),
        ),
    ];

    let lease_id = LeaseId::next();
    let rej = store
        .reserve_async(lease_id, &scopes, QuotaUnits::from_tokens(100))
        .await
        .unwrap()
        .unwrap_err();

    assert_eq!(
        rej.exhausted_scope,
        ScopeKey::tenant_scoped("org_second", "org")
    );
    // Tag #1 was rolled back immediately via SETTLE_BATCH_LUA!
    assert_eq!(exec.batch_rpc_calls.load(Ordering::SeqCst), 1);
    assert_eq!(exec.total_settled_records.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------
// 3. HybridStore L1 block leasing, exact L2 conservation, & outage FailureModes
// ---------------------------------------------------------------------------

struct CountingL2Store {
    inner: MemoryStore,
    reserve_rpcs: AtomicUsize,
    unavailable: AtomicBool,
}

impl CountingL2Store {
    fn new() -> Self {
        Self {
            inner: MemoryStore::new(),
            reserve_rpcs: AtomicUsize::new(0),
            unavailable: AtomicBool::new(false),
        }
    }
}

impl QuotaStore for CountingL2Store {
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
        self.reserve_rpcs.fetch_add(1, Ordering::SeqCst);
        if self.unavailable.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(QuotaError::StoreUnavailable(
                "L2 Redis down".into(),
            ))));
        }
        self.inner.reserve_async(lease_id, scopes, amount)
    }

    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(QuotaError::StoreUnavailable(
                "L2 Redis down".into(),
            ))));
        }
        self.inner.top_up_async(lease_id, scopes, extra)
    }

    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>> {
        self.inner.flush()
    }
}

#[tokio::test]
async fn hybrid_store_l1_block_leasing_hits_sync_fast_path_and_conserves_l2_balance() {
    let l2 = Arc::new(CountingL2Store::new());
    let hybrid = HybridStore::new(
        l2.clone(),
        HybridConfig {
            block_multiplier: 10,
            min_block_units: QuotaUnits::from_tokens(1_000),
            local_lease_ttl: Duration::from_secs(30),
            failure_mode: HybridFailureMode::FailClosed,
        },
    );

    let scope = ScopeKey::tenant_scoped("org_hyb", "org");
    let scopes = [ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(10_000))),
    )];

    // Request 1 misses L1 -> leases 1,000-token block from L2 (1 L2 RPC).
    let id1 = LeaseId::next();
    assert!(hybrid
        .try_reserve_sync(id1, &scopes, QuotaUnits::from_tokens(100))
        .is_none());
    hybrid
        .reserve_async(id1, &scopes, QuotaUnits::from_tokens(100))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(l2.reserve_rpcs.load(Ordering::SeqCst), 1);
    hybrid.settle_nonblocking(
        id1,
        std::slice::from_ref(&scope),
        QuotaUnits::from_tokens(100),
        QuotaUnits::from_tokens(40),
    );

    // Next 19 requests ALL hit synchronous L1 RAM fast path (0 additional L2 RPCs)!
    for _ in 0..19 {
        let id = LeaseId::next();
        hybrid
            .try_reserve_sync(id, &scopes, QuotaUnits::from_tokens(100))
            .expect("must hit L1 sync fast path")
            .unwrap();
        hybrid.settle_nonblocking(
            id,
            std::slice::from_ref(&scope),
            QuotaUnits::from_tokens(100),
            QuotaUnits::from_tokens(40),
        );
    }

    assert_eq!(
        l2.reserve_rpcs.load(Ordering::SeqCst),
        1,
        "20 requests should require only 1 L2 block lease RPC"
    );

    // Flush returns unused L1 block balance to L2 -> L2 charged exact 20 * 40 = 800 tokens!
    hybrid.flush().await.unwrap();
    assert_eq!(hybrid.active_lease_count(), 0);
    assert_eq!(l2.inner.active_lease_count(), 0);
    assert_eq!(l2.inner.remaining_budget(&scope), Some(10_000 - 800));
}

#[tokio::test]
async fn hybrid_store_outage_failure_modes_fail_closed_fail_open_fallback_local() {
    let scope = ScopeKey::tenant_scoped("org_outage", "org");
    let scopes = [ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(500))),
    )];

    // 1. FailClosed propagates QuotaError::StoreUnavailable.
    let l2_closed = Arc::new(CountingL2Store::new());
    l2_closed.unavailable.store(true, Ordering::SeqCst);
    let h_closed = HybridStore::new(
        l2_closed,
        HybridConfig {
            failure_mode: HybridFailureMode::FailClosed,
            ..Default::default()
        },
    );
    let err = h_closed
        .reserve_async(LeaseId::next(), &scopes, QuotaUnits::from_tokens(100))
        .await
        .unwrap_err();
    assert!(matches!(err, QuotaError::StoreUnavailable(_)));

    // 2. FailOpen grants even when L2 is unreachable.
    let l2_open = Arc::new(CountingL2Store::new());
    l2_open.unavailable.store(true, Ordering::SeqCst);
    let h_open = HybridStore::new(
        l2_open,
        HybridConfig {
            failure_mode: HybridFailureMode::FailOpen,
            ..Default::default()
        },
    );
    let grant = h_open
        .reserve_async(LeaseId::next(), &scopes, QuotaUnits::from_tokens(100))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(grant.reserved, QuotaUnits::from_tokens(100));

    // 3. FallbackLocal enforces quota in local MemoryStore during outage.
    let l2_local = Arc::new(CountingL2Store::new());
    l2_local.unavailable.store(true, Ordering::SeqCst);
    let h_local = HybridStore::new(
        l2_local,
        HybridConfig {
            failure_mode: HybridFailureMode::FallbackLocal,
            ..Default::default()
        },
    );
    let l_id = LeaseId::next();
    h_local
        .reserve_async(l_id, &scopes, QuotaUnits::from_tokens(400))
        .await
        .unwrap()
        .unwrap();
    // Requesting 200 more exceeds local fallback budget (500) -> rejected locally!
    let rej = h_local
        .reserve_async(LeaseId::next(), &scopes, QuotaUnits::from_tokens(200))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(rej.exhausted_scope, scope);
    assert_eq!(rej.remaining, QuotaUnits::from_tokens(100));
}

// ---------------------------------------------------------------------------
// 4. Live Redis Integration Test (runs in CI or locally with REDIS_URL set)
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires live Redis server via REDIS_URL (e.g. redis://127.0.0.1:6379/)"]
async fn live_redis_reserve_top_up_settle_and_ttl_reaper_self_heal() {
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/".to_string());
    let prefix = format!("ttq_test_{}", LeaseId::next().0);
    let store = RedisStore::connect(
        &url,
        RedisStoreConfig {
            key_prefix: prefix,
            ..Default::default()
        },
    )
    .await
    .expect("connect to live Redis");

    let org = ScopeKey::tenant_scoped("org_live", "org");
    let user = ScopeKey::tenant_scoped("org_live", "user:1");
    let policy =
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(1_000)))
            .with_lease_ttl(Duration::from_secs(1));
    let scopes = [
        ScopedPolicy::new(org.clone(), policy.clone()),
        ScopedPolicy::new(user.clone(), policy),
    ];

    // 1. Reserve 600, top up +200 (= 800 reserved), settle actual 300 -> 700 remaining!
    let l1 = LeaseId::next();
    let g1 = store
        .reserve_async(l1, &scopes, QuotaUnits::from_tokens(600))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g1.min_remaining, QuotaUnits::from_tokens(400));

    let rem_after_topup = store
        .top_up_async(l1, scopes.to_vec(), QuotaUnits::from_tokens(200))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rem_after_topup, QuotaUnits::from_tokens(200));

    store.settle_nonblocking(
        l1,
        &[org.clone(), user.clone()],
        QuotaUnits::from_tokens(800),
        QuotaUnits::from_tokens(300),
    );
    store.flush().await.unwrap();

    // 2. Simulate crashed pod: reserve 700 (draining to 0) and NEVER settle!
    let leaked_id = LeaseId::next();
    let g2 = store
        .reserve_async(leaked_id, &scopes, QuotaUnits::from_tokens(700))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g2.min_remaining, QuotaUnits::ZERO);

    // Immediately requesting 100 must be rejected (0 remaining).
    let rej = store
        .reserve_async(LeaseId::next(), &scopes, QuotaUnits::from_tokens(100))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(rej.remaining, QuotaUnits::ZERO);

    // Wait >1s lease_ttl -> next reserve triggers server-TIME Lua TTL reaper and self-heals!
    tokio::time::sleep(Duration::from_millis(1_150)).await;
    let l3 = LeaseId::next();
    let g3 = store
        .reserve_async(l3, &scopes, QuotaUnits::from_tokens(700))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g3.min_remaining, QuotaUnits::ZERO);

    // Credit wallet +500 and verify new balance is spendable.
    let new_org_bal = store
        .credit(&org, QuotaUnits::from_tokens(500))
        .await
        .unwrap();
    assert_eq!(new_org_bal, 500);
}
