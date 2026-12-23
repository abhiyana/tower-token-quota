//! Sharded, deadlock-free in-memory `MemoryStore` backend.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use dashmap::DashMap;
use parking_lot::{Mutex, MutexGuard};

use crate::error::QuotaError;
use crate::policy::{
    BudgetLedgerSpec, BudgetPeriod, BudgetState, RateBucketState, RateLimitSpec, ScopeKey,
};
use crate::store::{BoxFuture, Grant, LeaseId, QuotaStore, Rejection, ScopedPolicy};
use crate::units::QuotaUnits;

const NUM_SHARDS: usize = 64;
const SHARD_MASK: usize = NUM_SHARDS - 1;

/// Time source abstraction used by [`MemoryStore`] for deterministic testing and clock control.
pub trait Clock: Send + Sync + 'static {
    /// Monotonic timestamp in nanoseconds (used for continuous token-bucket refills).
    fn now_ns(&self) -> u64;
    /// Wall-clock Unix epoch timestamp in milliseconds (used for tumbling fixed windows).
    fn unix_epoch_ms(&self) -> u64;
}

/// Default production clock backed by monotonic `Instant` and `SystemTime`.
#[derive(Debug)]
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    /// Create a new [`SystemClock`] anchored at the current monotonic instant.
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    #[inline]
    fn now_ns(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    #[inline]
    fn unix_epoch_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
            .unwrap_or(0)
    }
}

/// Deterministic atomic mock clock for unit and property tests.
#[derive(Debug)]
pub struct MockClock {
    monotonic_ns: AtomicU64,
    epoch_ms: AtomicU64,
}

impl MockClock {
    /// Create a new [`MockClock`] initialized to `(monotonic_ns, epoch_ms)`.
    pub fn new(monotonic_ns: u64, epoch_ms: u64) -> Self {
        Self {
            monotonic_ns: AtomicU64::new(monotonic_ns),
            epoch_ms: AtomicU64::new(epoch_ms),
        }
    }

    /// Advance both the monotonic clock and wall clock by `duration`.
    pub fn advance(&self, duration: Duration) {
        let delta_ns = duration.as_nanos().min(u64::MAX as u128) as u64;
        let delta_ms = duration.as_millis().min(u64::MAX as u128) as u64;
        self.monotonic_ns.fetch_add(delta_ns, Ordering::SeqCst);
        self.epoch_ms.fetch_add(delta_ms, Ordering::SeqCst);
    }

    /// Set the monotonic clock directly in nanoseconds.
    pub fn set_now_ns(&self, ns: u64) {
        self.monotonic_ns.store(ns, Ordering::SeqCst);
    }

    /// Set the wall clock directly in Unix epoch milliseconds.
    pub fn set_unix_epoch_ms(&self, ms: u64) {
        self.epoch_ms.store(ms, Ordering::SeqCst);
    }
}

impl Clock for MockClock {
    #[inline]
    fn now_ns(&self) -> u64 {
        self.monotonic_ns.load(Ordering::SeqCst)
    }

    #[inline]
    fn unix_epoch_ms(&self) -> u64 {
        self.epoch_ms.load(Ordering::SeqCst)
    }
}

#[derive(Debug, Clone)]
struct ScopeState {
    rate: Option<RateBucketState>,
    last_rate_spec: Option<RateLimitSpec>,
    budget: Option<BudgetState>,
    last_budget_spec: Option<BudgetLedgerSpec>,
}

impl ScopeState {
    fn empty() -> Self {
        Self {
            rate: None,
            last_rate_spec: None,
            budget: None,
            last_budget_spec: None,
        }
    }
}

#[derive(Debug, Clone)]
struct ActiveLeaseScope {
    scope: ScopeKey,
    budget_window_id: Option<u64>,
}

#[derive(Debug, Clone)]
struct ActiveLease {
    scopes: Vec<ActiveLeaseScope>,
    reserved: QuotaUnits,
}

type ShardMap = HashMap<ScopeKey, ScopeState, RandomState>;
type LockedShard<'a> = (usize, MutexGuard<'a, ShardMap>);

#[repr(align(64))]
struct CachePaddedShard {
    map: Mutex<ShardMap>,
}

impl CachePaddedShard {
    fn new(hasher: RandomState) -> Self {
        Self {
            map: Mutex::new(HashMap::with_hasher(hasher)),
        }
    }
}

/// High-throughput, single-node sharded [`QuotaStore`] implementation.
///
/// - Backed by 64 cache-line-padded shards for low cross-core contention.
/// - Acquires multi-scope locks strictly in ascending shard-index order, preventing
///   lock-order deadlocks and guaranteeing atomic all-or-nothing reservations.
/// - Tracks active leases by [`LeaseId`] so [`QuotaStore::settle_nonblocking`] is
///   strictly idempotent.
pub struct MemoryStore {
    shards: Box<[CachePaddedShard; NUM_SHARDS]>,
    shard_hasher: RandomState,
    active_leases: DashMap<LeaseId, ActiveLease, RandomState>,
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryStore")
            .field("num_shards", &NUM_SHARDS)
            .field("active_leases", &self.active_leases.len())
            .finish()
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    /// Create a new [`MemoryStore`] using [`SystemClock`].
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock::new()))
    }

    /// Create a new [`MemoryStore`] using a custom [`Clock`] (e.g., [`MockClock`]).
    pub fn with_clock(clock: Arc<dyn Clock>) -> Self {
        let shard_hasher = RandomState::new();
        let shards_vec: Vec<CachePaddedShard> = (0..NUM_SHARDS)
            .map(|_| CachePaddedShard::new(RandomState::new()))
            .collect();
        let shards: Box<[CachePaddedShard; NUM_SHARDS]> = shards_vec
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("NUM_SHARDS is fixed at 64"));
        Self {
            shards,
            shard_hasher,
            active_leases: DashMap::with_hasher(RandomState::new()),
            clock,
        }
    }

    #[inline]
    fn shard_index(&self, key: &ScopeKey) -> usize {
        (self.shard_hasher.hash_one(key) as usize) & SHARD_MASK
    }

    /// Lock a deduplicated, canonically ordered set of shards (deadlock-free).
    fn lock_shards_ordered(&self, mut indices: Vec<usize>) -> Vec<LockedShard<'_>> {
        indices.sort_unstable();
        indices.dedup();
        let mut guards = Vec::with_capacity(indices.len());
        for idx in indices {
            guards.push((idx, self.shards[idx].map.lock()));
        }
        guards
    }

    #[inline]
    fn find_guard<'a, 'b>(guards: &'b mut [LockedShard<'a>], shard_idx: usize) -> &'b mut ShardMap {
        let pos = guards
            .binary_search_by_key(&shard_idx, |(idx, _)| *idx)
            .expect("shard index must be locked");
        &mut guards[pos].1
    }

    /// Credit a prepaid wallet scope with additional [`QuotaUnits`].
    ///
    /// If the scope has not been initialized yet, initializes it as a `PrepaidWallet`
    /// with balance `amount`. If the scope currently has a negative overdraft balance,
    /// `amount` pays down the overdraft first.
    pub fn credit(&self, scope: &ScopeKey, amount: QuotaUnits) {
        let idx = self.shard_index(scope);
        let mut guard = self.shards[idx].map.lock();
        let entry = guard
            .entry(scope.clone())
            .or_insert_with(ScopeState::empty);
        match &mut entry.budget {
            Some(budget) => {
                budget.remaining = budget.remaining.saturating_add(amount.0 as i128);
            }
            None => {
                entry.budget = Some(BudgetState {
                    remaining: amount.0 as i128,
                    window_id: 0,
                });
                entry.last_budget_spec = Some(BudgetLedgerSpec::prepaid(amount));
            }
        }
    }

    /// Inspect the current remaining budget for `scope` (accounting for fixed-window rollover
    /// if a `BudgetLedgerSpec` has been seen for this scope). May be negative on overdraft.
    pub fn remaining_budget(&self, scope: &ScopeKey) -> Option<i128> {
        let idx = self.shard_index(scope);
        let guard = self.shards[idx].map.lock();
        let state = guard.get(scope)?;
        let budget = state.budget?;
        if let Some(spec) = state.last_budget_spec {
            let (preview, _) = budget.preview_at(spec, self.clock.unix_epoch_ms());
            Some(preview.remaining)
        } else {
            Some(budget.remaining)
        }
    }

    /// Inspect the current available rate-bucket units for `scope` at the current clock time.
    /// May be negative on overdraft.
    pub fn available_rate(&self, scope: &ScopeKey) -> Option<i128> {
        let idx = self.shard_index(scope);
        let guard = self.shards[idx].map.lock();
        let state = guard.get(scope)?;
        let rate = state.rate?;
        if let Some(spec) = state.last_rate_spec {
            let preview = rate.preview_refill(spec, self.clock.now_ns());
            Some(preview.available_units)
        } else {
            Some(rate.available_units)
        }
    }

    /// Number of currently unsettled active leases tracked by this store.
    pub fn active_lease_count(&self) -> usize {
        self.active_leases.len()
    }

    /// Core atomic multi-scope validation & deduction shared by `reserve` and `top_up`.
    fn validate_and_deduct(
        &self,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
    ) -> Result<(QuotaUnits, QuotaUnits, Option<Duration>, Vec<ActiveLeaseScope>), Rejection> {
        if scopes.is_empty() {
            return Ok((
                QuotaUnits(u64::MAX),
                QuotaUnits(u64::MAX),
                None,
                Vec::new(),
            ));
        }

        let now_ns = self.clock.now_ns();
        let now_ms = self.clock.unix_epoch_ms();

        let shard_indices: Vec<usize> = scopes.iter().map(|s| self.shard_index(&s.scope)).collect();
        let mut guards = self.lock_shards_ordered(shard_indices.clone());

        // Pass 1: Build local preview states and validate ALL scopes before mutating any shard.
        let mut previews: Vec<(ScopeKey, usize, ScopeState)> = Vec::with_capacity(scopes.len());
        let mut lease_scopes: Vec<ActiveLeaseScope> = Vec::with_capacity(scopes.len());
        let mut min_remaining = QuotaUnits(u64::MAX);
        let mut tightest_limit = QuotaUnits(u64::MAX);
        let mut min_reset_after: Option<Duration> = None;

        let amount_i128 = amount.0 as i128;

        for (i, sp) in scopes.iter().enumerate() {
            let shard_idx = shard_indices[i];

            // Reuse existing preview if caller listed the same ScopeKey more than once.
            let mut state = if let Some(prev_idx) =
                previews.iter().rposition(|(k, _, _)| k == &sp.scope)
            {
                previews[prev_idx].2.clone()
            } else {
                let map = Self::find_guard(&mut guards, shard_idx);
                map.get(&sp.scope)
                    .cloned()
                    .unwrap_or_else(ScopeState::empty)
            };

            // 1. Validate rate-limit bucket if configured.
            if let Some(rate_spec) = sp.policy.rate {
                let base_rate = state
                    .rate
                    .unwrap_or_else(|| RateBucketState::new(rate_spec, now_ns));
                let mut refilled = base_rate.preview_refill(rate_spec, now_ns);

                if refilled.available_units < amount_i128 {
                    let retry_after = refilled.retry_after_for(rate_spec, amount);
                    return Err(Rejection {
                        exhausted_scope: sp.scope.clone(),
                        remaining: refilled.remaining_non_negative(),
                        limit: rate_spec.burst_capacity,
                        retry_after,
                    });
                }

                refilled.available_units -= amount_i128;
                let rem = refilled.remaining_non_negative();
                if rem < min_remaining
                    || (rem == min_remaining && rate_spec.burst_capacity < tightest_limit)
                {
                    min_remaining = rem;
                    tightest_limit = rate_spec.burst_capacity;
                }
                if let Some(reset) = refilled.time_to_full(rate_spec) {
                    min_reset_after = Some(match min_reset_after {
                        Some(cur) => cur.min(reset),
                        None => reset,
                    });
                }
                state.rate = Some(refilled);
                state.last_rate_spec = Some(rate_spec);
            }

            // 2. Validate budget ledger if configured.
            let mut recorded_window_id = None;
            if let Some(budget_spec) = sp.policy.budget {
                let base_budget = state
                    .budget
                    .unwrap_or_else(|| BudgetState::new(budget_spec, now_ms));
                let (mut current_budget, reset_after) = base_budget.preview_at(budget_spec, now_ms);

                if current_budget.remaining < amount_i128 {
                    let retry_after = match budget_spec.period {
                        BudgetPeriod::PrepaidWallet => None,
                        BudgetPeriod::FixedWindow { .. } => {
                            if amount.0 <= budget_spec.limit.0 {
                                reset_after
                            } else {
                                None
                            }
                        }
                    };
                    return Err(Rejection {
                        exhausted_scope: sp.scope.clone(),
                        remaining: current_budget.remaining_non_negative(),
                        limit: budget_spec.limit,
                        retry_after,
                    });
                }

                current_budget.remaining -= amount_i128;
                let rem = current_budget.remaining_non_negative();
                if rem < min_remaining
                    || (rem == min_remaining && budget_spec.limit < tightest_limit)
                {
                    min_remaining = rem;
                    tightest_limit = budget_spec.limit;
                }
                if let Some(reset) = reset_after {
                    min_reset_after = Some(match min_reset_after {
                        Some(cur) => cur.min(reset),
                        None => reset,
                    });
                }
                recorded_window_id = Some(current_budget.window_id);
                state.budget = Some(current_budget);
                state.last_budget_spec = Some(budget_spec);
            }

            previews.push((sp.scope.clone(), shard_idx, state));
            lease_scopes.push(ActiveLeaseScope {
                scope: sp.scope.clone(),
                budget_window_id: recorded_window_id,
            });
        }

        // Pass 2: All scopes validated — commit mutated preview states into shards.
        for (scope, shard_idx, state) in previews {
            let map = Self::find_guard(&mut guards, shard_idx);
            map.insert(scope, state);
        }

        Ok((min_remaining, tightest_limit, min_reset_after, lease_scopes))
    }
}

impl QuotaStore for MemoryStore {
    fn try_reserve_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
    ) -> Option<Result<Grant, Rejection>> {
        let res = match self.validate_and_deduct(scopes, amount) {
            Ok((min_remaining, limit, reset_after, lease_scopes)) => {
                self.active_leases.insert(
                    lease_id,
                    ActiveLease {
                        scopes: lease_scopes,
                        reserved: amount,
                    },
                );
                Ok(Grant {
                    lease_id,
                    reserved: amount,
                    min_remaining,
                    limit,
                    reset_after,
                })
            }
            Err(rej) => Err(rej),
        };
        Some(res)
    }

    fn try_top_up_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        extra: QuotaUnits,
    ) -> Option<Result<QuotaUnits, Rejection>> {
        if !self.active_leases.contains_key(&lease_id) {
            let exhausted_scope = scopes
                .first()
                .map(|s| s.scope.clone())
                .unwrap_or_else(|| ScopeKey::global("unknown"));
            return Some(Err(Rejection {
                exhausted_scope,
                remaining: QuotaUnits::ZERO,
                limit: QuotaUnits::ZERO,
                retry_after: None,
            }));
        }

        let res = match self.validate_and_deduct(scopes, extra) {
            Ok((min_remaining, _, _, _)) => {
                if let Some(mut lease) = self.active_leases.get_mut(&lease_id) {
                    lease.reserved = lease.reserved.saturating_add(extra);
                }
                Ok(min_remaining)
            }
            Err(rej) => Err(rej),
        };
        Some(res)
    }

    fn settle_nonblocking(
        &self,
        lease_id: LeaseId,
        _scopes: &[ScopeKey],
        _total_reserved: QuotaUnits,
        actual_used: QuotaUnits,
    ) {
        // Atomic remove guarantees strict idempotency if settle is called more than once.
        let Some((_, active)) = self.active_leases.remove(&lease_id) else {
            return;
        };

        // Signed adjustment: positive = refund unused reservation; negative = overdraft debit.
        let delta: i128 = (active.reserved.0 as i128) - (actual_used.0 as i128);
        if delta == 0 || active.scopes.is_empty() {
            return;
        }

        let now_ns = self.clock.now_ns();
        let now_ms = self.clock.unix_epoch_ms();
        let shard_indices: Vec<usize> = active
            .scopes
            .iter()
            .map(|s| self.shard_index(&s.scope))
            .collect();
        let mut guards = self.lock_shards_ordered(shard_indices.clone());

        for (i, ls) in active.scopes.iter().enumerate() {
            let map = Self::find_guard(&mut guards, shard_indices[i]);
            let Some(state) = map.get_mut(&ls.scope) else {
                continue;
            };

            // 1. Adjust rate bucket.
            if let (Some(rate), Some(spec)) = (&mut state.rate, state.last_rate_spec) {
                let mut refilled = rate.preview_refill(spec, now_ns);
                if delta > 0 {
                    refilled.available_units = refilled
                        .available_units
                        .saturating_add(delta)
                        .min(spec.burst_capacity.0 as i128);
                    if refilled.available_units >= spec.burst_capacity.0 as i128 {
                        refilled.remainder_num = 0;
                    }
                } else {
                    refilled.available_units = refilled.available_units.saturating_add(delta);
                }
                *rate = refilled;
            }

            // 2. Adjust budget ledger.
            if let (Some(budget), Some(spec)) = (&mut state.budget, state.last_budget_spec) {
                let (mut current, _) = budget.preview_at(spec, now_ms);
                match spec.period {
                    BudgetPeriod::PrepaidWallet => {
                        current.remaining = current.remaining.saturating_add(delta);
                    }
                    BudgetPeriod::FixedWindow { .. } => {
                        if delta > 0 {
                            // Only refund into the same window that funded the reservation.
                            if ls.budget_window_id == Some(current.window_id) {
                                current.remaining = current
                                    .remaining
                                    .saturating_add(delta)
                                    .min(spec.limit.0 as i128);
                            }
                        } else {
                            // Overdraft debits always apply to the active window.
                            current.remaining = current.remaining.saturating_add(delta);
                        }
                    }
                }
                *budget = current;
            }
        }
    }

    fn reserve_async<'a>(
        &'a self,
        lease_id: LeaseId,
        scopes: &'a [ScopedPolicy],
        amount: QuotaUnits,
    ) -> BoxFuture<'a, Result<Result<Grant, Rejection>, QuotaError>> {
        let res = self
            .try_reserve_sync(lease_id, scopes, amount)
            .expect("MemoryStore always supports sync reserve");
        Box::pin(std::future::ready(Ok(res)))
    }

    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>> {
        let res = self
            .try_top_up_sync(lease_id, &scopes, extra)
            .expect("MemoryStore always supports sync top_up");
        Box::pin(std::future::ready(Ok(res)))
    }

    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>> {
        Box::pin(std::future::ready(Ok(())))
    }
}
