//! Scope keys, lazy nanosecond token-bucket rate specs, and depleting budget ledger specs.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::units::QuotaUnits;

const NANOS_PER_SEC: u128 = 1_000_000_000;

/// Hierarchical scope key with a shared `cluster_tag` for Redis Cluster slot co-location
/// and deterministic canonical ordering for deadlock-free multi-scope locking.
///
/// Example: `ScopeKey::tenant_scoped("org_acme", "user:42")` hashes under `{org_acme}`
/// alongside `ScopeKey::tenant_scoped("org_acme", "org")`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopeKey {
    /// Shared cluster hash-tag (e.g., `"org_acme"`).
    pub cluster_tag: Arc<str>,
    /// Specific entity within that tag (e.g., `"org"` or `"user:42"`).
    pub sub_key: Arc<str>,
}

impl ScopeKey {
    /// Create a scope key with explicit `cluster_tag` and `sub_key`.
    pub fn new(cluster_tag: impl Into<Arc<str>>, sub_key: impl Into<Arc<str>>) -> Self {
        Self {
            cluster_tag: cluster_tag.into(),
            sub_key: sub_key.into(),
        }
    }

    /// Create a tenant-scoped key sharing the tenant's `cluster_tag`.
    pub fn tenant_scoped(tenant: impl Into<Arc<str>>, sub_key: impl Into<Arc<str>>) -> Self {
        Self::new(tenant, sub_key)
    }

    /// Create a global scope key (uses `"global"` as the cluster tag).
    pub fn global(sub_key: impl Into<Arc<str>>) -> Self {
        Self::new("global", sub_key)
    }
}

impl fmt::Display for ScopeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{{{}}}:{}", self.cluster_tag, self.sub_key)
    }
}

/// Velocity rate-limit specification backed by a continuous nanosecond lazy token bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitSpec {
    /// Maximum burst capacity in [`QuotaUnits`].
    pub burst_capacity: QuotaUnits,
    /// Continuous refill rate in [`QuotaUnits`] per second.
    pub refill_per_sec: QuotaUnits,
}

impl RateLimitSpec {
    /// Create a rate-limit spec from burst capacity and per-second refill rate.
    #[inline]
    pub const fn new(burst_capacity: QuotaUnits, refill_per_sec: QuotaUnits) -> Self {
        Self {
            burst_capacity,
            refill_per_sec,
        }
    }
}

/// Periodicity semantics for a depleting spend/token budget ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetPeriod {
    /// Non-resetting prepaid balance replenished externally via `credit()`.
    PrepaidWallet,
    /// Tumbling fixed window indexed by `unix_epoch_ms / window_ms`.
    FixedWindow {
        /// Length of each tumbling window (must be non-zero).
        window: Duration,
    },
}

/// Depleting budget specification (cumulative spend or token cap).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetLedgerSpec {
    /// Maximum units spendable per period (or initial balance for `PrepaidWallet`).
    pub limit: QuotaUnits,
    /// Reset / replenishment semantics.
    pub period: BudgetPeriod,
}

impl BudgetLedgerSpec {
    /// Create a prepaid wallet budget with an initial balance.
    #[inline]
    pub const fn prepaid(initial_balance: QuotaUnits) -> Self {
        Self {
            limit: initial_balance,
            period: BudgetPeriod::PrepaidWallet,
        }
    }

    /// Create a fixed tumbling window budget (e.g., hourly, daily, monthly).
    #[inline]
    pub const fn fixed_window(limit: QuotaUnits, window: Duration) -> Self {
        Self {
            limit,
            period: BudgetPeriod::FixedWindow { window },
        }
    }
}

/// Complete enforcement policy for a single scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaPolicy {
    /// Optional short-window burst / TPM protection.
    pub rate: Option<RateLimitSpec>,
    /// Optional hard daily/monthly/prepaid spend cap.
    pub budget: Option<BudgetLedgerSpec>,
    /// Progressive streaming output tranche size (in output tokens, default `1_024`).
    pub output_tranche_tokens: u64,
    /// Server-side failsafe TTL for active leases (default `300s`).
    pub lease_ttl: Duration,
}

impl QuotaPolicy {
    /// Default progressive streaming output tranche size (`1_024` output tokens).
    pub const DEFAULT_OUTPUT_TRANCHE_TOKENS: u64 = 1_024;
    /// Default lease TTL (`300` seconds).
    pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(300);

    /// Create a policy enforcing only a velocity rate limit.
    #[inline]
    pub const fn rate_only(rate: RateLimitSpec) -> Self {
        Self {
            rate: Some(rate),
            budget: None,
            output_tranche_tokens: Self::DEFAULT_OUTPUT_TRANCHE_TOKENS,
            lease_ttl: Self::DEFAULT_LEASE_TTL,
        }
    }

    /// Create a policy enforcing only a depleting budget ledger.
    #[inline]
    pub const fn budget_only(budget: BudgetLedgerSpec) -> Self {
        Self {
            rate: None,
            budget: Some(budget),
            output_tranche_tokens: Self::DEFAULT_OUTPUT_TRANCHE_TOKENS,
            lease_ttl: Self::DEFAULT_LEASE_TTL,
        }
    }

    /// Create a policy enforcing both a rate limit and a hard budget ledger.
    #[inline]
    pub const fn rate_and_budget(rate: RateLimitSpec, budget: BudgetLedgerSpec) -> Self {
        Self {
            rate: Some(rate),
            budget: Some(budget),
            output_tranche_tokens: Self::DEFAULT_OUTPUT_TRANCHE_TOKENS,
            lease_ttl: Self::DEFAULT_LEASE_TTL,
        }
    }

    /// Override the progressive output tranche size (in output tokens).
    #[inline]
    pub const fn with_output_tranche_tokens(mut self, tokens: u64) -> Self {
        self.output_tranche_tokens = tokens;
        self
    }

    /// Override the active lease TTL.
    #[inline]
    pub const fn with_lease_ttl(mut self, ttl: Duration) -> Self {
        self.lease_ttl = ttl;
        self
    }
}

/// Internal O(1) continuous nanosecond lazy token bucket state.
///
/// Uses `u128` intermediates and a sub-unit numerator remainder (`0..1_000_000_000`)
/// so high-RPS polling never loses fractional refills and 100+ year idle periods never overflow.
/// Uses `i128` for `available_units` so overdraft settlements cleanly carry negative balance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateBucketState {
    /// Currently available units (may be negative after an overdraft settlement).
    pub available_units: i128,
    /// Fractional unit carry numerator in `0..1_000_000_000`.
    pub remainder_num: u64,
    /// Monotonic timestamp (nanoseconds) of last refill update.
    pub last_refill_ns: u64,
}

impl RateBucketState {
    /// Initialize a full bucket at `now_ns`.
    #[inline]
    pub const fn new(spec: RateLimitSpec, now_ns: u64) -> Self {
        Self {
            available_units: spec.burst_capacity.0 as i128,
            remainder_num: 0,
            last_refill_ns: now_ns,
        }
    }

    /// Compute the refilled state at `now_ns` without mutating `self`.
    #[inline]
    pub fn preview_refill(&self, spec: RateLimitSpec, now_ns: u64) -> Self {
        let elapsed_ns = now_ns.saturating_sub(self.last_refill_ns);
        let new_last_ns = self.last_refill_ns.max(now_ns);
        let burst = spec.burst_capacity.0 as i128;

        if elapsed_ns == 0 || spec.refill_per_sec.0 == 0 {
            let clamped = self.available_units.min(burst);
            let rem = if clamped >= burst {
                0
            } else {
                self.remainder_num
            };
            return Self {
                available_units: clamped,
                remainder_num: rem,
                last_refill_ns: new_last_ns,
            };
        }

        let total_num = (self.remainder_num as u128)
            .saturating_add((elapsed_ns as u128).saturating_mul(spec.refill_per_sec.0 as u128));
        let added_u128 = total_num / NANOS_PER_SEC;
        let new_rem = (total_num % NANOS_PER_SEC) as u64;

        let added = added_u128.min(i128::MAX as u128) as i128;
        let new_avail = self.available_units.saturating_add(added).min(burst);
        let final_rem = if new_avail >= burst { 0 } else { new_rem };

        Self {
            available_units: new_avail,
            remainder_num: final_rem,
            last_refill_ns: new_last_ns,
        }
    }

    /// Exact wait duration required for this refilled bucket to accumulate `needed` units.
    ///
    /// Returns `None` if `spec.refill_per_sec` is `0` or if `needed` exceeds `burst_capacity`.
    #[inline]
    pub fn retry_after_for(&self, spec: RateLimitSpec, needed: QuotaUnits) -> Option<Duration> {
        let needed_i128 = needed.0 as i128;
        if self.available_units >= needed_i128 {
            return Some(Duration::ZERO);
        }
        if spec.refill_per_sec.0 == 0 || needed.0 > spec.burst_capacity.0 {
            return None;
        }
        let deficit_units = (needed_i128 - self.available_units) as u128;
        let needed_num = deficit_units
            .saturating_mul(NANOS_PER_SEC)
            .saturating_sub(self.remainder_num as u128);
        let rate = spec.refill_per_sec.0 as u128;
        let wait_ns = needed_num.div_ceil(rate);
        let secs = (wait_ns / NANOS_PER_SEC).min(u64::MAX as u128) as u64;
        let subsec_nanos = (wait_ns % NANOS_PER_SEC) as u32;
        Some(Duration::new(secs, subsec_nanos))
    }

    /// Time until the bucket returns to full `burst_capacity`.
    #[inline]
    pub fn time_to_full(&self, spec: RateLimitSpec) -> Option<Duration> {
        self.retry_after_for(spec, spec.burst_capacity)
    }

    /// Non-negative remaining units suitable for response headers.
    #[inline]
    pub const fn remaining_non_negative(&self) -> QuotaUnits {
        if self.available_units <= 0 {
            QuotaUnits::ZERO
        } else {
            QuotaUnits(self.available_units as u64)
        }
    }
}

/// Internal depleting budget ledger state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetState {
    /// Remaining units (may be negative after an overdraft settlement).
    pub remaining: i128,
    /// Current tumbling window ID (`unix_epoch_ms / window_ms`), or `0` for `PrepaidWallet`.
    pub window_id: u64,
}

impl BudgetState {
    /// Compute the tumbling window ID and remaining duration in the current window.
    #[inline]
    pub fn current_window(window: Duration, now_ms: u64) -> (u64, Duration) {
        let window_ms = window.as_millis().max(1).min(u64::MAX as u128) as u64;
        let id = now_ms / window_ms;
        let elapsed_in_window = now_ms % window_ms;
        let remaining_ms = window_ms.saturating_sub(elapsed_in_window);
        (id, Duration::from_millis(remaining_ms))
    }

    /// Initialize budget state for `spec` at `now_ms`.
    #[inline]
    pub fn new(spec: BudgetLedgerSpec, now_ms: u64) -> Self {
        let window_id = match spec.period {
            BudgetPeriod::PrepaidWallet => 0,
            BudgetPeriod::FixedWindow { window } => Self::current_window(window, now_ms).0,
        };
        Self {
            remaining: spec.limit.0 as i128,
            window_id,
        }
    }

    /// Preview budget state at `now_ms`, applying tumbling window reset if needed.
    ///
    /// Also returns `reset_after` (`Some(remaining_in_window)` for `FixedWindow`, `None` for `PrepaidWallet`).
    #[inline]
    pub fn preview_at(&self, spec: BudgetLedgerSpec, now_ms: u64) -> (Self, Option<Duration>) {
        match spec.period {
            BudgetPeriod::PrepaidWallet => (*self, None),
            BudgetPeriod::FixedWindow { window } => {
                let (curr_id, reset_after) = Self::current_window(window, now_ms);
                if curr_id > self.window_id {
                    (
                        Self {
                            remaining: spec.limit.0 as i128,
                            window_id: curr_id,
                        },
                        Some(reset_after),
                    )
                } else {
                    (*self, Some(reset_after))
                }
            }
        }
    }

    /// Non-negative remaining units suitable for response headers.
    #[inline]
    pub const fn remaining_non_negative(&self) -> QuotaUnits {
        if self.remaining <= 0 {
            QuotaUnits::ZERO
        } else {
            QuotaUnits(self.remaining as u64)
        }
    }
}
