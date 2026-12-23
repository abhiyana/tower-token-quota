//! Quota storage trait (`QuotaStore`) and backend implementations.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::error::QuotaError;
use crate::policy::{QuotaPolicy, ScopeKey};
use crate::units::QuotaUnits;

#[cfg(feature = "hybrid")]
pub mod hybrid;
#[cfg(feature = "memory")]
pub mod memory;
#[cfg(feature = "redis")]
pub mod redis;

/// Heap-allocated `Send` future used for async `QuotaStore` fallback paths.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Unique identifier for an active quota reservation lease.
///
/// Generated via a lock-free atomic counter combined with a per-process 64-bit prefix
/// (zero syscalls on the hot path).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LeaseId(pub u128);

impl LeaseId {
    /// Generate a new process-unique (and cluster-collision-resistant) [`LeaseId`].
    #[inline]
    pub fn next() -> Self {
        static NODE_PREFIX: OnceLock<u64> = OnceLock::new();
        static COUNTER: AtomicU64 = AtomicU64::new(1);

        let prefix = *NODE_PREFIX.get_or_init(|| {
            let pid = std::process::id() as u64;
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0);
            // SplitMix64 mixing of startup timestamp + PID for collision resistance across pods.
            let mut z = nanos ^ pid.rotate_left(32) ^ 0x9E37_79B9_7F4A_7C15;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        });

        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        Self(((prefix as u128) << 64) | (seq as u128))
    }
}

/// Pair of a [`ScopeKey`] and the [`QuotaPolicy`] enforced on that scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedPolicy {
    /// Target scope key.
    pub scope: ScopeKey,
    /// Quota policy enforced on `scope`.
    pub policy: QuotaPolicy,
}

impl ScopedPolicy {
    /// Construct a new [`ScopedPolicy`].
    pub fn new(scope: ScopeKey, policy: QuotaPolicy) -> Self {
        Self { scope, policy }
    }
}

/// Successful pre-flight reservation grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    /// Lease identifier assigned to this reservation.
    pub lease_id: LeaseId,
    /// Units reserved by this grant.
    pub reserved: QuotaUnits,
    /// Minimum remaining units across all enforced scopes (for `X-Quota-Remaining`).
    pub min_remaining: QuotaUnits,
    /// Tightest limit corresponding to `min_remaining` (for `X-Quota-Limit`).
    pub limit: QuotaUnits,
    /// Shortest reset/refill duration among enforced scopes, if applicable.
    pub reset_after: Option<Duration>,
}

/// Rejection details returned when a scope has insufficient quota.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    /// First scope that failed the reservation check.
    pub exhausted_scope: ScopeKey,
    /// Remaining units currently available on `exhausted_scope`.
    pub remaining: QuotaUnits,
    /// Limit of the exhausted constraint (burst capacity or budget limit).
    pub limit: QuotaUnits,
    /// Estimated wait until enough quota becomes available (`None` for depleted `PrepaidWallet`
    /// or requests larger than `burst_capacity`).
    pub retry_after: Option<Duration>,
}

/// Dual synchronous-fast-path + asynchronous quota storage backend.
///
/// `http_body::Body::poll_frame` and `Drop::drop` are synchronous. Local stores such as
/// [`memory::MemoryStore`] implement `try_reserve_sync` and `try_top_up_sync` directly so
/// hot-path enforcement executes with zero `Box::pin` allocations.
pub trait QuotaStore: Send + Sync + 'static {
    /// Zero-allocation synchronous fast path for pre-flight reservation.
    ///
    /// Return `None` if this store requires async I/O (e.g., remote Redis).
    fn try_reserve_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
    ) -> Option<Result<Grant, Rejection>> {
        let _ = (lease_id, scopes, amount);
        None
    }

    /// Zero-allocation synchronous fast path for mid-stream progressive tranche top-up.
    ///
    /// Returns `Some(Ok(min_remaining))` on success, `Some(Err(rejection))` on exhaustion,
    /// or `None` if async I/O is required.
    fn try_top_up_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        extra: QuotaUnits,
    ) -> Option<Result<QuotaUnits, Rejection>> {
        let _ = (lease_id, scopes, extra);
        None
    }

    /// Synchronous, non-blocking final settlement (safe to invoke in `Drop::drop`).
    ///
    /// Implementations must be idempotent for repeated calls with the same `lease_id`.
    fn settle_nonblocking(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopeKey],
        total_reserved: QuotaUnits,
        actual_used: QuotaUnits,
    );

    /// Async pre-flight reservation fallback.
    fn reserve_async<'a>(
        &'a self,
        lease_id: LeaseId,
        scopes: &'a [ScopedPolicy],
        amount: QuotaUnits,
    ) -> BoxFuture<'a, Result<Result<Grant, Rejection>, QuotaError>>;

    /// Async mid-stream tranche top-up fallback.
    ///
    /// Takes owned `Vec<ScopedPolicy>` so `MeteredBody` can hold a `'static` in-flight future.
    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>>;

    /// Drain any queued background settlements before graceful process shutdown.
    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>>;
}
