//! Cancellation-safe `LeaseGuard` with `Drop`-guaranteed settlement.

use std::sync::Arc;

use crate::observer::{QuotaObserver, SettleEvent, TerminationReason};
use crate::policy::ScopeKey;
use crate::store::{LeaseId, QuotaStore, ScopedPolicy};
use crate::units::{QuotaUnits, TokenUsage};

/// RAII guard for an active quota reservation lease.
///
/// Guarantees that every reservation is settled exactly once:
/// - Explicitly via [`LeaseGuard::settle_exact`] or [`LeaseGuard::refund_full`], or
/// - Automatically inside [`Drop::drop`] if the request future or streaming body is
///   cancelled/dropped mid-flight (billing `fallback_cost_so_far` and refunding the
///   unused remainder).
pub struct LeaseGuard {
    lease_id: LeaseId,
    store: Arc<dyn QuotaStore>,
    observer: Option<Arc<dyn QuotaObserver>>,
    scopes: Arc<[ScopedPolicy]>,
    scope_keys: Arc<[ScopeKey]>,
    total_reserved: QuotaUnits,
    /// Accumulated fallback cost observed so far (`0` pre-headers; `input_est + live_delta` mid-stream).
    fallback_cost_so_far: QuotaUnits,
    settled: bool,
}

impl LeaseGuard {
    /// Create a new active [`LeaseGuard`] after a successful store reservation.
    pub fn new(
        lease_id: LeaseId,
        store: Arc<dyn QuotaStore>,
        observer: Option<Arc<dyn QuotaObserver>>,
        scopes: Arc<[ScopedPolicy]>,
        initial_reserved: QuotaUnits,
    ) -> Self {
        let scope_keys: Arc<[ScopeKey]> = scopes.iter().map(|s| s.scope.clone()).collect();
        Self {
            lease_id,
            store,
            observer,
            scopes,
            scope_keys,
            total_reserved: initial_reserved,
            fallback_cost_so_far: QuotaUnits::ZERO,
            settled: false,
        }
    }

    /// Unique identifier for this lease.
    #[inline]
    pub const fn lease_id(&self) -> LeaseId {
        self.lease_id
    }

    /// Total units currently reserved under this lease (initial + top-ups).
    #[inline]
    pub const fn total_reserved(&self) -> QuotaUnits {
        self.total_reserved
    }

    /// Current fallback cost that will be billed if this guard is dropped unexpectedly.
    #[inline]
    pub const fn fallback_cost_so_far(&self) -> QuotaUnits {
        self.fallback_cost_so_far
    }

    /// Returns `true` if this lease has already been settled.
    #[inline]
    pub const fn is_settled(&self) -> bool {
        self.settled
    }

    /// Underlying quota store backing this lease.
    #[inline]
    pub fn store(&self) -> &Arc<dyn QuotaStore> {
        &self.store
    }

    /// Scoped policies attached to this lease.
    #[inline]
    pub fn scopes(&self) -> &Arc<[ScopedPolicy]> {
        &self.scopes
    }

    /// Scope keys attached to this lease.
    #[inline]
    pub fn scope_keys(&self) -> &[ScopeKey] {
        &self.scope_keys
    }

    /// Optional observer attached to this lease.
    #[inline]
    pub fn observer(&self) -> Option<&Arc<dyn QuotaObserver>> {
        self.observer.as_ref()
    }

    /// Record a successful mid-stream progressive tranche top-up.
    #[inline]
    pub fn record_top_up(&mut self, extra: QuotaUnits) {
        self.total_reserved = self.total_reserved.saturating_add(extra);
    }

    /// Update the live fallback cost accrued so far (used if the stream is dropped before EOF).
    #[inline]
    pub fn update_live_fallback_cost(&mut self, cost: QuotaUnits) {
        self.fallback_cost_so_far = cost;
    }

    /// Explicitly settle this lease with an authoritative or estimated final cost.
    pub fn settle_exact(
        mut self,
        actual_cost: QuotaUnits,
        usage: TokenUsage,
        reason: TerminationReason,
    ) {
        self.settle_inner(actual_cost, usage, reason);
    }

    /// Explicitly refund 100% of this lease (e.g., on upstream `4xx`/`5xx` error).
    pub fn refund_full(mut self, reason: TerminationReason) {
        self.settle_inner(QuotaUnits::ZERO, TokenUsage::default(), reason);
    }

    #[inline]
    fn settle_inner(
        &mut self,
        actual_cost: QuotaUnits,
        usage: TokenUsage,
        reason: TerminationReason,
    ) {
        if self.settled {
            return;
        }
        self.settled = true;
        self.store.settle_nonblocking(
            self.lease_id,
            &self.scope_keys,
            self.total_reserved,
            actual_cost,
        );
        if let Some(obs) = &self.observer {
            obs.on_settle(&SettleEvent {
                lease_id: self.lease_id,
                scopes: &self.scope_keys,
                reserved: self.total_reserved,
                actual_cost,
                usage,
                reason,
            });
        }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if !self.settled {
            // Client disconnected or Future was aborted:
            // - Aborted before headers (`fallback_cost_so_far == 0`) -> refunds 100%.
            // - Aborted mid-stream -> bills `fallback_cost_so_far` and refunds unused remainder.
            let actual = self.fallback_cost_so_far;
            self.settle_inner(
                actual,
                TokenUsage::default(),
                TerminationReason::ClientCancelled,
            );
        }
    }
}

impl std::fmt::Debug for LeaseGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseGuard")
            .field("lease_id", &self.lease_id)
            .field("scope_keys", &self.scope_keys)
            .field("total_reserved", &self.total_reserved)
            .field("fallback_cost_so_far", &self.fallback_cost_so_far)
            .field("settled", &self.settled)
            .finish()
    }
}
