//! Observability, billing ledger hooks (`QuotaObserver`), and optional metrics export.

use crate::policy::ScopeKey;
use crate::store::{LeaseId, Rejection};
use crate::units::{QuotaUnits, TokenUsage};

/// Reason a quota lease reached final settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminationReason {
    /// Upstream finished normally and emitted an authoritative provider usage block.
    CompletedAuthoritative,
    /// Upstream finished `200 OK` without a usage block; settled via live UTF-8 delta counter.
    CompletedEstimated,
    /// Client disconnected or cancelled the future mid-stream; settled partial live usage.
    ClientCancelled,
    /// Stream exceeded hard quota during progressive top-up and was cut off.
    QuotaCutOff,
    /// Upstream returned a `4xx`/`5xx` error; 100% of reservation refunded.
    UpstreamError {
        /// HTTP status code returned by upstream.
        status: u16,
    },
}

/// Immutable settlement summary emitted to [`QuotaObserver::on_settle`].
#[derive(Debug, Clone)]
pub struct SettleEvent<'a> {
    /// Unique lease identifier for deduplicating downstream billing writes.
    pub lease_id: LeaseId,
    /// Scopes charged for this lease.
    pub scopes: &'a [ScopeKey],
    /// Total units reserved across pre-flight and any mid-stream tranche top-ups.
    pub reserved: QuotaUnits,
    /// Final units charged upon settlement.
    pub actual_cost: QuotaUnits,
    /// Normalized 5-bucket token usage (authoritative or estimated).
    pub usage: TokenUsage,
    /// Lifecycle termination reason.
    pub reason: TerminationReason,
}

impl SettleEvent<'_> {
    /// Units refunded back to the store (`reserved - actual_cost`, or `0` on overdraft).
    #[inline]
    pub const fn refunded(&self) -> QuotaUnits {
        self.reserved.saturating_sub(self.actual_cost)
    }

    /// Units charged beyond the reserved amount (`actual_cost - reserved`, or `0` if within reserve).
    #[inline]
    pub const fn overdraft(&self) -> QuotaUnits {
        self.actual_cost.saturating_sub(self.reserved)
    }
}

/// Non-blocking hook for usage billing ledgers, metrics, and audit logging.
///
/// Implementations **must be non-blocking** because `on_settle` may be invoked inside
/// `Drop::drop` on client cancellation.
pub trait QuotaObserver: Send + Sync + 'static {
    /// Called once when a lease settles (completion, cutoff, error, or cancellation).
    fn on_settle(&self, event: &SettleEvent<'_>);

    /// Called when a pre-flight reservation or mid-stream top-up is rejected.
    fn on_reject(&self, scopes: &[ScopeKey], rejection: &Rejection) {
        let _ = (scopes, rejection);
    }
}

/// No-op observer that discards all events.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopObserver;

impl QuotaObserver for NoopObserver {
    #[inline]
    fn on_settle(&self, _event: &SettleEvent<'_>) {}
}

/// Built-in `metrics` observer emitting OpenTelemetry `gen_ai`-aligned counters.
#[cfg(feature = "metrics")]
#[derive(Debug, Clone, Copy, Default)]
pub struct MetricsObserver;

#[cfg(feature = "metrics")]
impl QuotaObserver for MetricsObserver {
    fn on_settle(&self, event: &SettleEvent<'_>) {
        let reason = match event.reason {
            TerminationReason::CompletedAuthoritative => "completed_authoritative",
            TerminationReason::CompletedEstimated => "completed_estimated",
            TerminationReason::ClientCancelled => "client_cancelled",
            TerminationReason::QuotaCutOff => "quota_cut_off",
            TerminationReason::UpstreamError { .. } => "upstream_error",
        };

        metrics::counter!("token_quota.reserved", "reason" => reason)
            .increment(event.reserved.as_u64());
        metrics::counter!("token_quota.settled", "reason" => reason)
            .increment(event.actual_cost.as_u64());
        metrics::counter!("token_quota.refunded", "reason" => reason)
            .increment(event.refunded().as_u64());

        if event.usage.uncached_input_tokens > 0 {
            metrics::counter!("gen_ai.client.token.usage", "gen_ai.token.type" => "input")
                .increment(event.usage.uncached_input_tokens);
        }
        if event.usage.cache_read_tokens > 0 {
            metrics::counter!("gen_ai.client.token.usage", "gen_ai.token.type" => "cache_read")
                .increment(event.usage.cache_read_tokens);
        }
        if event.usage.cache_write_tokens > 0 {
            metrics::counter!("gen_ai.client.token.usage", "gen_ai.token.type" => "cache_write")
                .increment(event.usage.cache_write_tokens);
        }
        if event.usage.output_tokens > 0 {
            metrics::counter!("gen_ai.client.token.usage", "gen_ai.token.type" => "output")
                .increment(event.usage.output_tokens);
        }
        if event.usage.reasoning_tokens > 0 {
            metrics::counter!("gen_ai.client.token.usage", "gen_ai.token.type" => "reasoning")
                .increment(event.usage.reasoning_tokens);
        }

        if matches!(event.reason, TerminationReason::QuotaCutOff) {
            metrics::counter!("token_quota.cutoff_streams").increment(1);
        }
    }

    fn on_reject(&self, _scopes: &[ScopeKey], rejection: &Rejection) {
        metrics::counter!(
            "token_quota.rejections",
            "scope" => rejection.exhausted_scope.to_string(),
        )
        .increment(1);
    }
}
