//! `MeteredBody<B>` streaming wrapper with proactive 75% lookahead tranche top-up
//! and `Drop`-safe cancellation settlement.

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use pin_project_lite::pin_project;

use crate::error::QuotaError;
use crate::lease::LeaseGuard;
use crate::observer::TerminationReason;
use crate::parser::UsageParser;
use crate::store::{BoxFuture, Rejection};
use crate::units::{ModelPricing, QuotaUnits, TokenUsage};

const DEFAULT_SSE_CUTOFF_FRAME: &[u8] =
    b"event: error\ndata: {\"error\":{\"type\":\"quota_exceeded\",\"code\":\"quota_exceeded\",\"message\":\"Token quota exhausted mid-stream\"}}\n\ndata: [DONE]\n\n";

/// Policy controlling how [`MeteredBody`] responds when a mid-stream tranche top-up is rejected.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum MidStreamAction {
    /// Emit a syntactically valid final SSE error frame + `[DONE]` and close cleanly.
    ///
    /// Best default for client SDKs that parse SSE streams.
    #[default]
    InjectSseErrorAndClose,
    /// Allow the current stream to finish up to `max_overdraft` units past the paid tranches,
    /// debiting a negative balance at settlement for the next request to pay off.
    ///
    /// If live output exceeds `max_overdraft`, falls back to injecting an SSE error frame and closing.
    AllowFinishWithOverdraft {
        /// Maximum unpaid overdraft permitted for the active stream.
        max_overdraft: QuotaUnits,
    },
    /// Immediately terminate the body stream with [`MeteredBodyError::Quota`].
    AbortStream,
}

/// Error type yielded by [`MeteredBody`], preserving the inner body error `E` alongside
/// mid-stream [`QuotaError`]s.
#[derive(Debug)]
pub enum MeteredBodyError<E> {
    /// Error propagated from the wrapped inner HTTP body.
    Inner(E),
    /// Quota enforcement or store error during streaming.
    Quota(QuotaError),
}

impl<E: fmt::Display> fmt::Display for MeteredBodyError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inner(e) => write!(f, "{e}"),
            Self::Quota(e) => write!(f, "{e}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for MeteredBodyError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Inner(e) => Some(e),
            Self::Quota(e) => Some(e),
        }
    }
}

type InFlightTopUp = (
    QuotaUnits,
    BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>>,
);

/// Configuration options for constructing a [`MeteredBody`].
#[derive(Debug, Clone)]
pub struct MeteredBodyConfig {
    /// Per-token model pricing used to convert token counts to [`QuotaUnits`].
    pub pricing: ModelPricing,
    /// Pre-flight estimated input tokens (used if the stream ends without an authoritative usage frame).
    pub pre_flight_input_tokens: u64,
    /// Output tokens already paid for in the initial pre-flight reservation.
    pub initial_paid_output_tokens: u64,
    /// Incremental output tokens requested on each progressive top-up (`0` disables mid-stream top-ups).
    pub tranche_tokens: u64,
    /// Action taken if a mid-stream tranche top-up is rejected.
    pub mid_stream_action: MidStreamAction,
    /// Custom SSE cutoff payload (defaults to an OpenAI/SSE-compatible `quota_exceeded` event).
    pub cutoff_sse_frame: Bytes,
}

impl MeteredBodyConfig {
    /// Construct a [`MeteredBodyConfig`] with standard defaults.
    pub fn new(
        pricing: ModelPricing,
        pre_flight_input_tokens: u64,
        initial_paid_output_tokens: u64,
        tranche_tokens: u64,
    ) -> Self {
        Self {
            pricing,
            pre_flight_input_tokens,
            initial_paid_output_tokens,
            tranche_tokens,
            mid_stream_action: MidStreamAction::InjectSseErrorAndClose,
            cutoff_sse_frame: Bytes::from_static(DEFAULT_SSE_CUTOFF_FRAME),
        }
    }

    /// Override the [`MidStreamAction`].
    pub fn with_mid_stream_action(mut self, action: MidStreamAction) -> Self {
        self.mid_stream_action = action;
        self
    }

    /// Override the SSE frame emitted by [`MidStreamAction::InjectSseErrorAndClose`].
    pub fn with_cutoff_sse_frame(mut self, frame: Bytes) -> Self {
        self.cutoff_sse_frame = frame;
        self
    }
}

pin_project! {
    /// Streaming `http_body::Body` wrapper that meters provider SSE/JSON usage, performs
    /// proactive 75% lookahead progressive tranche top-ups, and guarantees settlement on
    /// EOF, cutoff, error, or abrupt client disconnect (`Drop`).
    pub struct MeteredBody<B> {
        #[pin]
        inner: B,
        lease: Option<LeaseGuard>,
        parser: Box<dyn UsageParser>,
        pricing: ModelPricing,
        pre_flight_input_tokens: u64,
        paid_output_tokens: u64,
        tranche_tokens: u64,
        in_flight_top_up: Option<InFlightTopUp>,
        deferred_rejection: Option<Rejection>,
        mid_stream_action: MidStreamAction,
        cutoff_sse_frame: Bytes,
        pending_cutoff_frame: Option<Bytes>,
        terminated_by_cutoff: bool,
    }
}

impl<B> MeteredBody<B> {
    /// Wrap an upstream response body `inner` with an active [`LeaseGuard`] and [`UsageParser`].
    pub fn new(
        inner: B,
        mut lease: LeaseGuard,
        parser: Box<dyn UsageParser>,
        config: MeteredBodyConfig,
    ) -> Self {
        // Once upstream returns 200 OK and starts streaming, the pre-flight input tokens
        // have already been processed by the model; initialize fallback cost accordingly.
        let initial_fallback = config.pricing.input_cost(config.pre_flight_input_tokens);
        lease.update_live_fallback_cost(initial_fallback);

        Self {
            inner,
            lease: Some(lease),
            parser,
            pricing: config.pricing,
            pre_flight_input_tokens: config.pre_flight_input_tokens,
            paid_output_tokens: config.initial_paid_output_tokens,
            tranche_tokens: config.tranche_tokens,
            in_flight_top_up: None,
            deferred_rejection: None,
            mid_stream_action: config.mid_stream_action,
            cutoff_sse_frame: config.cutoff_sse_frame,
            pending_cutoff_frame: None,
            terminated_by_cutoff: false,
        }
    }

    /// Output tokens currently covered by reserved tranches.
    #[inline]
    pub fn paid_output_tokens(&self) -> u64 {
        self.paid_output_tokens
    }

    /// Reference to the active [`LeaseGuard`], if not yet settled.
    #[inline]
    pub fn lease(&self) -> Option<&LeaseGuard> {
        self.lease.as_ref()
    }
}

fn current_live_cost(
    parser: &dyn UsageParser,
    pricing: &ModelPricing,
    pre_flight_input_tokens: u64,
) -> (QuotaUnits, TokenUsage) {
    if let Some(auth) = parser.authoritative_usage() {
        // For Anthropic `message_start`, authoritative usage may initially report output_tokens=0
        // before `message_delta` arrives; keep max with live estimate for safe mid-stream billing.
        let live_out = parser.live_estimated_output_tokens();
        let mut effective = auth;
        if live_out > effective.total_billed_output() {
            effective.output_tokens = live_out.saturating_sub(effective.reasoning_tokens);
        }
        (pricing.cost_of(&effective), effective)
    } else {
        let est = TokenUsage {
            uncached_input_tokens: pre_flight_input_tokens,
            output_tokens: parser.live_estimated_output_tokens(),
            ..Default::default()
        };
        (pricing.cost_of(&est), est)
    }
}

#[inline]
fn at_proactive_watermark(live_out: u64, paid_out: u64) -> bool {
    // 75% watermark: live_out * 4 >= paid_out * 3 (using u128 to prevent overflow).
    (live_out as u128) * 4 >= (paid_out as u128) * 3
}

/// Result of attempting to enforce a cutoff rejection when `live_out >= paid_output_tokens`.
enum CutoffDecision<E> {
    /// Overdraft allowance covers current output; keep streaming.
    ContinueWithOverdraft,
    /// Emit SSE cutoff frame and terminate cleanly.
    EmitFrame(Bytes),
    /// Immediately return an abort stream error.
    Abort(MeteredBodyError<E>),
}

impl<B> Body for MeteredBody<B>
where
    B: Body<Data = Bytes>,
{
    type Data = Bytes;
    type Error = MeteredBodyError<B::Error>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.project();

        // 1. Flush any queued SSE cutoff frame first.
        if let Some(frame_bytes) = this.pending_cutoff_frame.take() {
            return Poll::Ready(Some(Ok(Frame::data(frame_bytes))));
        }
        if *this.terminated_by_cutoff {
            return Poll::Ready(None);
        }

        // 2. Drive any in-flight async top-up future non-blockingly.
        let live_out_before = this.parser.live_estimated_output_tokens();
        if let Some((extra_cost, mut fut)) = this.in_flight_top_up.take() {
            match fut.as_mut().poll(cx) {
                Poll::Ready(Ok(Ok(_))) => {
                    if let Some(lease) = this.lease.as_mut() {
                        lease.record_top_up(extra_cost);
                    }
                    *this.paid_output_tokens =
                        this.paid_output_tokens.saturating_add(*this.tranche_tokens);
                }
                Poll::Ready(Ok(Err(rej))) => {
                    if let Some(lease) = this.lease.as_ref() {
                        if let Some(obs) = lease.observer() {
                            obs.on_reject(lease.scope_keys(), &rej);
                        }
                    }
                    *this.deferred_rejection = Some(rej);
                }
                Poll::Ready(Err(err)) => {
                    if let Some(lease) = this.lease.take() {
                        let (cost, usage) = current_live_cost(
                            this.parser.as_ref(),
                            this.pricing,
                            *this.pre_flight_input_tokens,
                        );
                        lease.settle_exact(cost, usage, TerminationReason::CompletedEstimated);
                    }
                    *this.terminated_by_cutoff = true;
                    return Poll::Ready(Some(Err(MeteredBodyError::Quota(err))));
                }
                Poll::Pending => {
                    *this.in_flight_top_up = Some((extra_cost, fut));
                    // Only park if we have hit the 100% hard ceiling of paid tokens!
                    if *this.tranche_tokens > 0 && live_out_before >= *this.paid_output_tokens {
                        return Poll::Pending;
                    }
                }
            }
        }

        // 3. Enforce deferred rejection once output reaches the paid ceiling.
        if *this.tranche_tokens > 0 && live_out_before >= *this.paid_output_tokens {
            if let Some(rej) = this.deferred_rejection.clone() {
                match enforce_cutoff::<B::Error>(
                    rej,
                    this.mid_stream_action,
                    live_out_before,
                    *this.paid_output_tokens,
                    this.pricing,
                    this.cutoff_sse_frame,
                    this.lease,
                    this.parser.as_ref(),
                    *this.pre_flight_input_tokens,
                    this.terminated_by_cutoff,
                ) {
                    CutoffDecision::ContinueWithOverdraft => {}
                    CutoffDecision::EmitFrame(bytes) => {
                        return Poll::Ready(Some(Ok(Frame::data(bytes))));
                    }
                    CutoffDecision::Abort(err) => {
                        return Poll::Ready(Some(Err(err)));
                    }
                }
            }
        }

        // 4. Poll the wrapped upstream body for the next frame.
        match this.inner.poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                // Normal EOF: flush trailing line & settle with authoritative or live estimated cost.
                if let Some(lease) = this.lease.take() {
                    if let Some(auth) = this.parser.finish() {
                        let cost = this.pricing.cost_of(&auth);
                        lease.settle_exact(cost, auth, TerminationReason::CompletedAuthoritative);
                    } else {
                        let est = TokenUsage {
                            uncached_input_tokens: *this.pre_flight_input_tokens,
                            output_tokens: this.parser.live_estimated_output_tokens(),
                            ..Default::default()
                        };
                        let cost = this.pricing.cost_of(&est);
                        lease.settle_exact(cost, est, TerminationReason::CompletedEstimated);
                    }
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(e))) => {
                if let Some(lease) = this.lease.take() {
                    let (cost, usage) = current_live_cost(
                        this.parser.as_ref(),
                        this.pricing,
                        *this.pre_flight_input_tokens,
                    );
                    lease.settle_exact(cost, usage, TerminationReason::CompletedEstimated);
                }
                Poll::Ready(Some(Err(MeteredBodyError::Inner(e))))
            }
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    this.parser.on_chunk(data);

                    let (live_cost, _) = current_live_cost(
                        this.parser.as_ref(),
                        this.pricing,
                        *this.pre_flight_input_tokens,
                    );
                    if let Some(lease) = this.lease.as_mut() {
                        lease.update_live_fallback_cost(live_cost);
                    }

                    // Proactive 75% lookahead progressive tranche top-up loop.
                    let live_out = this.parser.live_estimated_output_tokens();
                    if *this.tranche_tokens > 0 && this.deferred_rejection.is_none() {
                        while this.in_flight_top_up.is_none()
                            && at_proactive_watermark(live_out, *this.paid_output_tokens)
                        {
                            let extra_cost = this.pricing.output_cost(*this.tranche_tokens);
                            let Some(lease) = this.lease.as_mut() else {
                                break;
                            };

                            if extra_cost.is_zero() {
                                *this.paid_output_tokens =
                                    this.paid_output_tokens.saturating_add(*this.tranche_tokens);
                                continue;
                            }

                            match lease.store().try_top_up_sync(
                                lease.lease_id(),
                                lease.scopes(),
                                extra_cost,
                            ) {
                                Some(Ok(_)) => {
                                    lease.record_top_up(extra_cost);
                                    *this.paid_output_tokens = this
                                        .paid_output_tokens
                                        .saturating_add(*this.tranche_tokens);
                                }
                                Some(Err(rej)) => {
                                    if let Some(obs) = lease.observer() {
                                        obs.on_reject(lease.scope_keys(), &rej);
                                    }
                                    *this.deferred_rejection = Some(rej);
                                    break;
                                }
                                None => {
                                    // Async store fallback: launch top-up and poll once non-blockingly!
                                    let mut fut = lease.store().top_up_async(
                                        lease.lease_id(),
                                        lease.scopes().to_vec(),
                                        extra_cost,
                                    );
                                    match fut.as_mut().poll(cx) {
                                        Poll::Ready(Ok(Ok(_))) => {
                                            lease.record_top_up(extra_cost);
                                            *this.paid_output_tokens = this
                                                .paid_output_tokens
                                                .saturating_add(*this.tranche_tokens);
                                        }
                                        Poll::Ready(Ok(Err(rej))) => {
                                            if let Some(obs) = lease.observer() {
                                                obs.on_reject(lease.scope_keys(), &rej);
                                            }
                                            *this.deferred_rejection = Some(rej);
                                            break;
                                        }
                                        Poll::Ready(Err(err)) => {
                                            if let Some(lease) = this.lease.take() {
                                                let (cost, usage) = current_live_cost(
                                                    this.parser.as_ref(),
                                                    this.pricing,
                                                    *this.pre_flight_input_tokens,
                                                );
                                                lease.settle_exact(
                                                    cost,
                                                    usage,
                                                    TerminationReason::CompletedEstimated,
                                                );
                                            }
                                            *this.terminated_by_cutoff = true;
                                            return Poll::Ready(Some(Err(
                                                MeteredBodyError::Quota(err),
                                            )));
                                        }
                                        Poll::Pending => {
                                            *this.in_flight_top_up = Some((extra_cost, fut));
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // If this chunk pushed live_out past the paid ceiling and a rejection occurred,
                    // enforce MidStreamAction immediately (never emit unpaid frames on Abort/CutOff).
                    if *this.tranche_tokens > 0 && live_out > *this.paid_output_tokens {
                        if let Some(rej) = this.deferred_rejection.clone() {
                            match enforce_cutoff::<B::Error>(
                                rej,
                                this.mid_stream_action,
                                live_out,
                                *this.paid_output_tokens,
                                this.pricing,
                                this.cutoff_sse_frame,
                                this.lease,
                                this.parser.as_ref(),
                                *this.pre_flight_input_tokens,
                                this.terminated_by_cutoff,
                            ) {
                                CutoffDecision::ContinueWithOverdraft => {}
                                CutoffDecision::EmitFrame(bytes) => {
                                    // Drop the unpaid over-budget frame immediately and emit the
                                    // SSE cutoff error frame right now before closing cleanly.
                                    return Poll::Ready(Some(Ok(Frame::data(bytes))));
                                }
                                CutoffDecision::Abort(err) => {
                                    return Poll::Ready(Some(Err(err)));
                                }
                            }
                        }
                    }
                }

                Poll::Ready(Some(Ok(frame)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        if self.pending_cutoff_frame.is_some() {
            return false;
        }
        if self.terminated_by_cutoff {
            return true;
        }
        // Keep stream open until lease is explicitly settled on EOF so empty bodies settle
        // with `Completed*` rather than `ClientCancelled`.
        if self.lease.is_some() {
            return false;
        }
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }
}

#[allow(clippy::too_many_arguments)]
fn enforce_cutoff<E>(
    rej: Rejection,
    action: &MidStreamAction,
    live_out: u64,
    paid_out: u64,
    pricing: &ModelPricing,
    cutoff_sse_frame: &Bytes,
    lease: &mut Option<LeaseGuard>,
    parser: &dyn UsageParser,
    pre_flight_input_tokens: u64,
    terminated_by_cutoff: &mut bool,
) -> CutoffDecision<E> {
    match action {
        MidStreamAction::AllowFinishWithOverdraft { max_overdraft } => {
            let unpaid_tokens = live_out.saturating_sub(paid_out);
            let unpaid_cost = pricing.output_cost(unpaid_tokens);
            if unpaid_cost <= *max_overdraft {
                return CutoffDecision::ContinueWithOverdraft;
            }
            settle_cutoff(lease, parser, pricing, pre_flight_input_tokens);
            *terminated_by_cutoff = true;
            CutoffDecision::EmitFrame(cutoff_sse_frame.clone())
        }
        MidStreamAction::InjectSseErrorAndClose => {
            settle_cutoff(lease, parser, pricing, pre_flight_input_tokens);
            *terminated_by_cutoff = true;
            CutoffDecision::EmitFrame(cutoff_sse_frame.clone())
        }
        MidStreamAction::AbortStream => {
            settle_cutoff(lease, parser, pricing, pre_flight_input_tokens);
            *terminated_by_cutoff = true;
            CutoffDecision::Abort(MeteredBodyError::Quota(QuotaError::QuotaCutOff(rej)))
        }
    }
}

fn settle_cutoff(
    lease: &mut Option<LeaseGuard>,
    parser: &dyn UsageParser,
    pricing: &ModelPricing,
    pre_flight_input_tokens: u64,
) {
    if let Some(guard) = lease.take() {
        let (cost, usage) = current_live_cost(parser, pricing, pre_flight_input_tokens);
        // Since the unpaid boundary frame was withheld on hard cutoff, never charge past
        // the lease's reserved ceiling (preserves strict `total_spent <= budget` invariant).
        let capped_cost = cost.min(guard.total_reserved());
        guard.settle_exact(capped_cost, usage, TerminationReason::QuotaCutOff);
    }
}
