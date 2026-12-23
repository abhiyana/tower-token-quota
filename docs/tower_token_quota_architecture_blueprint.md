# `tower-token-quota` — Complete Engineering Specification & Execution Blueprint (v3)

> **Crate Name**: `tower-token-quota` *(verified available on crates.io)*  
> **MSRV & Edition**: Rust 1.85+ (Edition 2024 / 2021 compatible)  
> **Target Ecosystem**: `tower 0.5` · `http 1.x` · `http-body 1.1` · `axum 0.8` · `tonic 0.12+` · `redis 0.28` · `tokio 1.x`  
> **Core Mission**: Production-grade, zero-leak **Progressive Streaming Token & Micro-Dollar Quota Enforcement + Billing Metering** for Rust AI services — with a framework-agnostic core (`QuotaEngine`) reusable inside **Cloudflare Pingora**.

---

## Table of Contents

1. [Problem Statement & Threat Model](#1-problem-statement--threat-model)
2. [End-to-End Request & Lease State Machines](#2-end-to-end-request--lease-state-machines)
3. [Core Types, Units & Exact Accounting Math (`src/units.rs`, `src/policy.rs`)](#3-core-types-units--exact-accounting-math)
4. [Lease Lifecycle & Drop-Safe Settlement (`src/lease.rs`, `src/store/mod.rs`)](#4-lease-lifecycle--drop-safe-settlement)
5. [Provider Wire Formats, Double-Billing Traps & Split-Chunk SSE Parser (`src/parser/`)](#5-provider-wire-formats-double-billing-traps--split-chunk-sse-parser)
6. [`MeteredBody<B>` & Proactive 75% Lookahead Tranche Top-Up (`src/body.rs`)](#6-meteredbodyb--proactive-75-lookahead-tranche-top-up)
7. [Storage Backends: `MemoryStore`, `RedisStore` (Lua + Cluster Slots), `HybridStore` (`src/store/`)](#7-storage-backends-memorystore-redisstore-lua--cluster-slots-hybridstore)
8. [Tower / Axum Middleware, OOM Guards & `poll_ready` Safety (`src/tower/`)](#8-tower--axum-middleware-oom-guards--poll_ready-safety)
9. [Observability, Billing Ledger Hook & OpenTelemetry (`src/observer.rs`)](#9-observability-billing-ledger-hook--opentelemetry)
10. [Complete `Cargo.toml`, Phase-by-Phase Build Order & Test Matrix](#10-complete-cargotoml-phase-by-phase-build-order--test-matrix)

---

## 1. Problem Statement & Threat Model

Every existing Rust rate limiter (`tower_governor`, `tower-rate-limiter`, `quota`) models traffic as **`1 HTTP Request = 1 Fixed Cost`**. For LLM and agentic endpoints (`/v1/chat/completions`, `/v1/messages`, `/v1/responses`, MCP over SSE), single-phase request counting fails under five distinct production conditions:

| Failure Mode | What Happens in Naive Middleware | How `tower-token-quota` Solves It |
|---|---|---|
| **1. 18,000x Request Cost Variance** | 40-token prompt ($0.0001) and 120k-token prompt ($1.80) count equally. | Costs are metered in integer **`QuotaUnits(u64)`** (weighted tokens or **nano/micro-USD**) across 5 token buckets. |
| **2. Post-Hoc Concurrent Burst Race** | 50 parallel SSE agent calls all pass `balance > 0` before stream #1 ends -> **5x–10x budget overrun**. | **Pre-Flight Atomic Reserve**: deducts `input_est + initial_tranche` *before* calling upstream. |
| **3. 128k `max_tokens` False-`429` Starvation** | Omitted `max_tokens` defaults to 128k; reserving 128k up front rejects valid concurrent `"Hi"` prompts. | **Progressive Tranche Leasing**: locks small tranches (e.g., `1,024` output tokens) and tops up proactively at **75%** utilization. |
| **4. Missing-`usage` / Disconnect Zero-Cost Exploit** | OpenAI omits `"usage"` unless `stream_options.include_usage = true`; disconnecting at token 3,900/4,000 skips the final `"usage"` frame -> **refunds to `0` (free LLM exploit!)**. | **Auto-injects `include_usage: true`** + maintains an **always-on UTF-8 live delta counter** so missing `"usage"` or mid-stream aborts still bill accurately. |
| **5. Client-Abort Permanent Lease Leak** | Client closes TCP socket mid-stream; future is cancelled and reserved balance stays locked forever. | **`LeaseGuard` `Drop` State Machine**: sync atomic settlement in `MemoryStore`/`HybridStore`, or coalesced pipelined batch flush + server TTL in `RedisStore`. |

---

## 2. End-to-End Request & Lease State Machines

### 2.1 Lease Lifecycle State Diagram

```mermaid
stateDiagram-v2
    [*] --> Reserved: "store.reserve(scopes, input_est + tranche_1)"
    Reserved --> RefundedFull: "Upstream 4xx/5xx OR Future cancelled pre-headers (actual = 0)"
    Reserved --> Streaming: "Upstream 200 OK -> moved into MeteredBody<B>"
    Streaming --> Streaming: "75% tranche used -> proactive top_up(tranche_k)"
    Streaming --> CutOff: "Top-up rejected -> MidStreamAction (SSE error frame / abort)"
    Streaming --> SettledAuthoritative: "EOF after provider usage frame -> settle(exact_cost)"
    Streaming --> SettledLiveEstimate: "EOF or Drop without usage frame -> settle(input_est + live_delta)"
    CutOff --> [*]
    RefundedFull --> [*]
    SettledAuthoritative --> [*]
    SettledLiveEstimate --> [*]
```

### 2.2 Dual Request-Inspection Pipeline

```mermaid
flowchart TD
    Req["Incoming http::Request<ReqBody>"] --> ExtractKey["ScopeExtractor::extract(&req.parts)"]
    ExtractKey -->|Missing Auth/Key| Reject401["401/400 Custom Rejection"]
    ExtractKey -->|Scopes Resolved| ModeCheck{"Layer Mode?"}

    ModeCheck -->|"TokenQuotaLayer (Zero-Buffer)"| FastEst["Read x-model / Content-Length / Extensions (0 body alloc)"]
    ModeCheck -->|"JsonQuotaLayer (Bounded JSON)"| SizeCheck{"Content-Length or Stream > max_body_bytes?"}

    SizeCheck -->|Yes| Reject413["413 Payload Too Large (OOM prevented)"]
    SizeCheck -->|No| ParseJson["Extract model, max_tokens, stream; inject include_usage=true"]

    FastEst --> Reserve["PolicyResolver -> QuotaStore::reserve()"]
    ParseJson --> Reserve

    Reserve -->|Insufficient Quota| Reject429["429 Too Many Requests + Retry-After + RateLimit-*"]
    Reserve -->|Granted LeaseGuard| CallInner["poll_ready-safe inner.call(req)"]
    CallInner --> WrapBody["Wrap 2xx body in MeteredBody<ResBody>"]
```

---

## 3. Core Types, Units & Exact Accounting Math

### 3.1 `src/units.rs` — Zero-Float Financial & Token Primitives

> [!IMPORTANT]
> **Never use `f64` for balances or reservations.** IEEE-754 float drift (`0.1 + 0.2 != 0.3`) corrupts multi-step reserve/refund invariants. All balances use `QuotaUnits(u64)`. For currency, `1 USD = 1_000_000_000` **nano-dollars (`NanoUsd`)** — exact down to **$0.01 per 1M tokens** (e.g., $0.15 / 1M input tokens = `150` nano-USD per token, zero rounding error on a 1-token delta!).

```rust
use std::ops::{Add, AddAssign, Sub, SubAssign};

/// Fundamental atomic accounting unit (either weighted tokens or NanoUsd).
/// Using NanoUsd (1 USD = 1_000_000_000 units):
/// - u64::MAX = ~18.44 billion USD capacity per tenant ledger (zero overflow risk).
/// - $0.075 / 1M cached tokens = exact 75 NanoUsd / token (zero sub-token rounding loss!).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct QuotaUnits(pub u64);

impl QuotaUnits {
    pub const ZERO: Self = Self(0);
    pub const NANO_PER_USD: u64 = 1_000_000_000;
    pub const NANO_PER_CENT: u64 = 10_000_000;

    #[inline]
    pub const fn from_tokens(tokens: u64) -> Self {
        Self(tokens)
    }

    #[inline]
    pub const fn from_usd_cents(cents: u64) -> Self {
        Self(cents.saturating_mul(Self::NANO_PER_CENT))
    }

    #[inline]
    pub const fn from_micro_usd(micros: u64) -> Self {
        Self(micros.saturating_mul(1_000))
    }

    #[inline]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }

    #[inline]
    pub const fn saturating_sub(self, rhs: Self) -> Self {
        Self(self.0.saturating_sub(rhs.0))
    }
}

/// Normalized 5-bucket usage normalized across OpenAI, Anthropic, Gemini, and vLLM.
/// INVARIANT: `uncached_input_tokens` MUST exclude `cache_read_tokens` and `cache_write_tokens`,
/// and `output_tokens` MUST exclude `reasoning_tokens` (each bucket is mutually exclusive!).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TokenUsage {
    pub uncached_input_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
}

impl TokenUsage {
    #[inline]
    pub const fn total_billed_output(&self) -> u64 {
        self.output_tokens.saturating_add(self.reasoning_tokens)
    }
}

/// Per-token rates in QuotaUnits (e.g., NanoUsd per single token).
/// Example: $3.00 / 1M input = 3_000 NanoUsd/token; $15.00 / 1M output = 15_000 NanoUsd/token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelPricing {
    pub input_per_token: u64,
    pub cache_read_per_token: u64,
    pub cache_write_per_token: u64,
    pub output_per_token: u64,
    pub reasoning_per_token: u64,
}

impl ModelPricing {
    /// Pure 1:1 raw token counting (1 token = 1 QuotaUnit regardless of bucket).
    pub const RAW_TOKENS: Self = Self {
        input_per_token: 1,
        cache_read_per_token: 1,
        cache_write_per_token: 1,
        output_per_token: 1,
        reasoning_per_token: 1,
    };

    /// Construct exact NanoUsd per-token rates from standard "$ per 1M tokens" price-sheet numbers.
    /// e.g., `from_usd_per_mtok(3.0, 0.30, 3.75, 15.0, 15.0)`
    pub fn from_usd_per_mtok(
        input: f64,
        cache_read: f64,
        cache_write: f64,
        output: f64,
        reasoning: f64,
    ) -> Self {
        // 1 USD / 1_000_000 tokens = 1_000 NanoUsd / token
        let conv = |v: f64| (v.max(0.0) * 1_000.0).round() as u64;
        Self {
            input_per_token: conv(input),
            cache_read_per_token: conv(cache_read),
            cache_write_per_token: conv(cache_write),
            output_per_token: conv(output),
            reasoning_per_token: conv(reasoning),
        }
    }

    #[inline]
    pub fn cost_of(&self, u: &TokenUsage) -> QuotaUnits {
        let total = (u.uncached_input_tokens as u128 * self.input_per_token as u128)
            + (u.cache_read_tokens as u128 * self.cache_read_per_token as u128)
            + (u.cache_write_tokens as u128 * self.cache_write_per_token as u128)
            + (u.output_tokens as u128 * self.output_per_token as u128)
            + (u.reasoning_tokens as u128 * self.reasoning_per_token as u128);
        QuotaUnits(total.min(u64::MAX as u128) as u64)
    }
}
```

### 3.2 `src/policy.rs` — Refilling Rate Buckets vs. Depleting Budget Ledgers

Rate limits (velocity) and spend budgets (cumulative burn) obey **different mathematical laws**:

1. **Continuous Nanosecond Lazy Token Bucket (`RateLimitSpec`)** — *Handles variable out-of-order refunds cleanly!*
   * Why not classic TAT-based GCRA? In classic GCRA, out-of-order partial refunds across variable-size concurrent streams cause subtle TAT clamping anomalies. A **Lazy Nanosecond Token Bucket** uses identical `O(1)` memory (`available_units: u64`, `last_refill_ns: u64`) and handles out-of-order refunds trivially:
   $$
   \text{refilled} = \min\!\left(\text{burst}, \; \text{available} + \left\lfloor \frac{\Delta t_{\text{ns}} \times \text{refill\_per\_sec}}{10^9} \right\rfloor\right)
   $$
   * Intermediate multiplication is computed in **`u128`**, making overflow mathematically impossible even after **100+ years** of idle time (`3.15e18 * 1e18 < u128::MAX`).
   * Exact retry-after on rejection:
   $$
   \Delta t_{\text{retry\_ms}} = \left\lceil \frac{(\text{needed} - \text{refilled}) \times 1000}{\text{refill\_per\_sec}} \right\rceil
   $$

2. **Depleting Ledger (`BudgetLedgerSpec`)** — *Never refills continuously!*
   * `BudgetPeriod::PrepaidWallet`: Non-resetting balance (`remaining: u64`); topped up externally via `store.credit(&scope, amount).await`. When `0`, returns `429` with `Retry-After: None` (or custom billing top-up error code).
   * `BudgetPeriod::FixedWindow { duration: Duration }`: Tumbling window indexed by `window_id = unix_epoch_ms / duration_ms`. When `current_window_id > stored_window_id`, `spent` resets atomically to `0` with zero cron jobs.

```rust
use std::sync::Arc;
use std::time::Duration;
use crate::units::QuotaUnits;

/// Hierarchical scope key with optional root hash-tag for Redis Cluster co-location.
/// Example: `ScopeKey::tenant_scoped("org_acme", "user_42")` -> Redis tag `{org_acme}`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScopeKey {
    /// Shared cluster hash-tag (e.g., "org_acme") so Org + User keys hash to the SAME Redis Cluster slot!
    pub cluster_tag: Arc<str>,
    /// Specific entity within that tag (e.g., "org" or "user:42").
    pub sub_key: Arc<str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitSpec {
    pub burst_capacity: QuotaUnits,
    pub refill_per_sec: QuotaUnits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetPeriod {
    PrepaidWallet,
    FixedWindow { window: Duration },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetLedgerSpec {
    pub limit: QuotaUnits,
    pub period: BudgetPeriod,
}

#[derive(Debug, Clone)]
pub struct QuotaPolicy {
    /// Optional short-window burst / TPM protection.
    pub rate: Option<RateLimitSpec>,
    /// Optional hard daily/monthly/prepaid spend cap.
    pub budget: Option<BudgetLedgerSpec>,
    /// Progressive streaming output tranche size (in output tokens, e.g., 1_024).
    pub output_tranche_tokens: u64,
    /// Redis server-side failsafe TTL for active leases (e.g., 300s).
    pub lease_ttl: Duration,
}
```

---

## 4. Lease Lifecycle & Drop-Safe Settlement

### 4.1 `src/store/mod.rs` — Dual Sync Fast-Path + Async `QuotaStore` Trait

> [!TIP]
> **Critical Hot-Path Optimization**: `http_body::Body::poll_frame` and `Drop::drop` are **synchronous**. By adding `try_reserve_sync`, `try_top_up_sync`, and `try_settle_sync` onto `QuotaStore`, **`MemoryStore` and `HybridStore` (99% of calls) execute with ZERO `Box::pin` heap allocations and ZERO async state-machine suspensions!** Only pure network-bound `RedisStore` returns `None` from `try_*_sync` and falls back to the async methods.

```rust
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use crate::policy::{QuotaPolicy, ScopeKey};
use crate::units::QuotaUnits;
use crate::error::QuotaError;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LeaseId(pub u128); // Fast atomic counter + random node prefix (no syscall per req!)

#[derive(Debug, Clone)]
pub struct ScopedPolicy {
    pub scope: ScopeKey,
    pub policy: QuotaPolicy,
}

#[derive(Debug, Clone)]
pub struct Grant {
    pub lease_id: LeaseId,
    pub reserved: QuotaUnits,
    pub min_remaining: QuotaUnits,
    pub limit: QuotaUnits,
    pub reset_after: Option<Duration>,
}

#[derive(Debug, Clone)]
pub struct Rejection {
    pub exhausted_scope: ScopeKey,
    pub remaining: QuotaUnits,
    pub limit: QuotaUnits,
    pub retry_after: Option<Duration>,
}

pub trait QuotaStore: Send + Sync + 'static {
    /// Zero-allocation synchronous fast path (used by MemoryStore & HybridStore L1 hits).
    fn try_reserve_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
    ) -> Option<Result<Grant, Rejection>> {
        let _ = (lease_id, scopes, amount);
        None
    }

    /// Synchronous mid-stream tranche top-up inside `Body::poll_frame`.
    fn try_top_up_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        extra: QuotaUnits,
    ) -> Option<Result<QuotaUnits, Rejection>> {
        let _ = (lease_id, scopes, extra);
        None
    }

    /// Synchronous non-blocking settlement (used inside both EOF and `Drop::drop`!).
    /// For RedisStore, this pushes into the lock-free coalescing queue and returns `true`.
    fn settle_nonblocking(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopeKey],
        total_reserved: QuotaUnits,
        actual_used: QuotaUnits,
    );

    /// Async reserve fallback (used by RedisStore or HybridStore L2 refill).
    fn reserve_async<'a>(
        &'a self,
        lease_id: LeaseId,
        scopes: &'a [ScopedPolicy],
        amount: QuotaUnits,
    ) -> BoxFuture<'a, Result<Result<Grant, Rejection>, QuotaError>>;

    /// Async mid-stream top-up fallback (owned args so `MeteredBody` can store `'static` future).
    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>>;

    /// Drain all queued async settlements before pod SIGTERM shutdown.
    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>>;
}
```

### 4.2 `src/lease.rs` — Cancellation-Safe `LeaseGuard`

```rust
use std::sync::Arc;
use crate::policy::{ScopeKey, ScopedPolicy};
use crate::store::{LeaseId, QuotaStore};
use crate::units::{QuotaUnits, TokenUsage};
use crate::observer::{QuotaObserver, SettleEvent, TerminationReason};

pub struct LeaseGuard {
    lease_id: LeaseId,
    store: Arc<dyn QuotaStore>,
    observer: Option<Arc<dyn QuotaObserver>>,
    scopes: Arc<[ScopedPolicy]>,
    scope_keys: Arc<[ScopeKey]>,
    total_reserved: QuotaUnits,
    /// Accumulated cost observed so far (pre_flight_input_cost + live_streamed_cost).
    fallback_cost_so_far: QuotaUnits,
    settled: bool,
}

impl LeaseGuard {
    #[inline]
    pub fn record_top_up(&mut self, extra: QuotaUnits) {
        self.total_reserved = self.total_reserved.saturating_add(extra);
    }

    #[inline]
    pub fn update_live_fallback_cost(&mut self, cost: QuotaUnits) {
        self.fallback_cost_so_far = cost;
    }

    /// Explicit settlement on normal stream completion, cutoff, or upstream 4xx/5xx error.
    pub fn settle_exact(
        mut self,
        actual_cost: QuotaUnits,
        usage: TokenUsage,
        reason: TerminationReason,
    ) {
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
            // Client disconnected or Future was aborted!
            // If aborted BEFORE headers (fallback_cost_so_far == 0) -> refunds 100%.
            // If aborted MID-STREAM -> bills `fallback_cost_so_far` and refunds unused remainder!
            self.settled = true;
            self.store.settle_nonblocking(
                self.lease_id,
                &self.scope_keys,
                self.total_reserved,
                self.fallback_cost_so_far,
            );
            if let Some(obs) = &self.observer {
                obs.on_settle(&SettleEvent {
                    lease_id: self.lease_id,
                    scopes: &self.scope_keys,
                    reserved: self.total_reserved,
                    actual_cost: self.fallback_cost_so_far,
                    usage: TokenUsage::default(),
                    reason: TerminationReason::ClientCancelled,
                });
            }
        }
    }
}
```

---

## 5. Provider Wire Formats, Double-Billing Traps & Split-Chunk SSE Parser

### 5.1 Critical Provider Double-Billing Traps (Solved in `src/parser/`)

> [!CAUTION]
> **OpenAI vs. Anthropic `input_tokens` Semantics Are Opposite!**
> Getting this wrong silently overcharges OpenAI/Gemini users by **100%** on every cached token:

| Provider & Endpoint | Raw Wire Fields | Exact Normalization Into Disjoint `TokenUsage` |
|---|---|---|
| **OpenAI Chat Completions** (`/v1/chat/completions`) | `usage.prompt_tokens`, `usage.prompt_tokens_details.cached_tokens`, `usage.completion_tokens`, `usage.completion_tokens_details.reasoning_tokens` | `uncached_input = prompt_tokens.saturating_sub(cached_tokens)`<br>`cache_read = cached_tokens`<br>`output = completion_tokens.saturating_sub(reasoning_tokens)`<br>`reasoning = reasoning_tokens` |
| **OpenAI Responses API** (`/v1/responses`) | `response.usage.{input_tokens, input_tokens_details.cached_tokens, output_tokens, output_tokens_details.reasoning_tokens}` | `uncached_input = input_tokens.saturating_sub(cached_tokens)`<br>`output = output_tokens.saturating_sub(reasoning_tokens)` |
| **Anthropic Messages API** (`/v1/messages`) | `message_start` -> `message.usage.{input_tokens, cache_creation_input_tokens, cache_read_input_tokens}`;<br>`message_delta` -> `usage.output_tokens` | `uncached_input = input_tokens` *(already excludes cache!)*<br>`cache_write = cache_creation_input_tokens`<br>`cache_read = cache_read_input_tokens`<br>`output = latest_message_delta.output_tokens` |
| **Google Gemini** (`streamGenerateContent`) | `usageMetadata.{promptTokenCount, cachedContentTokenCount, candidatesTokenCount, thoughtsTokenCount}` | `uncached_input = promptTokenCount.saturating_sub(cachedContentTokenCount)`<br>`cache_read = cachedContentTokenCount`<br>`output = candidatesTokenCount`<br>`reasoning = thoughtsTokenCount` |

### 5.2 Zero-Copy Split-Chunk SSE Line Scanner (`src/parser/mod.rs`)

TCP chunks do **not** align with SSE `\n\n` boundaries: a 60-byte `data: {"usage":...}\n` frame can arrive split mid-UTF8 across 3 separate `Poll::Ready(Some(Ok(Frame::data(bytes))))` calls.

1. **`SseLineAccumulator` (64 KiB max line cap against memory DoS)**:
   * Uses `memchr::memchr(b'\n', slice)` directly on incoming `Bytes`:
     * **Fast path (complete line inside current `Bytes` chunk & scratch buffer empty)**: Zero copy! Inspects `&chunk[line_start..newline_idx]` in place without touching `Vec<u8>`.
     * **Split-line path (trailing bytes after last `\n`)**: Appends only the incomplete tail (`typically < 120 bytes`) into `line_buf: Vec<u8>` (capped at `65,536` bytes; oversized non-newline binary lines skip JSON parse and fall back to byte-ratio estimation).
2. **Two-Pass Fast Filtering on Every `data: ` Line**:
   * **Pass 1 (Always-On Live Delta Counter)**: Counts non-whitespace payload bytes inside `"content":"..."` / `"text":"..."` / `"arguments":"..."` / `"reasoning_content":"..."` (`live_payload_bytes += delta_len; live_est_output_tokens = (live_payload_bytes + 3) / 4`), so mid-stream aborts and missing-`usage` streams are **never** free.
   * **Pass 2 (Fast `memmem` Marker Check Before `serde_json`)**: Only runs `serde_json::from_slice::<MinimalUsageEnvelope>` if `memchr::memmem::find(line, b"\"usage")` is `Some(_)`! **99% of token delta frames perform zero JSON deserialization.**

---

## 6. `MeteredBody<B>` & Proactive 75% Lookahead Tranche Top-Up

### 6.1 Solving `async` Top-Ups Inside Synchronous `http_body::Body::poll_frame`

`http_body::Body::poll_frame` is synchronous (`fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>)`). Waiting until 100% of a tranche is exhausted to issue a Redis RPC would introduce a ~0.5ms micro-pause every 1,024 tokens.

**Our Design**:
1. On `MemoryStore` and `HybridStore` (L1 cache hit), `store.try_top_up_sync(...)` completes **synchronously in `<300ns` right inside `poll_frame`** — zero `Future` created, zero stutter!
2. On pure `RedisStore` (`try_top_up_sync` returns `None`), when `live_output_tokens >= paid_output_tokens * 3 / 4` (**75% watermark**) and `in_flight_top_up.is_none()`:
   * `MeteredBody` spawns/stores `in_flight_top_up = Some(store.top_up_async(...))` and polls it once immediately with `cx` — **while continuing to forward the remaining 25% of already-paid frames without pausing!**
   * Only if output reaches **100%** of `paid_output_tokens` *before* `in_flight_top_up` resolves does `MeteredBody` park on `in_flight_top_up.as_mut().poll(cx)` (`Poll::Pending`) before pulling the next upstream frame.

```rust
use bytes::Bytes;
use http_body::{Body, Frame};
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

#[derive(Debug, Clone)]
pub enum MidStreamAction {
    /// Emit a valid final SSE error frame before closing cleanly (best client SDK UX).
    InjectSseErrorAndClose,
    /// Allow current stream to finish up to `max_overdraft`, debiting negative balance for next request.
    AllowFinishWithOverdraft { max_overdraft: crate::units::QuotaUnits },
    /// Immediately return a body stream error.
    AbortStream,
}

pin_project! {
    pub struct MeteredBody<B> {
        #[pin]
        inner: B,
        lease: Option<crate::lease::LeaseGuard>,
        parser: Box<dyn crate::parser::UsageParser>,
        pricing: crate::units::ModelPricing,
        pre_flight_input_tokens: u64,
        paid_output_tokens: u64,
        tranche_tokens: u64,
        in_flight_top_up: Option<crate::store::BoxFuture<'static, Result<Result<crate::units::QuotaUnits, crate::store::Rejection>, crate::error::QuotaError>>>,
        mid_stream_action: MidStreamAction,
        pending_cutoff_frame: Option<Bytes>,
        terminated_by_cutoff: bool,
    }
}
```

---

## 7. Storage Backends: `MemoryStore`, `RedisStore` (Lua + Cluster Slots), `HybridStore`

### 7.1 `MemoryStore` (`src/store/memory.rs`) — `<500ns` Sharded Single-Node Engine
* Backed by 64 cache-line-padded shards (`DashMap<ScopeKey, ScopeState, ahash::RandomState>` or striped `parking_lot::Mutex<ScopeState>`).
* **Multi-Scope Deadlock Prevention**: When reserving across multiple scopes (`[User, Org, Global]`), scopes are sorted deterministically in canonical order before acquiring shard locks — guaranteeing **zero lock-order deadlocks** and strict all-or-nothing atomicity.
* Maintains an active lease map (`LeaseId -> QuotaUnits`) so `settle_nonblocking` is **idempotent** even if called twice.

### 7.2 `RedisStore` (`src/store/redis.rs`) — Redis/Valkey Cluster Safe Lua + Batch Coalescer

#### Solving Multi-Scope `CROSSSLOT` on Redis Cluster
In a 16-node Redis Cluster, touching keys on different hash slots inside one Lua `EVALSHA` fails with `CROSSSLOT`.
* **Co-Located Tenant Hierarchy (1 Round-Trip Atomic Lua)**: Both `Org("acme")` and `User("acme", "u_42")` share `cluster_tag = "acme"`:
  * Keys: `quota:{acme}:org:state`, `quota:{acme}:user:u_42:state`, `quota:{acme}:leases`, `quota:{acme}:exp`.
  * All 4 keys hash to `{acme}` -> **100% single-`EVALSHA` atomic reservation across Org + User on any Redis Cluster!**
* **Cross-Tag Scopes (e.g., Global Model Pool + Org)**: `RedisStore` groups scopes by `cluster_tag`. If `groups.len() == 1`, executes 1 `EVALSHA`; if `groups.len() > 1`, executes sequential saga reserve with automatic rollback on partial rejection.

#### Reference `RESERVE_LUA` Script (Server-`TIME` Clock, Reaper + Lazy Bucket + Fixed-Window/Wallet Ledger)

```lua
-- KEYS[1] = quota:{tag}:leases (HASH: lease_id -> reserved_units)
-- KEYS[2] = quota:{tag}:exp    (ZSET: score=expire_ms, member=lease_id)
-- KEYS[3..2+N] = quota:{tag}:<sub_key>:state (HASH per scope in this cluster_tag)
-- ARGV[1] = lease_id
-- ARGV[2] = reserve_units
-- ARGV[3] = ttl_ms
-- ARGV[4..3+N*5] = per-scope config tuple: (has_rate, burst, refill_per_sec, budget_mode, budget_limit, window_ms)

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local lease_id = ARGV[1]
local amount = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])

-- 1. Reap up to 32 expired crashed-pod leases so leaked reservations self-heal
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now_ms, 'LIMIT', 0, 32)
for _, exp_id in ipairs(expired) do
    local leaked = tonumber(redis.call('HGET', KEYS[1], exp_id) or '0')
    redis.call('HDEL', KEYS[1], exp_id)
    redis.call('ZREM', KEYS[2], exp_id)
    -- Refund leaked reservation back to all scopes tracked for this tag
    if leaked > 0 then
        for i = 3, #KEYS do
            local b_rem = redis.call('HGET', KEYS[i], 'b_rem')
            if b_rem then
                local b_lim = tonumber(redis.call('HGET', KEYS[i], 'b_lim') or b_rem)
                redis.call('HSET', KEYS[i], 'b_rem', math.min(b_lim, tonumber(b_rem) + leaked))
            end
        end
    end
end

-- 2. Pass 1: Validate all scopes (all-or-nothing check BEFORE mutating any scope!)
-- (Computes lazy token-bucket refill + tumbling window reset / prepaid wallet balance)
-- Returns {0, failed_scope_idx, remaining, limit, retry_after_ms} if any scope lacks `amount`.
-- 3. Pass 2: Commit deductions across all scopes + record active lease in KEYS[1] and KEYS[2].
```

#### Disconnect-Storm-Proof `SettlementWorker`
* Instead of a small bounded `mpsc::try_send` that drops refunds if 10,000 sockets disconnect simultaneously when an ingress load balancer blips:
  1. `settle_nonblocking` pushes a 48-byte `SettleRecord` into a lock-free **`crossbeam_queue::SegQueue`** (capped at e.g. `262,144` entries ≈ 12 MB max RAM) and notifies a `tokio::sync::Notify`.
  2. A background `SettlementWorker` wakes immediately, drains up to `256` records per tick, groups by `cluster_tag`, and executes **one pipelined batch `SETTLE_BATCH_LUA` call**!
  3. `RedisStore::flush().await` drains the queue completely on graceful `SIGTERM` shutdown.

### 7.3 `HybridStore` (`src/store/hybrid.rs`) — 50,000+ RPS Multi-Pod Scaling
* Each pod dynamically leases a block of quota (e.g., `max(tranche * 8, 5% of remaining)`) from `RedisStore` into a local `MemoryStore` shard with a short `1s–2s` local refresh cadence.
* **99% of requests hit `<300ns` local RAM (`0` network calls)** while bounding cluster-wide overshoot across $P$ pods to $P \times \text{block\_size}$.

---

## 8. Tower / Axum Middleware, OOM Guards & `poll_ready` Safety

### 8.1 Two Ergonomic Layers (`src/tower/mod.rs`)

1. **`TokenQuotaLayer` (Zero-Buffer Stream-Through)**:
   * Generic over **any** `ReqBody` and `ResBody: http_body::Body<Data = Bytes>` (works with `Axum`, raw `Hyper`, and `Tonic` gRPC streaming!).
   * Pre-flight estimator inspects `&http::request::Parts` (headers like `x-model`, `content-length`, or typed `Extensions` inserted by an earlier auth middleware).
2. **`JsonQuotaLayer` (Bounded Pre-Flight JSON Inspector for OpenAI/Anthropic Proxies)**:
   * Enforces `max_request_bytes` (default `2 MiB`): checks `Content-Length` header up front *and* counts streaming chunks via `http_body_util::Limited`, returning **`413 Payload Too Large`** immediately if exceeded (zero OOM DoS vector).
   * Parses minimal fields (`model`, `max_tokens` / `max_completion_tokens`, `stream`) using zero-alloc `serde` borrowing (`&str`), estimates input tokens from payload byte length (or `tiktoken` feature), and rewrites `"stream_options":{"include_usage":true}` when `enforce_include_usage` is enabled on OpenAI streaming routes.

### 8.2 Strict Tower `poll_ready` Contract & Zero-Box Hot Path
* In `Service::call(&mut self, req)`:
  1. First calls `store.try_reserve_sync(...)`!
     * **Hit (`MemoryStore` / `HybridStore`)**: Calls `self.inner.call(req)` *synchronously right inside `call()`* (since `poll_ready` already succeeded on `self.inner`!) and returns an **unboxed `#[pin_project] enum QuotaFuture::SyncInFlight { inner_fut, lease_guard }`** — **ZERO `Box::pin`, ZERO `inner.clone()` readiness overhead!**
     * **Miss (`RedisStore` async path)**: Performs Tower's required readiness swap (`let clone = self.inner.clone(); let inner = std::mem::replace(&mut self.inner, clone);`) and transitions into `QuotaFuture::AsyncReserve { box_fut }` which awaits `reserve_async` and then `tower::ServiceExt::oneshot(inner, req)`.

### 8.3 `Content-Encoding` Guard & Standard HTTP Quota Headers
* **Compression Guard**: By default on `JsonQuotaLayer` / SSE routes, strips `Accept-Encoding` toward the upstream LLM (or if `response.headers().get(CONTENT_ENCODING)` is non-identity, disables JSON `"usage"` marker reliance, logs a structured `tracing::warn!` once, and settles safely via byte-ratio fallback).
* **Standard Headers on Both `200` and `429`**:
  * `Retry-After: <seconds>` *(on `429` when rate/window resets; omitted on depleted `PrepaidWallet`)*
  * `X-Quota-Limit`, `X-Quota-Remaining`, `X-Quota-Reset` (plus optional IETF draft `RateLimit-Limit` / `RateLimit-Remaining` / `RateLimit-Reset`).

---

## 9. Observability, Billing Ledger Hook & OpenTelemetry (`src/observer.rs`)

Because `tower-token-quota` already parses every provider's 5-bucket `TokenUsage` and handles client-disconnect partial billing, it serves as the **single source of truth for downstream usage billing** (Stripe Meters, Postgres, ClickHouse, Kafka):

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminationReason {
    /// Upstream finished normally and emitted an authoritative provider usage block.
    CompletedAuthoritative,
    /// Upstream finished 200 OK without a usage block; settled via live UTF-8 delta counter.
    CompletedEstimated,
    /// Client disconnected or cancelled future mid-stream; settled partial live usage.
    ClientCancelled,
    /// Stream exceeded hard quota during progressive top-up and was cut off.
    QuotaCutOff,
    /// Upstream returned 4xx/5xx error; 100% of reservation refunded.
    UpstreamError { status: u16 },
}

pub trait QuotaObserver: Send + Sync + 'static {
    /// Must be non-blocking (e.g., emit metrics or push to an async billing channel).
    fn on_settle(&self, event: &SettleEvent<'_>);
    fn on_reject(&self, scopes: &[crate::policy::ScopeKey], rejection: &crate::store::Rejection) {
        let _ = (scopes, rejection);
    }
}
```

When compiled with `--features metrics`, a built-in `MetricsObserver` records OpenTelemetry `gen_ai`-aligned metrics (`gen_ai.client.token.usage`, `token_quota.reserved`, `token_quota.refunded`, `token_quota.rejections`, `token_quota.cutoff_streams`).

---

## 10. Complete `Cargo.toml`, Phase-by-Phase Build Order & Test Matrix

### 10.1 Reference `Cargo.toml`

```toml
[package]
name = "tower-token-quota"
version = "0.1.0"
edition = "2021"
rust-version = "1.80"
license = "MIT OR Apache-2.0"
description = "Cancellation-safe, two-phase streaming LLM token and micro-dollar quota middleware for Tower, Axum, Hyper, and Tonic."
keywords = ["tower", "axum", "rate-limit", "llm", "quota"]
categories = ["network-programming", "web-programming", "asynchronous"]

[features]
default = ["memory", "sse", "json"]
memory = ["dep:dashmap", "dep:ahash", "dep:parking_lot"]
sse = ["dep:memchr", "dep:serde", "dep:serde_json"]
json = ["sse", "dep:http-body-util"]
redis = ["dep:redis", "dep:crossbeam-queue", "dep:tokio"]
hybrid = ["memory", "redis"]
tiktoken = ["dep:tiktoken-rs"]
metrics = ["dep:metrics"]

[dependencies]
bytes = "1.7"
http = "1.1"
http-body = "1.0"
pin-project-lite = "0.2"
tower-layer = "0.3"
tower-service = "0.3"
tracing = "0.1"

# Optional feature-gated dependencies
ahash = { version = "0.8", optional = true }
crossbeam-queue = { version = "0.3", optional = true }
dashmap = { version = "6.1", optional = true }
http-body-util = { version = "0.1", optional = true }
memchr = { version = "2.7", optional = true }
metrics = { version = "0.24", optional = true }
parking_lot = { version = "0.12", optional = true }
redis = { version = "0.28", features = ["tokio-comp", "connection-manager", "script"], optional = true }
serde = { version = "1.0", features = ["derive"], optional = true }
serde_json = { version = "1.0", optional = true }
tiktoken-rs = { version = "0.7", optional = true }
tokio = { version = "1.40", features = ["sync", "time", "rt"], optional = true }

[dev-dependencies]
axum = "0.8"
criterion = { version = "0.5", features = ["async_tokio"] }
futures-util = "0.3"
proptest = "1.5"
tokio = { version = "1.40", features = ["full", "test-util"] }
tower = { version = "0.5", features = ["util", "buffer", "limit"] }
```

### 10.2 5-Phase Implementation & Verification Matrix

| Phase | Files Built | Mandatory Automated Tests Before Advancing |
|---|---|---|
| **Phase 1: Core Accounting, Multi-Scope Policies & `MemoryStore`** | `src/units.rs`, `src/policy.rs`, `src/error.rs`, `src/observer.rs`, `src/lease.rs`, `src/store/{mod,memory}.rs` | • `u128` 100-year idle token-bucket overflow test (`proptest`)<br>• OpenAI vs. Anthropic `NanoUsd` exact cost tests (zero double-billing)<br>• 100-task `tokio::spawn` concurrent burst invariant (`total_spent <= limit`)<br>• Multi-scope (`User + Org`) deadlock & atomic rollback test<br>• `LeaseGuard::drop` sync refund test |
| **Phase 2: Split-Chunk SSE Parsers & `MeteredBody<B>`** | `src/parser/{mod,openai,anthropic,gemini,estimator}.rs`, `src/body.rs` | • `proptest` splitting real OpenAI/Anthropic/Gemini SSE payloads at **every single byte index** (`1`-byte chunks + random boundaries)<br>• Omitted `include_usage` exploit test (proves fallback bills live output, never `0`)<br>• Mid-stream client drop at token 500/4,000 (proves partial charge + unused refund)<br>• 75% proactive lookahead tranche top-up + `InjectSseErrorAndClose` cutoff frame test |
| **Phase 3: Tower & Axum Middleware** | `src/tower/{mod,key,response}.rs`, `examples/axum_openai_proxy.rs` | • Composition inside `tower::buffer::Buffer` + `ConcurrencyLimit` (proves zero `poll_ready` panics)<br>• `413 Payload Too Large` OOM guard test on >2 MiB body<br>• Upstream `502` / `400` full refund test<br>• `Content-Encoding: gzip` safe-fallback test |
| **Phase 4: Distributed `RedisStore` & `HybridStore`** | `src/store/{redis,hybrid}.rs` | • `{cluster_tag}` Redis Cluster single-slot key verification test<br>• Lua server-`TIME` crashed-pod TTL reaper self-healing test<br>• 10,000-socket disconnect storm batch coalescer + `flush().await` test<br>• `FailureMode::{FailOpen, FailClosed, FallbackLocal}` simulated outage tests |
| **Phase 5: Viral Burst-Leak Benchmark & `v0.1.0` Packaging** | `examples/burst_leak_demo.rs`, `benches/throughput_and_leak.rs`, `README.md` | • Reproducible CLI demo printing side-by-side table: **Naive Post-Hoc (~800% budget leak)** vs. **`tower-token-quota` (0% leak + 0% false-`429` starvation)**<br>• Criterion hot-path benchmark (`<500ns` single-node reserve + settle)<br>• `cargo test --all-features` & `cargo doc --no-deps` zero warnings |
