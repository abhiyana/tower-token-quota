//! Zero-float accounting units (`QuotaUnits`), 5-bucket `TokenUsage`, and `ModelPricing`.

use std::fmt;
use std::ops::{Add, AddAssign, Sub, SubAssign};

/// Fundamental atomic accounting unit (either weighted tokens or NanoUsd).
///
/// Using `NanoUsd` (`1 USD = 1_000_000_000` units):
/// - `u64::MAX` represents ~18.44 billion USD capacity per tenant ledger.
/// - `$0.075 / 1M` cached tokens equals an exact `75` NanoUsd per token with zero
///   sub-token rounding loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct QuotaUnits(pub u64);

impl QuotaUnits {
    /// Zero quota units.
    pub const ZERO: Self = Self(0);
    /// Number of NanoUsd units in 1 US dollar (`1_000_000_000`).
    pub const NANO_PER_USD: u64 = 1_000_000_000;
    /// Number of NanoUsd units in 1 US cent (`10_000_000`).
    pub const NANO_PER_CENT: u64 = 10_000_000;
    /// Number of NanoUsd units in 1 micro-dollar (`1_000`).
    pub const NANO_PER_MICRO: u64 = 1_000;

    /// Construct from raw token count (1 token = 1 unit).
    #[inline]
    pub const fn from_tokens(tokens: u64) -> Self {
        Self(tokens)
    }

    /// Construct from whole US dollars in NanoUsd.
    #[inline]
    pub const fn from_usd(dollars: u64) -> Self {
        Self(dollars.saturating_mul(Self::NANO_PER_USD))
    }

    /// Construct from US cents in NanoUsd.
    #[inline]
    pub const fn from_usd_cents(cents: u64) -> Self {
        Self(cents.saturating_mul(Self::NANO_PER_CENT))
    }

    /// Construct from micro-dollars (`$0.000001`) in NanoUsd.
    #[inline]
    pub const fn from_micro_usd(micros: u64) -> Self {
        Self(micros.saturating_mul(Self::NANO_PER_MICRO))
    }

    /// Construct directly from NanoUsd.
    #[inline]
    pub const fn from_nano_usd(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Return the raw underlying `u64` value.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Returns `true` if this value is zero.
    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Saturating addition.
    #[inline]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }

    /// Saturating subtraction.
    #[inline]
    pub const fn saturating_sub(self, rhs: Self) -> Self {
        Self(self.0.saturating_sub(rhs.0))
    }

    /// Checked addition.
    #[inline]
    pub const fn checked_add(self, rhs: Self) -> Option<Self> {
        match self.0.checked_add(rhs.0) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    /// Checked subtraction.
    #[inline]
    pub const fn checked_sub(self, rhs: Self) -> Option<Self> {
        match self.0.checked_sub(rhs.0) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl Add for QuotaUnits {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        self.saturating_add(rhs)
    }
}

impl AddAssign for QuotaUnits {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        self.0 = self.0.saturating_add(rhs.0);
    }
}

impl Sub for QuotaUnits {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        self.saturating_sub(rhs)
    }
}

impl SubAssign for QuotaUnits {
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        self.0 = self.0.saturating_sub(rhs.0);
    }
}

impl fmt::Display for QuotaUnits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Normalized 5-bucket token usage across OpenAI, Anthropic, Gemini, and vLLM.
///
/// # Disjointness Invariant
/// - `uncached_input_tokens` **excludes** `cache_read_tokens` and `cache_write_tokens`.
/// - `output_tokens` **excludes** `reasoning_tokens`.
///
/// Use [`TokenUsage::from_openai_raw`], [`TokenUsage::from_anthropic_raw`], or
/// [`TokenUsage::from_gemini_raw`] to normalize provider wire fields without
/// double-billing cached or reasoning tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TokenUsage {
    /// Non-cached input prompt tokens.
    pub uncached_input_tokens: u64,
    /// Input tokens served from prompt cache.
    pub cache_read_tokens: u64,
    /// Input tokens written into prompt cache (e.g., Anthropic `cache_creation_input_tokens`).
    pub cache_write_tokens: u64,
    /// Standard completion output tokens (excluding separate reasoning tokens).
    pub output_tokens: u64,
    /// Reasoning / thinking tokens (e.g., OpenAI `reasoning_tokens`, Gemini `thoughtsTokenCount`).
    pub reasoning_tokens: u64,
}

impl TokenUsage {
    /// Normalize OpenAI Chat Completions / Responses API usage fields into disjoint buckets.
    ///
    /// OpenAI's `prompt_tokens` includes `cached_tokens`, and `completion_tokens` includes
    /// `reasoning_tokens`. Both are subtracted to prevent double-billing.
    #[inline]
    pub const fn from_openai_raw(
        prompt_tokens: u64,
        cached_tokens: u64,
        completion_tokens: u64,
        reasoning_tokens: u64,
    ) -> Self {
        let effective_cached = if cached_tokens <= prompt_tokens {
            cached_tokens
        } else {
            prompt_tokens
        };
        let effective_reasoning = if reasoning_tokens <= completion_tokens {
            reasoning_tokens
        } else {
            completion_tokens
        };
        Self {
            uncached_input_tokens: prompt_tokens - effective_cached,
            cache_read_tokens: effective_cached,
            cache_write_tokens: 0,
            output_tokens: completion_tokens - effective_reasoning,
            reasoning_tokens: effective_reasoning,
        }
    }

    /// Normalize Anthropic Messages API usage fields into disjoint buckets.
    ///
    /// Anthropic's `input_tokens` already excludes `cache_read_input_tokens` and
    /// `cache_creation_input_tokens`.
    #[inline]
    pub const fn from_anthropic_raw(
        input_tokens: u64,
        cache_read_input_tokens: u64,
        cache_creation_input_tokens: u64,
        output_tokens: u64,
    ) -> Self {
        Self {
            uncached_input_tokens: input_tokens,
            cache_read_tokens: cache_read_input_tokens,
            cache_write_tokens: cache_creation_input_tokens,
            output_tokens,
            reasoning_tokens: 0,
        }
    }

    /// Normalize Google Gemini `usageMetadata` fields into disjoint buckets.
    ///
    /// Gemini's `promptTokenCount` includes `cachedContentTokenCount`, whereas
    /// `thoughtsTokenCount` is reported separately from `candidatesTokenCount`.
    #[inline]
    pub const fn from_gemini_raw(
        prompt_token_count: u64,
        cached_content_token_count: u64,
        candidates_token_count: u64,
        thoughts_token_count: u64,
    ) -> Self {
        let effective_cached = if cached_content_token_count <= prompt_token_count {
            cached_content_token_count
        } else {
            prompt_token_count
        };
        Self {
            uncached_input_tokens: prompt_token_count - effective_cached,
            cache_read_tokens: effective_cached,
            cache_write_tokens: 0,
            output_tokens: candidates_token_count,
            reasoning_tokens: thoughts_token_count,
        }
    }

    /// Total input tokens across uncached, cache-read, and cache-write buckets.
    #[inline]
    pub const fn total_input(&self) -> u64 {
        self.uncached_input_tokens
            .saturating_add(self.cache_read_tokens)
            .saturating_add(self.cache_write_tokens)
    }

    /// Total billed output tokens (standard output + reasoning).
    #[inline]
    pub const fn total_billed_output(&self) -> u64 {
        self.output_tokens.saturating_add(self.reasoning_tokens)
    }

    /// Total tokens across all 5 buckets.
    #[inline]
    pub const fn total_tokens(&self) -> u64 {
        self.total_input()
            .saturating_add(self.total_billed_output())
    }
}

/// Per-token rates expressed in [`QuotaUnits`] (e.g., NanoUsd per single token).
///
/// Example: `$3.00 / 1M` input = `3_000` NanoUsd/token; `$15.00 / 1M` output = `15_000` NanoUsd/token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelPricing {
    /// Rate per uncached input token.
    pub input_per_token: u64,
    /// Rate per prompt-cache read token.
    pub cache_read_per_token: u64,
    /// Rate per prompt-cache write token.
    pub cache_write_per_token: u64,
    /// Rate per standard output token.
    pub output_per_token: u64,
    /// Rate per reasoning/thinking token.
    pub reasoning_per_token: u64,
}

impl ModelPricing {
    /// Pure 1:1 raw token counting (1 token = 1 `QuotaUnit` regardless of bucket).
    pub const RAW_TOKENS: Self = Self {
        input_per_token: 1,
        cache_read_per_token: 1,
        cache_write_per_token: 1,
        output_per_token: 1,
        reasoning_per_token: 1,
    };

    /// Construct exact NanoUsd per-token rates from standard `"$ per 1M tokens"` price sheets.
    ///
    /// For example, `ModelPricing::from_usd_per_mtok(3.0, 0.30, 3.75, 15.0, 15.0)` produces
    /// `(3_000, 300, 3_750, 15_000, 15_000)` NanoUsd per token.
    pub fn from_usd_per_mtok(
        input: f64,
        cache_read: f64,
        cache_write: f64,
        output: f64,
        reasoning: f64,
    ) -> Self {
        // 1 USD / 1_000_000 tokens = 1_000 NanoUsd / token.
        let conv = |v: f64| {
            if !v.is_finite() || v <= 0.0 {
                0
            } else {
                (v * 1_000.0).round().min(u64::MAX as f64) as u64
            }
        };
        Self {
            input_per_token: conv(input),
            cache_read_per_token: conv(cache_read),
            cache_write_per_token: conv(cache_write),
            output_per_token: conv(output),
            reasoning_per_token: conv(reasoning),
        }
    }

    /// Compute the exact cost of a 5-bucket [`TokenUsage`] using overflow-safe `u128` arithmetic.
    #[inline]
    pub fn cost_of(&self, u: &TokenUsage) -> QuotaUnits {
        let total = (u.uncached_input_tokens as u128 * self.input_per_token as u128)
            .saturating_add(u.cache_read_tokens as u128 * self.cache_read_per_token as u128)
            .saturating_add(u.cache_write_tokens as u128 * self.cache_write_per_token as u128)
            .saturating_add(u.output_tokens as u128 * self.output_per_token as u128)
            .saturating_add(u.reasoning_tokens as u128 * self.reasoning_per_token as u128);
        QuotaUnits(total.min(u64::MAX as u128) as u64)
    }

    /// Cost of `tokens` uncached input tokens.
    #[inline]
    pub const fn input_cost(&self, tokens: u64) -> QuotaUnits {
        let total = (tokens as u128) * (self.input_per_token as u128);
        if total > u64::MAX as u128 {
            QuotaUnits(u64::MAX)
        } else {
            QuotaUnits(total as u64)
        }
    }

    /// Cost of `tokens` output tokens (using the higher of `output_per_token` and `reasoning_per_token`
    /// is left to callers if desired; this uses `output_per_token`).
    #[inline]
    pub const fn output_cost(&self, tokens: u64) -> QuotaUnits {
        let total = (tokens as u128) * (self.output_per_token as u128);
        if total > u64::MAX as u128 {
            QuotaUnits(u64::MAX)
        } else {
            QuotaUnits(total as u64)
        }
    }
}

impl Default for ModelPricing {
    fn default() -> Self {
        Self::RAW_TOKENS
    }
}
