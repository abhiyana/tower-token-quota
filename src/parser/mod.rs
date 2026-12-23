//! Zero-copy split-chunk SSE line scanner, provider usage parsers, and pre-flight estimators.

use crate::units::TokenUsage;

pub mod estimator;

#[cfg(feature = "sse")]
pub mod anthropic;
#[cfg(feature = "sse")]
pub mod gemini;
#[cfg(feature = "sse")]
pub mod openai;

/// Maximum single SSE line size buffered before skipping JSON inspection (64 KiB DoS cap).
pub const MAX_SSE_LINE_BYTES: usize = 64 * 1024;

/// Streaming response usage parser fed raw HTTP body chunks.
///
/// Implementations must tolerate arbitrary TCP chunk boundaries (including 1-byte chunks
/// split mid-UTF8 or mid-JSON) and maintain an always-on live output token estimate so
/// missing provider `"usage"` frames or mid-stream disconnects are never billed as zero.
pub trait UsageParser: Send {
    /// Feed the next raw byte slice from the upstream HTTP body.
    fn on_chunk(&mut self, chunk: &[u8]);

    /// Current live estimate of output tokens streamed so far (always-on fallback).
    fn live_estimated_output_tokens(&self) -> u64;

    /// Authoritative provider-reported usage, if observed in the stream so far.
    fn authoritative_usage(&self) -> Option<TokenUsage>;

    /// Signal end-of-stream (EOF), flushing any trailing non-newline-terminated JSON/SSE line,
    /// and return the final authoritative usage if available.
    fn finish(&mut self) -> Option<TokenUsage>;
}

/// Fallback parser that estimates output tokens purely from raw byte volume (`ceil(bytes / ratio)`).
///
/// Used when `Content-Encoding` is non-identity (e.g., `gzip`), when payloads are non-SSE binary,
/// or when the `sse` feature is disabled.
#[derive(Debug, Clone)]
pub struct ByteRatioParser {
    total_bytes: u64,
    bytes_per_token: u64,
}

impl ByteRatioParser {
    /// Default conservative byte-to-token ratio (`4` bytes per token).
    pub const DEFAULT_BYTES_PER_TOKEN: u64 = 4;

    /// Create a [`ByteRatioParser`] with the default `4` bytes/token ratio.
    pub const fn new() -> Self {
        Self {
            total_bytes: 0,
            bytes_per_token: Self::DEFAULT_BYTES_PER_TOKEN,
        }
    }

    /// Create a [`ByteRatioParser`] with a custom `bytes_per_token` divisor (clamped to `>= 1`).
    pub const fn with_bytes_per_token(bytes_per_token: u64) -> Self {
        let ratio = if bytes_per_token == 0 {
            1
        } else {
            bytes_per_token
        };
        Self {
            total_bytes: 0,
            bytes_per_token: ratio,
        }
    }
}

impl Default for ByteRatioParser {
    fn default() -> Self {
        Self::new()
    }
}

impl UsageParser for ByteRatioParser {
    #[inline]
    fn on_chunk(&mut self, chunk: &[u8]) {
        self.total_bytes = self.total_bytes.saturating_add(chunk.len() as u64);
    }

    #[inline]
    fn live_estimated_output_tokens(&self) -> u64 {
        self.total_bytes.div_ceil(self.bytes_per_token)
    }

    #[inline]
    fn authoritative_usage(&self) -> Option<TokenUsage> {
        None
    }

    #[inline]
    fn finish(&mut self) -> Option<TokenUsage> {
        None
    }
}

/// Zero-copy split-chunk SSE line accumulator with a 64 KiB per-line DoS guard.
///
/// - **Fast path**: When `line_buf` is empty and a complete `\n`-terminated line lies inside
///   the current chunk, passes `&chunk[start..end]` directly to the callback with zero copies.
/// - **Split-line path**: Buffers only incomplete trailing bytes across chunk boundaries up to
///   `MAX_SSE_LINE_BYTES`. Lines exceeding the cap are marked oversized and skipped cleanly
///   (while byte counts can still feed the live fallback estimator).
#[cfg(feature = "sse")]
#[derive(Debug, Clone)]
pub struct SseLineAccumulator {
    line_buf: Vec<u8>,
    oversized: bool,
    max_line_bytes: usize,
    oversized_bytes_skipped: u64,
}

#[cfg(feature = "sse")]
impl SseLineAccumulator {
    /// Create an accumulator with the default [`MAX_SSE_LINE_BYTES`] (64 KiB) line cap.
    pub fn new() -> Self {
        Self::with_max_line_bytes(MAX_SSE_LINE_BYTES)
    }

    /// Create an accumulator with a custom maximum line length in bytes.
    pub fn with_max_line_bytes(max_line_bytes: usize) -> Self {
        Self {
            line_buf: Vec::new(),
            oversized: false,
            max_line_bytes: max_line_bytes.max(64),
            oversized_bytes_skipped: 0,
        }
    }

    /// Total bytes skipped due to lines exceeding `max_line_bytes`.
    #[inline]
    pub const fn oversized_bytes_skipped(&self) -> u64 {
        self.oversized_bytes_skipped
    }

    /// Feed a chunk and invoke `on_line` for every complete `\n`-terminated line (with trailing `\r` stripped).
    pub fn push(&mut self, chunk: &[u8], mut on_line: impl FnMut(&[u8])) {
        let mut rest = chunk;

        while !rest.is_empty() {
            match memchr::memchr(b'\n', rest) {
                Some(nl_idx) => {
                    let seg = &rest[..nl_idx];
                    rest = &rest[nl_idx + 1..];

                    if self.oversized {
                        self.oversized_bytes_skipped = self
                            .oversized_bytes_skipped
                            .saturating_add(seg.len() as u64);
                        self.oversized = false;
                        self.line_buf.clear();
                    } else if self.line_buf.is_empty() {
                        // Zero-copy fast path!
                        if seg.len() > self.max_line_bytes {
                            self.oversized_bytes_skipped = self
                                .oversized_bytes_skipped
                                .saturating_add(seg.len() as u64);
                        } else {
                            on_line(strip_cr(seg));
                        }
                    } else if self.line_buf.len().saturating_add(seg.len()) > self.max_line_bytes {
                        self.oversized_bytes_skipped = self
                            .oversized_bytes_skipped
                            .saturating_add((self.line_buf.len() + seg.len()) as u64);
                        self.line_buf.clear();
                    } else {
                        self.line_buf.extend_from_slice(seg);
                        let line = strip_cr(&self.line_buf);
                        on_line(line);
                        self.line_buf.clear();
                    }
                }
                None => {
                    // Incomplete trailing segment — buffer until next chunk or EOF.
                    if self.oversized {
                        self.oversized_bytes_skipped = self
                            .oversized_bytes_skipped
                            .saturating_add(rest.len() as u64);
                    } else if self.line_buf.len().saturating_add(rest.len()) > self.max_line_bytes {
                        self.oversized_bytes_skipped = self
                            .oversized_bytes_skipped
                            .saturating_add((self.line_buf.len() + rest.len()) as u64);
                        self.line_buf.clear();
                        self.oversized = true;
                    } else {
                        self.line_buf.extend_from_slice(rest);
                    }
                    break;
                }
            }
        }
    }

    /// Flush any remaining buffered non-newline-terminated bytes at EOF.
    pub fn finish(&mut self, mut on_line: impl FnMut(&[u8])) {
        if self.oversized {
            self.oversized = false;
            self.line_buf.clear();
            return;
        }
        if !self.line_buf.is_empty() {
            let line = strip_cr(&self.line_buf);
            on_line(line);
            self.line_buf.clear();
        }
    }
}

#[cfg(feature = "sse")]
impl Default for SseLineAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "sse")]
#[inline]
fn strip_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// Extract the JSON payload from an SSE `data:` line (or accept a raw JSON object line
/// for non-streaming responses).
#[cfg(feature = "sse")]
#[inline]
pub(crate) fn extract_json_payload(line: &[u8]) -> Option<&[u8]> {
    let trimmed = trim_ascii_start(line);
    if let Some(after) = trimmed.strip_prefix(b"data:") {
        let payload = trim_ascii_start(after);
        if payload.is_empty() || payload == b"[DONE]" {
            return None;
        }
        Some(payload)
    } else if trimmed.starts_with(b"{") || trimmed.starts_with(b"[") {
        Some(trimmed)
    } else {
        None
    }
}

#[cfg(feature = "sse")]
#[inline]
fn trim_ascii_start(mut bytes: &[u8]) -> &[u8] {
    while let Some((&b, rest)) = bytes.split_first() {
        if b.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

/// Zero-allocation fast Pass-1 scanner counting string value bytes for specified JSON keys
/// (e.g., `"content"`, `"text"`, `"arguments"`, `"reasoning_content"`, `"delta"`, `"thinking"`).
///
/// Only counts keys whose JSON value is a string (`"..."`), safely skipping `null`, objects
/// (`"delta":{...}`), numbers, and arrays. Handles escaped quotes (`\"`) and backslashes (`\\`).
#[cfg(feature = "sse")]
pub(crate) fn count_json_string_field_bytes(json: &[u8], keys: &[&[u8]]) -> u64 {
    let mut total: u64 = 0;

    for &key in keys {
        let mut offset = 0usize;
        while offset < json.len() {
            let Some(rel) = memchr::memmem::find(&json[offset..], key) else {
                break;
            };
            let mut pos = offset + rel + key.len();
            offset = pos;

            // Skip optional ASCII whitespace before `:`.
            while pos < json.len() && json[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos >= json.len() || json[pos] != b':' {
                continue;
            }
            pos += 1;

            // Skip optional ASCII whitespace after `:`.
            while pos < json.len() && json[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos >= json.len() || json[pos] != b'"' {
                // Value is null, object, array, bool, or number -> not a string delta.
                continue;
            }
            pos += 1; // Advance past opening `"`.

            // Scan until unescaped closing `"`, counting logical bytes.
            let mut len: u64 = 0;
            while pos < json.len() {
                let b = json[pos];
                if b == b'\\' {
                    // Escaped character (e.g. \n, \", \\) counts as 1 logical byte.
                    len = len.saturating_add(1);
                    pos = pos.saturating_add(2);
                    continue;
                }
                if b == b'"' {
                    pos += 1;
                    break;
                }
                len = len.saturating_add(1);
                pos += 1;
            }
            total = total.saturating_add(len);
            offset = pos.min(json.len());
        }
    }

    total
}

/// Convert live streamed payload bytes (plus any oversized skipped bytes) to an output token estimate.
#[cfg(feature = "sse")]
#[inline]
pub(crate) fn bytes_to_est_tokens(payload_bytes: u64, oversized_bytes: u64) -> u64 {
    payload_bytes.saturating_add(oversized_bytes).div_ceil(4)
}
