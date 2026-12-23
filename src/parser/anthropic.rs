//! Anthropic Messages API (`/v1/messages`) SSE & JSON usage parser.

use serde::Deserialize;

use crate::parser::{
    bytes_to_est_tokens, count_json_string_field_bytes, extract_json_payload, SseLineAccumulator,
    UsageParser,
};
use crate::units::TokenUsage;

const ANTHROPIC_DELTA_KEYS: &[&[u8]] = &[b"\"text\"", b"\"thinking\"", b"\"partial_json\""];

#[derive(Deserialize)]
struct AnthropicEnvelope {
    #[serde(rename = "type", default)]
    event_type: Option<String>,
    #[serde(default)]
    message: Option<AnthropicMessage>,
    #[serde(default)]
    usage: Option<AnthropicUsage>,
}

#[derive(Deserialize)]
struct AnthropicMessage {
    #[serde(default)]
    usage: Option<AnthropicUsage>,
}

#[derive(Deserialize)]
struct AnthropicUsage {
    #[serde(default)]
    input_tokens: Option<u64>,
    #[serde(default)]
    cache_read_input_tokens: Option<u64>,
    #[serde(default)]
    cache_creation_input_tokens: Option<u64>,
    #[serde(default)]
    output_tokens: Option<u64>,
}

/// Zero-copy SSE and JSON parser for Anthropic Messages API (`/v1/messages`).
///
/// Correctly merges `message_start` input/cache token fields with `message_delta`
/// cumulative `output_tokens` without double-billing cached input tokens.
#[derive(Debug, Clone, Default)]
pub struct AnthropicParser {
    acc: SseLineAccumulator,
    live_payload_bytes: u64,
    seen_usage: bool,
    input_tokens: u64,
    cache_read_input_tokens: u64,
    cache_creation_input_tokens: u64,
    output_tokens: u64,
}

impl AnthropicParser {
    /// Create a new [`AnthropicParser`].
    pub fn new() -> Self {
        Self {
            acc: SseLineAccumulator::new(),
            live_payload_bytes: 0,
            seen_usage: false,
            input_tokens: 0,
            cache_read_input_tokens: 0,
            cache_creation_input_tokens: 0,
            output_tokens: 0,
        }
    }

    #[inline]
    fn current_usage(&self) -> Option<TokenUsage> {
        if self.seen_usage {
            Some(TokenUsage::from_anthropic_raw(
                self.input_tokens,
                self.cache_read_input_tokens,
                self.cache_creation_input_tokens,
                self.output_tokens,
            ))
        } else {
            None
        }
    }

    fn apply_usage(
        seen_usage: &mut bool,
        input: &mut u64,
        cache_read: &mut u64,
        cache_write: &mut u64,
        output: &mut u64,
        u: AnthropicUsage,
    ) {
        *seen_usage = true;
        if let Some(v) = u.input_tokens {
            *input = v;
        }
        if let Some(v) = u.cache_read_input_tokens {
            *cache_read = v;
        }
        if let Some(v) = u.cache_creation_input_tokens {
            *cache_write = v;
        }
        if let Some(v) = u.output_tokens {
            // Anthropic message_delta reports cumulative output_tokens.
            *output = (*output).max(v);
        }
    }

    fn process_line(
        live_payload_bytes: &mut u64,
        seen_usage: &mut bool,
        input: &mut u64,
        cache_read: &mut u64,
        cache_write: &mut u64,
        output: &mut u64,
        line: &[u8],
    ) {
        let Some(payload) = extract_json_payload(line) else {
            return;
        };

        // Pass 1: Live delta counter for text/thinking/tool JSON deltas.
        *live_payload_bytes = live_payload_bytes
            .saturating_add(count_json_string_field_bytes(payload, ANTHROPIC_DELTA_KEYS));

        // Pass 2: Fast marker check before serde_json.
        if memchr::memmem::find(payload, b"\"usage\"").is_some() {
            if let Ok(env) = serde_json::from_slice::<AnthropicEnvelope>(payload) {
                let _ = env.event_type;
                if let Some(msg) = env.message {
                    if let Some(u) = msg.usage {
                        Self::apply_usage(seen_usage, input, cache_read, cache_write, output, u);
                    }
                }
                if let Some(u) = env.usage {
                    Self::apply_usage(seen_usage, input, cache_read, cache_write, output, u);
                }
            }
        }
    }
}

impl UsageParser for AnthropicParser {
    fn on_chunk(&mut self, chunk: &[u8]) {
        let live = &mut self.live_payload_bytes;
        let seen = &mut self.seen_usage;
        let input = &mut self.input_tokens;
        let cache_read = &mut self.cache_read_input_tokens;
        let cache_write = &mut self.cache_creation_input_tokens;
        let output = &mut self.output_tokens;
        self.acc.push(chunk, |line| {
            Self::process_line(live, seen, input, cache_read, cache_write, output, line);
        });
    }

    #[inline]
    fn live_estimated_output_tokens(&self) -> u64 {
        let live_est =
            bytes_to_est_tokens(self.live_payload_bytes, self.acc.oversized_bytes_skipped());
        // `message_start` reports initial output_tokens (often 0 or 1); use max of live estimate
        // and authoritative output_tokens so progressive top-ups track mid-stream output accurately.
        self.output_tokens.max(live_est)
    }

    #[inline]
    fn authoritative_usage(&self) -> Option<TokenUsage> {
        self.current_usage()
    }

    fn finish(&mut self) -> Option<TokenUsage> {
        let live = &mut self.live_payload_bytes;
        let seen = &mut self.seen_usage;
        let input = &mut self.input_tokens;
        let cache_read = &mut self.cache_read_input_tokens;
        let cache_write = &mut self.cache_creation_input_tokens;
        let output = &mut self.output_tokens;
        self.acc.finish(|line| {
            Self::process_line(live, seen, input, cache_read, cache_write, output, line);
        });
        self.current_usage()
    }
}
