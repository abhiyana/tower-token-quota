//! OpenAI Chat Completions (`/v1/chat/completions`) and Responses API (`/v1/responses`)
//! SSE & JSON usage parser.

use serde::Deserialize;

use crate::parser::{
    bytes_to_est_tokens, count_json_string_field_bytes, extract_json_payload, SseLineAccumulator,
    UsageParser,
};
use crate::units::TokenUsage;

const OPENAI_DELTA_KEYS: &[&[u8]] = &[
    b"\"content\"",
    b"\"reasoning_content\"",
    b"\"arguments\"",
    b"\"delta\"",
];

#[derive(Deserialize)]
struct OpenAiEnvelope {
    #[serde(default)]
    usage: Option<OpenAiUsage>,
    #[serde(default)]
    response: Option<OpenAiNestedResponse>,
}

#[derive(Deserialize)]
struct OpenAiNestedResponse {
    #[serde(default)]
    usage: Option<OpenAiUsage>,
}

#[derive(Deserialize)]
struct OpenAiUsage {
    // Chat Completions API fields
    #[serde(default)]
    prompt_tokens: Option<u64>,
    #[serde(default)]
    completion_tokens: Option<u64>,
    #[serde(default)]
    prompt_tokens_details: Option<PromptTokensDetails>,
    #[serde(default)]
    completion_tokens_details: Option<CompletionTokensDetails>,

    // Responses API fields
    #[serde(default)]
    input_tokens: Option<u64>,
    #[serde(default)]
    output_tokens: Option<u64>,
    #[serde(default)]
    input_tokens_details: Option<PromptTokensDetails>,
    #[serde(default)]
    output_tokens_details: Option<CompletionTokensDetails>,
}

#[derive(Deserialize)]
struct PromptTokensDetails {
    #[serde(default)]
    cached_tokens: u64,
}

#[derive(Deserialize)]
struct CompletionTokensDetails {
    #[serde(default)]
    reasoning_tokens: u64,
}

impl OpenAiUsage {
    fn into_token_usage(self) -> Option<TokenUsage> {
        // Chat Completions format: prompt_tokens + completion_tokens
        if let (Some(prompt), Some(completion)) = (self.prompt_tokens, self.completion_tokens) {
            let cached = self
                .prompt_tokens_details
                .map(|d| d.cached_tokens)
                .unwrap_or(0);
            let reasoning = self
                .completion_tokens_details
                .map(|d| d.reasoning_tokens)
                .unwrap_or(0);
            return Some(TokenUsage::from_openai_raw(
                prompt, cached, completion, reasoning,
            ));
        }

        // Responses API format: input_tokens + output_tokens
        if let (Some(input), Some(output)) = (self.input_tokens, self.output_tokens) {
            let cached = self
                .input_tokens_details
                .map(|d| d.cached_tokens)
                .unwrap_or(0);
            let reasoning = self
                .output_tokens_details
                .map(|d| d.reasoning_tokens)
                .unwrap_or(0);
            return Some(TokenUsage::from_openai_raw(
                input, cached, output, reasoning,
            ));
        }

        None
    }
}

/// Zero-copy SSE and JSON parser for OpenAI Chat Completions, Responses API, and vLLM.
///
/// - **Pass 1**: Always counts streamed delta bytes (`content`, `reasoning_content`,
///   `arguments`, `delta`) so omitted `include_usage` or mid-stream disconnects still bill.
/// - **Pass 2**: Uses a fast `memmem` check for `"usage"` before invoking `serde_json`,
///   so ~99% of token delta frames perform zero JSON deserialization.
#[derive(Debug, Clone, Default)]
pub struct OpenAiParser {
    acc: SseLineAccumulator,
    live_payload_bytes: u64,
    authoritative: Option<TokenUsage>,
}

impl OpenAiParser {
    /// Create a new [`OpenAiParser`].
    pub fn new() -> Self {
        Self {
            acc: SseLineAccumulator::new(),
            live_payload_bytes: 0,
            authoritative: None,
        }
    }

    fn process_line(
        live_payload_bytes: &mut u64,
        authoritative: &mut Option<TokenUsage>,
        line: &[u8],
    ) {
        let Some(payload) = extract_json_payload(line) else {
            return;
        };

        // Pass 1: Always-on live delta byte counter (zero serde_json).
        *live_payload_bytes =
            live_payload_bytes.saturating_add(count_json_string_field_bytes(payload, OPENAI_DELTA_KEYS));

        // Pass 2: Fast marker filter before deserializing usage envelope.
        if memchr::memmem::find(payload, b"\"usage\"").is_some() {
            if let Ok(env) = serde_json::from_slice::<OpenAiEnvelope>(payload) {
                let usage_opt = env
                    .usage
                    .or_else(|| env.response.and_then(|r| r.usage));
                if let Some(raw) = usage_opt {
                    if let Some(norm) = raw.into_token_usage() {
                        *authoritative = Some(norm);
                    }
                }
            }
        }
    }
}

impl UsageParser for OpenAiParser {
    fn on_chunk(&mut self, chunk: &[u8]) {
        let live = &mut self.live_payload_bytes;
        let auth = &mut self.authoritative;
        self.acc.push(chunk, |line| {
            Self::process_line(live, auth, line);
        });
    }

    #[inline]
    fn live_estimated_output_tokens(&self) -> u64 {
        if let Some(auth) = self.authoritative {
            auth.total_billed_output()
        } else {
            bytes_to_est_tokens(self.live_payload_bytes, self.acc.oversized_bytes_skipped())
        }
    }

    #[inline]
    fn authoritative_usage(&self) -> Option<TokenUsage> {
        self.authoritative
    }

    fn finish(&mut self) -> Option<TokenUsage> {
        let live = &mut self.live_payload_bytes;
        let auth = &mut self.authoritative;
        self.acc.finish(|line| {
            Self::process_line(live, auth, line);
        });
        self.authoritative
    }
}
