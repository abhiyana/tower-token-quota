//! Google Gemini (`streamGenerateContent` & `generateContent`) SSE & JSON usage parser.

use serde::Deserialize;

use crate::parser::{
    bytes_to_est_tokens, count_json_string_field_bytes, extract_json_payload, SseLineAccumulator,
    UsageParser,
};
use crate::units::TokenUsage;

const GEMINI_DELTA_KEYS: &[&[u8]] = &[b"\"text\""];

#[derive(Deserialize)]
struct GeminiEnvelope {
    #[serde(rename = "usageMetadata", default)]
    usage_metadata: Option<GeminiUsageMetadata>,
}

#[derive(Deserialize)]
struct GeminiUsageMetadata {
    #[serde(rename = "promptTokenCount", default)]
    prompt_token_count: u64,
    #[serde(rename = "cachedContentTokenCount", default)]
    cached_content_token_count: u64,
    #[serde(rename = "candidatesTokenCount", default)]
    candidates_token_count: u64,
    #[serde(rename = "thoughtsTokenCount", default)]
    thoughts_token_count: u64,
}

/// Zero-copy SSE and JSON parser for Google Gemini `streamGenerateContent` responses.
///
/// Subtracts `cachedContentTokenCount` from `promptTokenCount` and maps
/// `thoughtsTokenCount` into the disjoint `reasoning_tokens` bucket.
#[derive(Debug, Clone, Default)]
pub struct GeminiParser {
    acc: SseLineAccumulator,
    live_payload_bytes: u64,
    authoritative: Option<TokenUsage>,
}

impl GeminiParser {
    /// Create a new [`GeminiParser`].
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

        // Pass 1: Live delta counter for streamed candidate text parts.
        *live_payload_bytes = live_payload_bytes
            .saturating_add(count_json_string_field_bytes(payload, GEMINI_DELTA_KEYS));

        // Pass 2: Fast marker check for `"usageMetadata"`.
        if memchr::memmem::find(payload, b"\"usageMetadata\"").is_some() {
            if let Ok(env) = serde_json::from_slice::<GeminiEnvelope>(payload) {
                if let Some(meta) = env.usage_metadata {
                    *authoritative = Some(TokenUsage::from_gemini_raw(
                        meta.prompt_token_count,
                        meta.cached_content_token_count,
                        meta.candidates_token_count,
                        meta.thoughts_token_count,
                    ));
                }
            }
        }
    }
}

impl UsageParser for GeminiParser {
    fn on_chunk(&mut self, chunk: &[u8]) {
        let live = &mut self.live_payload_bytes;
        let auth = &mut self.authoritative;
        self.acc.push(chunk, |line| {
            Self::process_line(live, auth, line);
        });
    }

    #[inline]
    fn live_estimated_output_tokens(&self) -> u64 {
        let live_est =
            bytes_to_est_tokens(self.live_payload_bytes, self.acc.oversized_bytes_skipped());
        match self.authoritative {
            Some(auth) => auth.total_billed_output().max(live_est),
            None => live_est,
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
