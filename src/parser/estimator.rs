//! Pre-flight token estimators (byte-ratio heuristic, optional `tiktoken`, and JSON metadata helpers).

/// Pre-flight input token estimator for incoming LLM request payloads.
pub trait TokenEstimator: Send + Sync + 'static {
    /// Estimate input prompt tokens from raw request body bytes (and optional model name).
    fn estimate_input_tokens(&self, body: &[u8], model: Option<&str>) -> u64;
}

/// Fast zero-allocation heuristic estimator (`ceil(bytes / bytes_per_token)`).
///
/// Defaults to `4` bytes per token, which slightly overestimates typical English JSON prompts
/// (safer for pre-flight burst protection while refunding the difference at settlement).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRatioEstimator {
    bytes_per_token: u64,
}

impl ByteRatioEstimator {
    /// Default conservative byte-to-token ratio (`4` bytes/token).
    pub const DEFAULT_BYTES_PER_TOKEN: u64 = 4;

    /// Create a [`ByteRatioEstimator`] with the default `4` bytes/token ratio.
    pub const fn new() -> Self {
        Self {
            bytes_per_token: Self::DEFAULT_BYTES_PER_TOKEN,
        }
    }

    /// Create a [`ByteRatioEstimator`] with a custom `bytes_per_token` divisor (clamped to `>= 1`).
    pub const fn with_bytes_per_token(bytes_per_token: u64) -> Self {
        Self {
            bytes_per_token: if bytes_per_token == 0 {
                1
            } else {
                bytes_per_token
            },
        }
    }
}

impl Default for ByteRatioEstimator {
    fn default() -> Self {
        Self::new()
    }
}

impl TokenEstimator for ByteRatioEstimator {
    #[inline]
    fn estimate_input_tokens(&self, body: &[u8], _model: Option<&str>) -> u64 {
        (body.len() as u64).div_ceil(self.bytes_per_token)
    }
}

/// Exact BPE token estimator backed by `tiktoken-rs` (enabled via `--features tiktoken`).
#[cfg(feature = "tiktoken")]
#[derive(Debug, Clone, Copy, Default)]
pub struct TiktokenEstimator;

#[cfg(feature = "tiktoken")]
impl TiktokenEstimator {
    /// Create a new [`TiktokenEstimator`].
    pub const fn new() -> Self {
        Self
    }
}

#[cfg(feature = "tiktoken")]
impl TokenEstimator for TiktokenEstimator {
    fn estimate_input_tokens(&self, body: &[u8], model: Option<&str>) -> u64 {
        let Ok(text) = std::str::from_utf8(body) else {
            return ByteRatioEstimator::new().estimate_input_tokens(body, model);
        };
        let bpe = model
            .and_then(|m| tiktoken_rs::get_bpe_from_model(m).ok())
            .or_else(|| tiktoken_rs::o200k_base().ok());
        match bpe {
            Some(encoder) => encoder.encode_with_special_tokens(text).len() as u64,
            None => ByteRatioEstimator::new().estimate_input_tokens(body, model),
        }
    }
}

/// Minimal metadata extracted from an LLM JSON request payload without full AST allocation.
#[cfg(feature = "sse")]
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RequestMetadata {
    /// Requested model identifier (e.g., `"gpt-4o"`, `"claude-3-7-sonnet"`).
    pub model: Option<String>,
    /// Requested maximum output tokens (`max_completion_tokens`, `max_tokens`, or `max_output_tokens`).
    pub max_tokens: Option<u64>,
    /// Whether streaming SSE output was requested (`"stream": true`).
    pub stream: bool,
}

#[cfg(feature = "sse")]
#[derive(serde::Deserialize)]
struct BorrowedRequestMeta<'a> {
    #[serde(default)]
    model: Option<std::borrow::Cow<'a, str>>,
    #[serde(default)]
    max_completion_tokens: Option<u64>,
    #[serde(default)]
    max_tokens: Option<u64>,
    #[serde(default)]
    max_output_tokens: Option<u64>,
    #[serde(default)]
    stream: bool,
}

/// Extract minimal pre-flight metadata (`model`, `max_tokens`, `stream`) from a JSON request body.
#[cfg(feature = "sse")]
pub fn extract_request_metadata(body: &[u8]) -> Result<RequestMetadata, crate::error::QuotaError> {
    let parsed: BorrowedRequestMeta<'_> = serde_json::from_slice(body)
        .map_err(|e| crate::error::QuotaError::InvalidRequestBody(e.to_string()))?;
    Ok(RequestMetadata {
        model: parsed.model.map(|c| c.into_owned()),
        max_tokens: parsed
            .max_completion_tokens
            .or(parsed.max_tokens)
            .or(parsed.max_output_tokens),
        stream: parsed.stream,
    })
}

/// Ensure `"stream_options": {"include_usage": true}` is set on streaming OpenAI JSON payloads.
///
/// Returns `Ok(Some(rewritten_bytes))` if the payload was modified, or `Ok(None)` if the request
/// is non-streaming or already has `stream_options.include_usage == true`.
#[cfg(feature = "sse")]
pub fn inject_openai_include_usage(
    body: &[u8],
) -> Result<Option<Vec<u8>>, crate::error::QuotaError> {
    let mut val: serde_json::Value = serde_json::from_slice(body)
        .map_err(|e| crate::error::QuotaError::InvalidRequestBody(e.to_string()))?;
    let Some(obj) = val.as_object_mut() else {
        return Ok(None);
    };
    if obj.get("stream").and_then(|v| v.as_bool()) != Some(true) {
        return Ok(None);
    }

    let already_enabled = obj
        .get("stream_options")
        .and_then(|v| v.as_object())
        .and_then(|so| so.get("include_usage"))
        .and_then(|v| v.as_bool())
        == Some(true);

    if already_enabled {
        return Ok(None);
    }

    match obj.get_mut("stream_options") {
        Some(serde_json::Value::Object(so)) => {
            so.insert("include_usage".to_string(), serde_json::Value::Bool(true));
        }
        _ => {
            let mut so = serde_json::Map::new();
            so.insert("include_usage".to_string(), serde_json::Value::Bool(true));
            obj.insert("stream_options".to_string(), serde_json::Value::Object(so));
        }
    }

    let rewritten = serde_json::to_vec(&val)
        .map_err(|e| crate::error::QuotaError::InvalidRequestBody(e.to_string()))?;
    Ok(Some(rewritten))
}
