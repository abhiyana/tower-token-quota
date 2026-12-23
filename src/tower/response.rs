//! Quota response headers (`Retry-After`, `X-Quota-*`, `RateLimit-*`), rejection builders,
//! and the zero-box [`QuotaBody`] enum wrapper.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderName, HeaderValue, RETRY_AFTER};
use http::{HeaderMap, Response, StatusCode};
use http_body::{Body, Frame, SizeHint};
use pin_project_lite::pin_project;

use crate::body::{MeteredBody, MeteredBodyError};
use crate::store::{Grant, Rejection};
use crate::tower::key::ExtractionError;
use crate::units::QuotaUnits;

/// Standard `X-Quota-Limit` header name.
pub const X_QUOTA_LIMIT: HeaderName = HeaderName::from_static("x-quota-limit");
/// Standard `X-Quota-Remaining` header name.
pub const X_QUOTA_REMAINING: HeaderName = HeaderName::from_static("x-quota-remaining");
/// Standard `X-Quota-Reset` header name (seconds until reset/full refill).
pub const X_QUOTA_RESET: HeaderName = HeaderName::from_static("x-quota-reset");

/// Optional IETF draft `RateLimit-Limit` header name.
pub const RATELIMIT_LIMIT: HeaderName = HeaderName::from_static("ratelimit-limit");
/// Optional IETF draft `RateLimit-Remaining` header name.
pub const RATELIMIT_REMAINING: HeaderName = HeaderName::from_static("ratelimit-remaining");
/// Optional IETF draft `RateLimit-Reset` header name.
pub const RATELIMIT_RESET: HeaderName = HeaderName::from_static("ratelimit-reset");

/// Controls which quota metadata headers are attached to `200` and `429` responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ResponseHeaderMode {
    /// Emit `X-Quota-Limit`, `X-Quota-Remaining`, `X-Quota-Reset` (and `Retry-After` on `429`).
    #[default]
    XQuotaOnly,
    /// Emit both `X-Quota-*` and IETF draft `RateLimit-*` headers (plus `Retry-After` on `429`).
    XQuotaAndIetf,
}

#[inline]
fn duration_to_ceil_secs(d: Duration) -> u64 {
    let secs = d.as_secs();
    if d.subsec_nanos() > 0 {
        secs.saturating_add(1)
    } else {
        secs
    }
}

/// Attach standard quota headers for a granted reservation onto `headers`.
pub fn apply_grant_headers(headers: &mut HeaderMap, grant: &Grant, mode: ResponseHeaderMode) {
    apply_quota_values(
        headers,
        grant.limit,
        grant.min_remaining,
        grant.reset_after,
        mode,
    );
}

/// Attach standard quota headers (and `Retry-After` when applicable) onto a `429` rejection.
pub fn apply_rejection_headers(
    headers: &mut HeaderMap,
    rejection: &Rejection,
    mode: ResponseHeaderMode,
) {
    apply_quota_values(
        headers,
        rejection.limit,
        rejection.remaining,
        rejection.retry_after,
        mode,
    );
    if let Some(retry) = rejection.retry_after {
        let secs = duration_to_ceil_secs(retry).max(1);
        if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
            headers.insert(RETRY_AFTER, val);
        }
    }
}

fn apply_quota_values(
    headers: &mut HeaderMap,
    limit: QuotaUnits,
    remaining: QuotaUnits,
    reset_after: Option<Duration>,
    mode: ResponseHeaderMode,
) {
    if let Ok(v) = HeaderValue::from_str(&limit.as_u64().to_string()) {
        headers.insert(X_QUOTA_LIMIT, v.clone());
        if matches!(mode, ResponseHeaderMode::XQuotaAndIetf) {
            headers.insert(RATELIMIT_LIMIT, v);
        }
    }
    if let Ok(v) = HeaderValue::from_str(&remaining.as_u64().to_string()) {
        headers.insert(X_QUOTA_REMAINING, v.clone());
        if matches!(mode, ResponseHeaderMode::XQuotaAndIetf) {
            headers.insert(RATELIMIT_REMAINING, v);
        }
    }
    if let Some(reset) = reset_after {
        let secs = duration_to_ceil_secs(reset);
        if let Ok(v) = HeaderValue::from_str(&secs.to_string()) {
            headers.insert(X_QUOTA_RESET, v.clone());
            if matches!(mode, ResponseHeaderMode::XQuotaAndIetf) {
                headers.insert(RATELIMIT_RESET, v);
            }
        }
    }
}

/// Returns `true` if `Content-Encoding` indicates a non-identity encoding (e.g., `gzip`, `br`, `zstd`).
pub fn is_compressed_response(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|s| {
            let trimmed = s.trim();
            !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("identity")
        })
        .unwrap_or(false)
}

pin_project! {
    /// Unified response body returned by [`crate::tower::TokenQuotaService`] and
    /// [`crate::tower::JsonQuotaService`].
    ///
    /// Wraps:
    /// - `2xx` streaming/JSON responses in [`MeteredBody<B>`],
    /// - upstream `4xx`/`5xx` error responses as zero-overhead passthrough `B`, and
    /// - middleware-generated rejections (`429`, `413`, `401`, `400`) as a single `Bytes` frame.
    #[project = QuotaBodyProj]
    pub enum QuotaBody<B> {
        /// Metered `2xx` response body with active lease and streaming parser.
        Metered {
            #[pin]
            body: MeteredBody<B>,
        },
        /// Unmetered passthrough body (e.g., upstream `4xx`/`5xx` whose lease was refunded).
        Passthrough {
            #[pin]
            body: B,
        },
        /// Immediate middleware rejection payload (e.g., `429`, `413`, `401`, `400`).
        Rejected {
            payload: Option<Bytes>,
        },
    }
}

impl<B> Body for QuotaBody<B>
where
    B: Body<Data = Bytes>,
{
    type Data = Bytes;
    type Error = MeteredBodyError<B::Error>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.project() {
            QuotaBodyProj::Metered { body } => body.poll_frame(cx),
            QuotaBodyProj::Passthrough { body } => match body.poll_frame(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
                Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(MeteredBodyError::Inner(e)))),
            },
            QuotaBodyProj::Rejected { payload } => match payload.take() {
                Some(bytes) if !bytes.is_empty() => Poll::Ready(Some(Ok(Frame::data(bytes)))),
                _ => Poll::Ready(None),
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Metered { body } => body.is_end_stream(),
            Self::Passthrough { body } => body.is_end_stream(),
            Self::Rejected { payload } => match payload {
                None => true,
                Some(b) => b.is_empty(),
            },
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Metered { body } => body.size_hint(),
            Self::Passthrough { body } => body.size_hint(),
            Self::Rejected { payload } => {
                let len = payload.as_ref().map_or(0, Bytes::len) as u64;
                SizeHint::with_exact(len)
            }
        }
    }
}

fn json_error_response<B>(status: StatusCode, body_json: String) -> Response<QuotaBody<B>> {
    let mut resp = Response::new(QuotaBody::Rejected {
        payload: Some(Bytes::from(body_json)),
    });
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    resp
}

/// Build a `429 Too Many Requests` response with standard quota & `Retry-After` headers.
pub fn build_429_response<B>(
    rejection: &Rejection,
    mode: ResponseHeaderMode,
) -> Response<QuotaBody<B>> {
    let body = format!(
        "{{\"error\":{{\"type\":\"quota_exceeded\",\"code\":\"quota_exceeded\",\"message\":\"quota exhausted for scope {}\",\"remaining\":{},\"limit\":{}}}}}",
        escape_json_str(&rejection.exhausted_scope.to_string()),
        rejection.remaining.as_u64(),
        rejection.limit.as_u64(),
    );
    let mut resp = json_error_response(StatusCode::TOO_MANY_REQUESTS, body);
    apply_rejection_headers(resp.headers_mut(), rejection, mode);
    resp
}

/// Build a `401`/`400` response when [`crate::tower::key::ScopeExtractor`] fails.
pub fn build_extraction_error_response<B>(err: &ExtractionError) -> Response<QuotaBody<B>> {
    let body = format!(
        "{{\"error\":{{\"type\":\"invalid_request\",\"code\":\"missing_scope\",\"message\":\"{}\"}}}}",
        escape_json_str(&err.message),
    );
    json_error_response(err.status, body)
}

/// Build a `413 Payload Too Large` response when a request exceeds `max_request_bytes`.
pub fn build_413_response<B>(max_bytes: usize) -> Response<QuotaBody<B>> {
    let body = format!(
        "{{\"error\":{{\"type\":\"payload_too_large\",\"code\":\"payload_too_large\",\"message\":\"request body exceeds maximum allowed size of {max_bytes} bytes\"}}}}"
    );
    json_error_response(StatusCode::PAYLOAD_TOO_LARGE, body)
}

/// Build a `400 Bad Request` response for malformed JSON payloads in `JsonQuotaLayer`.
pub fn build_400_response<B>(msg: &str) -> Response<QuotaBody<B>> {
    let body = format!(
        "{{\"error\":{{\"type\":\"invalid_request\",\"code\":\"invalid_json\",\"message\":\"{}\"}}}}",
        escape_json_str(msg),
    );
    json_error_response(StatusCode::BAD_REQUEST, body)
}

/// Build a `503 Service Unavailable` response when a store fails under fail-closed mode.
pub fn build_503_response<B>(msg: &str) -> Response<QuotaBody<B>> {
    let body = format!(
        "{{\"error\":{{\"type\":\"quota_store_unavailable\",\"code\":\"service_unavailable\",\"message\":\"{}\"}}}}",
        escape_json_str(msg),
    );
    json_error_response(StatusCode::SERVICE_UNAVAILABLE, body)
}

fn escape_json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}
