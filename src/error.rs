//! Error types for quota stores, parsers, and middleware.

use std::fmt;

use crate::store::Rejection;

/// Errors returned by quota stores, parsers, and streaming bodies.
#[derive(Debug, Clone)]
pub enum QuotaError {
    /// The backing quota store is unreachable or returned a backend error.
    StoreUnavailable(String),
    /// A policy configuration was invalid (e.g., empty scope list or invalid window).
    InvalidPolicy(String),
    /// The request body exceeded the configured `max_request_bytes` limit (`413`).
    PayloadTooLarge {
        /// Configured byte limit.
        max_bytes: usize,
    },
    /// Failed to parse or inspect the incoming request payload.
    InvalidRequestBody(String),
    /// Failed to parse provider usage frames.
    ParseError(String),
    /// An in-flight stream was terminated because a mid-stream tranche top-up was rejected.
    QuotaCutOff(Rejection),
    /// Unexpected internal error.
    Internal(String),
}

impl fmt::Display for QuotaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StoreUnavailable(msg) => write!(f, "quota store unavailable: {msg}"),
            Self::InvalidPolicy(msg) => write!(f, "invalid quota policy: {msg}"),
            Self::PayloadTooLarge { max_bytes } => {
                write!(f, "request body exceeds maximum size of {max_bytes} bytes")
            }
            Self::InvalidRequestBody(msg) => write!(f, "invalid request body: {msg}"),
            Self::ParseError(msg) => write!(f, "usage parse error: {msg}"),
            Self::QuotaCutOff(rej) => write!(
                f,
                "stream cut off: scope {} exhausted (remaining={}, limit={})",
                rej.exhausted_scope, rej.remaining, rej.limit
            ),
            Self::Internal(msg) => write!(f, "internal quota error: {msg}"),
        }
    }
}

impl std::error::Error for QuotaError {}
