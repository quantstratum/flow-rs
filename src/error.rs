//! Errors. None of them holds the key.

use std::time::Duration;

use serde_json::{Map, Value};

use crate::decode::{Fields, Read};

/// The result of every read.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a read failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The arguments are wrong, and no request was sent.
    #[error("{0}")]
    InvalidArgument(String),

    /// The service refused the request or failed.
    #[error(transparent)]
    Api(Box<ApiError>),

    /// An answer that does not follow the contract. It is never an empty list.
    #[error("{message}")]
    #[non_exhaustive]
    Protocol {
        /// What is wrong.
        message: String,
        /// True only when the body of a 200, or a message, is not valid JSON, since it was cut.
        retryable: bool,
    },

    /// The request got no complete answer.
    #[error("the request failed")]
    Transport(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// The total time of the read, retries included, ran out.
    #[error("no answer within {0:?}")]
    DeadlineExceeded(Duration),

    /// The service closed the stream.
    #[error("the service closed the stream with {code}: {reason}")]
    #[non_exhaustive]
    StreamClosed {
        /// The close code. 1005 when there was none.
        code: u16,
        /// For a person. It can be empty.
        reason: String,
    },
}

impl Error {
    pub(crate) fn protocol(message: impl Into<String>) -> Self {
        Self::Protocol {
            message: message.into(),
            retryable: false,
        }
    }

    pub(crate) fn retryable(&self) -> bool {
        match self {
            Self::Api(error) => error.retryable,
            Self::Protocol { retryable, .. } => *retryable,
            Self::Transport(_) => true,
            Self::InvalidArgument(_) | Self::DeadlineExceeded(_) | Self::StreamClosed { .. } => {
                false
            }
        }
    }

    pub(crate) fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Api(error) => error.retry_after_ms.map(Duration::from_millis),
            _ => None,
        }
    }
}

/// The service refused the request or failed.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{status} {}: {message}", code.as_deref().unwrap_or("without a code"))]
#[non_exhaustive]
pub struct ApiError {
    /// The HTTP status.
    pub status: u16,
    /// The stable name of the error, as it came. `None` when the body is not an error of Flow, for
    /// example from a proxy.
    pub code: Option<String>,
    /// For a person. Do not read it in a program.
    pub message: String,
    /// If the same request can work later.
    pub retryable: bool,
    /// The least wait before another try, from the body or from `Retry-After`.
    pub retry_after_ms: Option<u64>,
    /// The fields that help for this code.
    pub details: Map<String, Value>,
    /// The identifier to give when you report a problem.
    pub request_id: Option<String>,
    /// The limits of the key.
    pub limits: Limits,
}

/// Why the service refused a subscription. It comes in a message, so it has no HTTP status.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{code}: {message}")]
#[non_exhaustive]
pub struct StreamError {
    /// The stable name of the error, as it came.
    pub code: String,
    /// For a person. Do not read it in a program.
    pub message: String,
    /// If the same request can work later.
    pub retryable: bool,
    /// The least wait before another try.
    pub retry_after_ms: Option<u64>,
    /// The fields that help for this code.
    pub details: Map<String, Value>,
}

impl StreamError {
    pub(crate) fn read(f: &Fields<'_>) -> Read<Self> {
        Ok(Self {
            code: f.text("code")?,
            message: f.text("message")?,
            retryable: f.boolean("retryable")?,
            retry_after_ms: f.or_null("retry_after_ms", Fields::integer)?,
            details: f.raw_map("details")?,
        })
    }
}

/// What the headers say of the limits of the key. `None` when a header is absent or wrong.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Limits {
    /// Requests in a second.
    pub rate_limit: Option<u64>,
    /// Requests left in this second.
    pub rate_remaining: Option<u64>,
    /// Whole seconds until the limit is full again.
    pub rate_reset_s: Option<u64>,
    /// Requests in a UTC day.
    pub quota_limit: Option<u64>,
    /// Requests left today.
    pub quota_remaining: Option<u64>,
    /// UTC milliseconds of the end of that day.
    pub quota_reset_ms: Option<u64>,
}
