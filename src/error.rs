//! Error types returned by `swanlab-sdk`.

use std::path::PathBuf;

/// Result alias for `swanlab-sdk` operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Strongly-typed errors produced by the SwanLab Rust SDK.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid user-supplied configuration or parameter value.
    #[error("invalid swanlab config `{field}`: {reason}")]
    InvalidConfig {
        field: &'static str,
        reason: String,
    },

    /// Online mode was requested without an API key in config, env, or netrc.
    #[error("missing SwanLab API key (set SWANLAB_API_KEY, ~/.swanlab/.netrc, or InitBuilder::api_key)")]
    MissingApiKey,

    /// Authentication failed (HTTP 401/403).
    #[error("SwanLab authentication failed ({status}): {message}")]
    Unauthorized { status: u16, message: String },

    /// HTTP server returned an unexpected non-2xx status code.
    #[error("SwanLab API error {method} {endpoint} -> HTTP {status}: {body}")]
    HttpStatus {
        method: &'static str,
        endpoint: String,
        status: u16,
        body: String,
    },

    /// Network or transport failure.
    #[error("SwanLab transport error on {method} {endpoint}: {message}")]
    Transport {
        method: &'static str,
        endpoint: String,
        message: String,
    },

    /// Backend response violated the expected SwanLab wire protocol.
    #[error("SwanLab protocol error on {method} {endpoint} ({code}): {message}")]
    Protocol {
        method: &'static str,
        endpoint: String,
        code: &'static str,
        message: String,
    },

    /// Filesystem I/O error (offline logs, netrc reading, etc.).
    #[error("I/O error at `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    /// Background uploader thread has exited unexpectedly.
    #[error("SwanLab background uploader is closed")]
    UploaderClosed,
}

impl Error {
    /// Returns `true` for transient errors where retrying may succeed.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport { .. } => true,
            Self::HttpStatus { status, .. } => {
                *status == 408 || *status == 429 || (500..=599).contains(status)
            }
            Self::InvalidConfig { .. }
            | Self::MissingApiKey
            | Self::Unauthorized { .. }
            | Self::Protocol { .. }
            | Self::Io { .. }
            | Self::UploaderClosed => false,
        }
    }

    /// Returns `true` when the server replied with HTTP 404.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::HttpStatus { status: 404, .. })
    }

    /// Returns the HTTP status code if this is an `HttpStatus` or `Unauthorized` error.
    #[must_use]
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::HttpStatus { status, .. } | Self::Unauthorized { status, .. } => Some(*status),
            Self::InvalidConfig { .. }
            | Self::MissingApiKey
            | Self::Transport { .. }
            | Self::Protocol { .. }
            | Self::Io { .. }
            | Self::UploaderClosed => None,
        }
    }
}
