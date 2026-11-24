use thiserror::Error;

/// Errors produced by SeedLink v3.1 / v4.0 wire parsing, formatting, and state machines.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProtoError {
    #[error("invalid SeedLink command: {0}")]
    InvalidCommand(String),

    #[error("SeedLink command exceeds {max} byte limit ({len} bytes)")]
    CommandTooLong { len: usize, max: usize },

    #[error("invalid SeedLink frame: {0}")]
    InvalidFrame(String),

    #[error("invalid SeedLink server reply: {0}")]
    InvalidReply(String),

    #[error("invalid sequence number: {0}")]
    InvalidSequence(String),

    #[error("invalid station identifier: {0}")]
    InvalidStationId(String),

    #[error("invalid selector: {0}")]
    InvalidSelector(String),

    #[error("invalid timestamp: {0}")]
    InvalidTimestamp(String),

    #[error("unsupported or rejected protocol version: {0}")]
    UnsupportedProtocol(String),

    #[error("authentication failed: {0}")]
    AuthFailed(String),

    #[error("authentication required")]
    AuthRequired,

    #[error("miniSEED error: {0}")]
    Mseed(#[from] crust_mseed::MseedError),

    #[error("JSON error: {0}")]
    Json(String),
}

impl From<serde_json::Error> for ProtoError {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err.to_string())
    }
}
