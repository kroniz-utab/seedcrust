use thiserror::Error;

/// Domain error returned by `crust-auth` configuration parsing, credential verification,
/// HTTP Digest validation, EIDA Auth Bridge operations, and JWKS refresh.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AuthError {
    #[error("invalid authentication configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid credentials: {0}")]
    InvalidCredentials(String),
    #[error("authentication expired: {0}")]
    Expired(String),
    #[error("authentication not yet valid: {0}")]
    NotYetValid(String),
    #[error("malformed authentication header or token: {0}")]
    Malformed(String),
    #[error("unsupported authentication algorithm: {0}")]
    UnsupportedAlgorithm(String),
    #[error("stale digest nonce: {0}")]
    StaleNonce(String),
    #[error("authentication mechanism not configured: {0}")]
    NotConfigured(String),
    #[error("JWKS refresh failed: {0}")]
    JwksRefresh(String),
}
