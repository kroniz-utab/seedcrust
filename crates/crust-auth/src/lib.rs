#![forbid(unsafe_code)]

//! Shared protocol-agnostic authentication crate for `seedcrust` and `crust-fdsnws`.
//!
//! Provides:
//! - Salted/unsalted SHA-256 `userpass` verification
//! - RFC 7616 / RFC 2617 HTTP Digest (`MD5` and `SHA-256`) challenge generation, stateless
//!   HMAC-SHA256 nonces, `htdigest` parsing, and constant-time response verification
//! - JWT (`HS256`, `EdDSA`, `RS256`) verification backed by static keys and async OIDC/JWKS
//!   key discovery/caching
//! - Opt-in stateless HMAC EIDA Auth Bridge credential minting and verification

mod authenticator;
mod config;
mod digest;
mod eida;
mod error;
mod jwt;

pub use authenticator::{AuthIdentity, Authenticator};
pub use config::{
    AuthConfig, DEFAULT_DIGEST_NONCE_TTL_SECS, DEFAULT_DIGEST_REALM, DEFAULT_EIDA_TOKEN_TTL_SECS,
    DEFAULT_JWKS_UPDATE_MAX_SECS, DEFAULT_JWKS_UPDATE_MIN_SECS, DigestAlgorithm, UserPassEntry,
    compute_digest_ha1, format_digest_ha1_entry, hash_password_sha256, hash_password_sha256_salted,
    parse_htdigest, parse_htdigest_line,
};
pub use crust_slink_proto::glob_match;
pub use digest::{
    DigestAuthorization, DigestChallenge, DigestQop, compute_digest_response,
    verify_digest_response_with_ha1,
};
pub use eida::{
    EidaCredentials, EidaTokenPayload, derive_eida_digest_ha1, mint_eida_digest_credentials,
    verify_eida_digest_ha1,
};
pub use error::AuthError;
