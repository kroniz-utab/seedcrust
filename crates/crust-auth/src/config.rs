use md5::{Digest as Md5Digest, Md5};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};

use crate::error::AuthError;

/// Default minimum seconds between JWKS refresh attempts.
pub const DEFAULT_JWKS_UPDATE_MIN_SECS: u64 = 300;
/// Default maximum seconds before cached JWKS keys are considered stale.
pub const DEFAULT_JWKS_UPDATE_MAX_SECS: u64 = 86_400;
/// Default stateless HTTP Digest nonce lifetime in seconds.
pub const DEFAULT_DIGEST_NONCE_TTL_SECS: u64 = 300;
/// Default lifetime in seconds for stateless EIDA Auth Bridge credentials.
pub const DEFAULT_EIDA_TOKEN_TTL_SECS: u64 = 86_400;
/// Default HTTP Digest authentication realm.
pub const DEFAULT_DIGEST_REALM: &str = "fdsnws";

/// Supported RFC 7616 / RFC 2617 HTTP Digest hash algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum DigestAlgorithm {
    #[serde(rename = "MD5", alias = "md5")]
    Md5,
    #[default]
    #[serde(
        rename = "SHA-256",
        alias = "sha-256",
        alias = "SHA256",
        alias = "sha256"
    )]
    Sha256,
}

impl DigestAlgorithm {
    /// RFC 7616 wire algorithm token (`MD5` or `SHA-256`).
    pub fn as_rfc_str(self) -> &'static str {
        match self {
            Self::Md5 => "MD5",
            Self::Sha256 => "SHA-256",
        }
    }

    /// Parse an RFC 7616 `algorithm` parameter value (case-insensitive).
    pub fn parse_rfc(raw: &str) -> Result<Self, AuthError> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "MD5" => Ok(Self::Md5),
            "SHA-256" => Ok(Self::Sha256),
            other => Err(AuthError::UnsupportedAlgorithm(format!(
                "unsupported HTTP Digest algorithm '{other}'"
            ))),
        }
    }

    /// Expected lowercase hex digest length in ASCII characters.
    pub fn hex_len(self) -> usize {
        match self {
            Self::Md5 => 32,
            Self::Sha256 => 64,
        }
    }

    /// Hash `data` and return lowercase hex string.
    pub fn hash_hex(self, data: &[u8]) -> String {
        match self {
            Self::Md5 => {
                let mut hasher = Md5::new();
                hasher.update(data);
                hex::encode(hasher.finalize())
            }
            Self::Sha256 => {
                let d = digest(&SHA256, data);
                hex::encode(d.as_ref())
            }
        }
    }
}

/// Shared `[auth]` configuration consumed by `seedcrust` and `crust-fdsnws`.
///
/// All new fields carry serde defaults so existing `seedcrust` `[auth]` TOML files
/// deserialize without modification.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct AuthConfig {
    pub users: Vec<UserPassEntry>,
    pub restricted_stations: Vec<String>,
    /// Optional path to an Apache `htdigest` file (`username:realm:ha1` lines).
    pub htdigest_path: String,
    /// HTTP Digest authentication realm (default `"fdsnws"`).
    pub digest_realm: String,
    /// Optional secret (`hex:<hex>` or raw UTF-8) signing stateless RFC 7616 Digest nonces.
    /// When empty, derives from `eida_hmac_secret` if configured or generates an ephemeral key.
    pub digest_nonce_secret: String,
    /// Lifetime of stateless HTTP Digest nonces in seconds (default 300).
    pub digest_nonce_ttl_secs: u64,
    /// Default RFC 7616 Digest algorithm for issued challenges (`SHA-256` or `MD5`).
    pub digest_algorithm: DigestAlgorithm,
    pub jwt_hs256_secret: String,
    pub jwt_eddsa_public_key_pem: String,
    pub jwt_eddsa_public_key_path: String,
    pub jwt_rs256_public_key_pem: String,
    pub jwt_rs256_public_key_path: String,
    pub jwt_issuer: String,
    /// Expected `aud`. Required with `jwt_jwks_urls` or `jwt_oidc_issuers`.
    pub jwt_audience: String,
    /// Direct JWKS endpoint URLs (`https://.../.well-known/jwks.json`). `https` is required;
    /// symmetric (`oct`) keys served by them are ignored.
    pub jwt_jwks_urls: Vec<String>,
    /// OIDC issuer base URLs whose `/.well-known/openid-configuration` exposes `jwks_uri`.
    /// Both the issuer and the discovered `jwks_uri` must be `https`.
    pub jwt_oidc_issuers: Vec<String>,
    /// Minimum seconds between JWKS refresh attempts (default 300).
    pub jwt_jwks_update_min_secs: u64,
    /// Maximum seconds before cached JWKS keys are considered stale (default 86400).
    pub jwt_jwks_update_max_secs: u64,
    /// Enable the opt-in stateless HMAC EIDA Auth Bridge.
    pub eida_auth_enabled: bool,
    /// Inline secret (`hex:<hex>` or raw UTF-8) for stateless HMAC EIDA credentials.
    pub eida_hmac_secret: String,
    /// Optional environment variable name holding the EIDA HMAC secret (`hex:<hex>` or raw UTF-8).
    pub eida_hmac_secret_env: String,
    /// Default lifetime in seconds for minted stateless EIDA Digest credentials (default 86400).
    pub eida_token_ttl_secs: u64,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            users: Vec::new(),
            restricted_stations: Vec::new(),
            htdigest_path: String::new(),
            digest_realm: DEFAULT_DIGEST_REALM.to_string(),
            digest_nonce_secret: String::new(),
            digest_nonce_ttl_secs: DEFAULT_DIGEST_NONCE_TTL_SECS,
            digest_algorithm: DigestAlgorithm::Sha256,
            jwt_hs256_secret: String::new(),
            jwt_eddsa_public_key_pem: String::new(),
            jwt_eddsa_public_key_path: String::new(),
            jwt_rs256_public_key_pem: String::new(),
            jwt_rs256_public_key_path: String::new(),
            jwt_issuer: String::new(),
            jwt_audience: String::new(),
            jwt_jwks_urls: Vec::new(),
            jwt_oidc_issuers: Vec::new(),
            jwt_jwks_update_min_secs: DEFAULT_JWKS_UPDATE_MIN_SECS,
            jwt_jwks_update_max_secs: DEFAULT_JWKS_UPDATE_MAX_SECS,
            eida_auth_enabled: false,
            eida_hmac_secret: String::new(),
            eida_hmac_secret_env: String::new(),
            eida_token_ttl_secs: DEFAULT_EIDA_TOKEN_TTL_SECS,
        }
    }
}

/// Configured static user entry supporting SHA-256 hashes and RFC 7616 Digest `HA1` hashes.
///
/// Supported `password_hash` formats:
/// - `sha256$<salt>$<64-hex>`
/// - `sha256:<64-hex>` (or bare `<64-hex>`)
/// - `digest_md5:<realm>:<32-hex>`
/// - `digest_sha256:<realm>:<64-hex>`
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct UserPassEntry {
    pub username: String,
    pub password_hash: String,
    pub allow_stations: Vec<String>,
}

/// Parsed credential representation stored inside [`crate::Authenticator`].
#[derive(Debug, Clone)]
pub(crate) enum ParsedCredential {
    Sha256 {
        salt: Option<String>,
        expected_sha256: [u8; 32],
    },
    DigestHa1 {
        algorithm: DigestAlgorithm,
        realm: String,
        ha1_hex: String,
    },
}

/// Compute a `sha256:<hex>` digest string suitable for `[[auth.users]]` `password_hash`.
pub fn hash_password_sha256(password: &str) -> String {
    let d = digest(&SHA256, password.as_bytes());
    format!("sha256:{}", hex::encode(d.as_ref()))
}

/// Compute a salted `sha256$<salt>$<hex>` digest string suitable for `[[auth.users]]` `password_hash`.
pub fn hash_password_sha256_salted(salt: &str, password: &str) -> String {
    let mut ctx = ring::digest::Context::new(&SHA256);
    ctx.update(salt.as_bytes());
    ctx.update(password.as_bytes());
    let d = ctx.finish();
    format!("sha256${salt}${}", hex::encode(d.as_ref()))
}

/// Compute the lowercase hex RFC 7616 HTTP Digest `HA1 = H(username:realm:password)`.
pub fn compute_digest_ha1(
    algorithm: DigestAlgorithm,
    username: &str,
    realm: &str,
    password: &str,
) -> String {
    let input = format!("{username}:{realm}:{password}");
    algorithm.hash_hex(input.as_bytes())
}

/// Format a precomputed RFC 7616 `HA1` entry for `[[auth.users]]` `password_hash`:
/// `digest_md5:<realm>:<32-hex>` or `digest_sha256:<realm>:<64-hex>`.
pub fn format_digest_ha1_entry(
    algorithm: DigestAlgorithm,
    username: &str,
    realm: &str,
    password: &str,
) -> String {
    let ha1 = compute_digest_ha1(algorithm, username, realm, password);
    match algorithm {
        DigestAlgorithm::Md5 => format!("digest_md5:{realm}:{ha1}"),
        DigestAlgorithm::Sha256 => format!("digest_sha256:{realm}:{ha1}"),
    }
}

/// Parse a single `htdigest` line (`username:realm:ha1`) into a [`UserPassEntry`].
///
/// Blank lines and `#` comment lines return `Ok(None)`.
/// 32-character hex `HA1` digests map to `digest_md5:<realm>:<ha1>`, and
/// 64-character hex `HA1` digests map to `digest_sha256:<realm>:<ha1>`.
pub fn parse_htdigest_line(line: &str) -> Result<Option<UserPassEntry>, AuthError> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Ok(None);
    }

    let mut parts = trimmed.splitn(3, ':');
    let username = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AuthError::InvalidConfig("htdigest line has empty username".to_string()))?;
    let realm = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AuthError::InvalidConfig("htdigest line missing realm".to_string()))?;
    let raw_ha1 = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AuthError::InvalidConfig("htdigest line missing HA1 hex".to_string()))?;

    let (alg, hex_part) = if let Some(rest) = raw_ha1.strip_prefix("md5:") {
        (DigestAlgorithm::Md5, rest)
    } else if let Some(rest) = raw_ha1.strip_prefix("sha256:") {
        (DigestAlgorithm::Sha256, rest)
    } else if raw_ha1.len() == 32 {
        (DigestAlgorithm::Md5, raw_ha1)
    } else if raw_ha1.len() == 64 {
        (DigestAlgorithm::Sha256, raw_ha1)
    } else {
        return Err(AuthError::InvalidConfig(format!(
            "htdigest HA1 for user '{username}' must be 32 (MD5) or 64 (SHA-256) hex chars, got {}",
            raw_ha1.len()
        )));
    };

    let normalized = validate_hex_digest(hex_part, alg.hex_len())?;
    let password_hash = match alg {
        DigestAlgorithm::Md5 => format!("digest_md5:{realm}:{normalized}"),
        DigestAlgorithm::Sha256 => format!("digest_sha256:{realm}:{normalized}"),
    };

    Ok(Some(UserPassEntry {
        username: username.to_string(),
        password_hash,
        allow_stations: Vec::new(),
    }))
}

/// Parse a full multi-line `htdigest` file content into [`UserPassEntry`] records.
pub fn parse_htdigest(content: &str) -> Result<Vec<UserPassEntry>, AuthError> {
    let mut out = Vec::new();
    for (idx, line) in content.lines().enumerate() {
        match parse_htdigest_line(line) {
            Ok(Some(entry)) => out.push(entry),
            Ok(None) => {}
            Err(err) => {
                return Err(AuthError::InvalidConfig(format!(
                    "htdigest line {}: {err}",
                    idx + 1
                )));
            }
        }
    }
    Ok(out)
}

pub(crate) fn parse_password_credential(raw: &str) -> Result<ParsedCredential, AuthError> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("digest_md5:") {
        return parse_digest_ha1_spec(DigestAlgorithm::Md5, rest);
    }
    if let Some(rest) = trimmed.strip_prefix("digest_sha256:") {
        return parse_digest_ha1_spec(DigestAlgorithm::Sha256, rest);
    }
    if let Some(rest) = trimmed.strip_prefix("sha256$") {
        let Some((salt, hex_str)) = rest.split_once('$') else {
            return Err(AuthError::InvalidConfig(
                "salted hash must have format sha256$<salt>$<hex>".to_string(),
            ));
        };
        return Ok(ParsedCredential::Sha256 {
            salt: Some(salt.to_string()),
            expected_sha256: decode_hex_32(hex_str)?,
        });
    }
    let hex_str = trimmed.strip_prefix("sha256:").unwrap_or(trimmed);
    Ok(ParsedCredential::Sha256 {
        salt: None,
        expected_sha256: decode_hex_32(hex_str)?,
    })
}

fn parse_digest_ha1_spec(
    algorithm: DigestAlgorithm,
    rest: &str,
) -> Result<ParsedCredential, AuthError> {
    let Some((realm, ha1_hex)) = rest.rsplit_once(':') else {
        return Err(AuthError::InvalidConfig(format!(
            "digest entry must have format digest_{}:<realm>:<hex>",
            match algorithm {
                DigestAlgorithm::Md5 => "md5",
                DigestAlgorithm::Sha256 => "sha256",
            }
        )));
    };
    let realm = realm.trim();
    if realm.is_empty() {
        return Err(AuthError::InvalidConfig(
            "digest entry has empty realm".to_string(),
        ));
    }
    let normalized = validate_hex_digest(ha1_hex.trim(), algorithm.hex_len())?;
    Ok(ParsedCredential::DigestHa1 {
        algorithm,
        realm: realm.to_string(),
        ha1_hex: normalized,
    })
}

pub(crate) fn validate_hex_digest(raw: &str, expected_len: usize) -> Result<String, AuthError> {
    if raw.len() != expected_len {
        return Err(AuthError::InvalidConfig(format!(
            "expected {expected_len}-char hex digest, got {} chars",
            raw.len()
        )));
    }
    let decoded = hex::decode(raw)
        .map_err(|_| AuthError::InvalidConfig("invalid hex characters in digest".to_string()))?;
    Ok(hex::encode(decoded))
}

fn decode_hex_32(hex_str: &str) -> Result<[u8; 32], AuthError> {
    if hex_str.len() != 64 {
        return Err(AuthError::InvalidConfig(format!(
            "expected 64-char SHA-256 hex digest, got {} chars",
            hex_str.len()
        )));
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(hex_str, &mut out)
        .map_err(|_| AuthError::InvalidConfig("invalid hex digest".to_string()))?;
    Ok(out)
}

/// Resolve an inline or environment-variable secret (`hex:<hex>` or raw UTF-8 bytes).
pub(crate) fn resolve_secret_bytes(
    inline: &str,
    env_var: &str,
    field_name: &str,
) -> Result<Option<Vec<u8>>, AuthError> {
    let trimmed = inline.trim();
    if !trimmed.is_empty() {
        return parse_secret_value(trimmed, field_name).map(Some);
    }

    let env_name = env_var.trim();
    if !env_name.is_empty() {
        let val = std::env::var(env_name).map_err(|_| {
            AuthError::InvalidConfig(format!(
                "{field_name} environment variable '{env_name}' is not set"
            ))
        })?;
        let trimmed_env = val.trim();
        if trimmed_env.is_empty() {
            return Err(AuthError::InvalidConfig(format!(
                "{field_name} environment variable '{env_name}' is empty"
            )));
        }
        return parse_secret_value(trimmed_env, field_name).map(Some);
    }

    Ok(None)
}

fn parse_secret_value(raw: &str, field_name: &str) -> Result<Vec<u8>, AuthError> {
    if let Some(hex_body) = raw.strip_prefix("hex:") {
        let bytes = hex::decode(hex_body.trim()).map_err(|_| {
            AuthError::InvalidConfig(format!("{field_name} has invalid hex: value"))
        })?;
        if bytes.is_empty() {
            return Err(AuthError::InvalidConfig(format!(
                "{field_name} hex secret must not be empty"
            )));
        }
        return Ok(bytes);
    }
    Ok(raw.as_bytes().to_vec())
}
