use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::hmac;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::authenticator::AuthIdentity;
use crate::config::{DigestAlgorithm, compute_digest_ha1};
use crate::error::AuthError;

const EIDA_USER_PREFIX: &str = "eida1.";
const EIDA_USER_MAC_DOMAIN: &[u8] = b"crust-auth-eida-user-v1|";
const EIDA_PASS_MAC_DOMAIN: &[u8] = b"crust-auth-eida-pass-v1|";
const EIDA_TAG_BYTES: usize = 16;
const EIDA_PASS_BYTES: usize = 18;

/// Stateless authenticated payload embedded inside an EIDA Auth Bridge username.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EidaTokenPayload {
    pub sub: String,
    pub exp: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stations: Vec<String>,
}

/// Short-lived HTTP Digest credentials minted by the stateless HMAC EIDA Auth Bridge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EidaCredentials {
    pub username: String,
    pub password: String,
    pub realm: String,
    pub expires_at: u64,
    pub ha1_md5: String,
    pub ha1_sha256: String,
}

impl EidaCredentials {
    /// Format as the `text/plain` `username:password` response body expected by
    /// `POST /fdsnws/dataselect/1/auth` and ObsPy `set_eida_token()`.
    pub fn to_auth_response_body(&self) -> String {
        format!("{}:{}", self.username, self.password)
    }

    /// Return the precomputed `HA1` hex digest for `algorithm`.
    pub fn ha1(&self, algorithm: DigestAlgorithm) -> &str {
        match algorithm {
            DigestAlgorithm::Md5 => &self.ha1_md5,
            DigestAlgorithm::Sha256 => &self.ha1_sha256,
        }
    }
}

/// Mint deterministic, self-authenticating short-lived HTTP Digest credentials using `ring::hmac`.
///
/// No server-side session storage is required: the username carries an HMAC-authenticated
/// base64url payload containing `subject`, `allow_stations`, and explicit Unix expiration `exp`,
/// while the password is derived via HMAC-SHA256 from `secret` and `username`.
pub fn mint_eida_digest_credentials(
    secret: &[u8],
    subject: &str,
    allow_stations: Vec<String>,
    realm: &str,
    ttl_secs: u64,
    now_secs: u64,
) -> Result<EidaCredentials, AuthError> {
    if secret.is_empty() {
        return Err(AuthError::InvalidConfig(
            "EIDA HMAC secret must not be empty".to_string(),
        ));
    }
    let subject = subject.trim();
    if subject.is_empty() {
        return Err(AuthError::Malformed(
            "EIDA credential subject must not be empty".to_string(),
        ));
    }
    if realm.trim().is_empty() {
        return Err(AuthError::InvalidConfig(
            "EIDA Digest realm must not be empty".to_string(),
        ));
    }
    if ttl_secs == 0 {
        return Err(AuthError::InvalidConfig(
            "EIDA credential TTL must be greater than zero".to_string(),
        ));
    }

    let expires_at = now_secs
        .checked_add(ttl_secs)
        .ok_or_else(|| AuthError::InvalidConfig("EIDA credential expiration overflow".into()))?;

    let payload = EidaTokenPayload {
        sub: subject.to_string(),
        exp: expires_at,
        stations: allow_stations,
    };
    let payload_json = serde_json::to_vec(&payload)
        .map_err(|e| AuthError::Malformed(format!("failed to encode EIDA payload: {e}")))?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json);

    let tag = compute_user_tag(secret, &payload_b64);
    let tag_b64 = URL_SAFE_NO_PAD.encode(&tag[..EIDA_TAG_BYTES]);
    let username = format!("{EIDA_USER_PREFIX}{payload_b64}.{tag_b64}");

    let password = derive_eida_password(secret, &username);
    let ha1_md5 = compute_digest_ha1(DigestAlgorithm::Md5, &username, realm, &password);
    let ha1_sha256 = compute_digest_ha1(DigestAlgorithm::Sha256, &username, realm, &password);

    Ok(EidaCredentials {
        username,
        password,
        realm: realm.to_string(),
        expires_at,
        ha1_md5,
        ha1_sha256,
    })
}

/// Authenticate a stateless EIDA `username`, enforce expiration at `now_secs`,
/// and re-derive its [`AuthIdentity`] and expected HTTP Digest `HA1` hex digest.
pub fn derive_eida_digest_ha1(
    secret: &[u8],
    username: &str,
    realm: &str,
    algorithm: DigestAlgorithm,
    now_secs: u64,
) -> Result<(AuthIdentity, String), AuthError> {
    if secret.is_empty() {
        return Err(AuthError::NotConfigured(
            "EIDA HMAC secret is not configured".to_string(),
        ));
    }

    let Some(rest) = username.strip_prefix(EIDA_USER_PREFIX) else {
        return Err(AuthError::InvalidCredentials(
            "username is not an EIDA Auth Bridge credential".to_string(),
        ));
    };
    let Some((payload_b64, tag_b64)) = rest.split_once('.') else {
        return Err(AuthError::Malformed(
            "malformed EIDA Auth Bridge username".to_string(),
        ));
    };
    if tag_b64.contains('.') {
        return Err(AuthError::Malformed(
            "malformed EIDA Auth Bridge username: trailing segments".to_string(),
        ));
    }

    let provided_tag = URL_SAFE_NO_PAD
        .decode(tag_b64)
        .map_err(|_| AuthError::Malformed("invalid base64url in EIDA username tag".to_string()))?;
    if provided_tag.len() != EIDA_TAG_BYTES {
        return Err(AuthError::InvalidCredentials(
            "invalid EIDA username tag length".to_string(),
        ));
    }

    let expected_tag = compute_user_tag(secret, payload_b64);
    if !bool::from(
        provided_tag
            .as_slice()
            .ct_eq(&expected_tag[..EIDA_TAG_BYTES]),
    ) {
        return Err(AuthError::InvalidCredentials(
            "invalid EIDA Auth Bridge credential signature".to_string(),
        ));
    }

    let payload_bytes = URL_SAFE_NO_PAD.decode(payload_b64).map_err(|_| {
        AuthError::Malformed("invalid base64url in EIDA username payload".to_string())
    })?;
    let payload: EidaTokenPayload = serde_json::from_slice(&payload_bytes)
        .map_err(|_| AuthError::Malformed("invalid JSON in EIDA username payload".to_string()))?;

    if now_secs >= payload.exp {
        return Err(AuthError::Expired(
            "EIDA Auth Bridge credential expired".to_string(),
        ));
    }

    let password = derive_eida_password(secret, username);
    let ha1 = compute_digest_ha1(algorithm, username, realm, &password);
    let email = if payload.sub.contains('@') {
        Some(payload.sub.clone())
    } else {
        None
    };

    Ok((
        AuthIdentity {
            subject: payload.sub,
            allow_stations: payload.stations,
            email,
            groups: Vec::new(),
        },
        ha1,
    ))
}

/// Verify a stateless EIDA `username` and a candidate `provided_ha1_hex` against `secret`,
/// `realm`, `algorithm`, and `now_secs` using constant-time comparison.
pub fn verify_eida_digest_ha1(
    secret: &[u8],
    username: &str,
    realm: &str,
    algorithm: DigestAlgorithm,
    provided_ha1_hex: &str,
    now_secs: u64,
) -> Result<AuthIdentity, AuthError> {
    let (identity, expected_ha1) =
        derive_eida_digest_ha1(secret, username, realm, algorithm, now_secs)?;

    let expected_bytes = hex::decode(&expected_ha1)
        .map_err(|_| AuthError::InvalidConfig("internal EIDA HA1 hex encoding error".into()))?;
    let provided_bytes = hex::decode(provided_ha1_hex.trim())
        .map_err(|_| AuthError::InvalidCredentials("invalid EIDA HA1 hex".to_string()))?;

    if expected_bytes.len() != provided_bytes.len()
        || !bool::from(expected_bytes.as_slice().ct_eq(provided_bytes.as_slice()))
    {
        return Err(AuthError::InvalidCredentials(
            "EIDA Digest HA1 mismatch".to_string(),
        ));
    }

    Ok(identity)
}

fn compute_user_tag(secret: &[u8], payload_b64: &str) -> [u8; 32] {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let mut ctx = hmac::Context::with_key(&key);
    ctx.update(EIDA_USER_MAC_DOMAIN);
    ctx.update(payload_b64.as_bytes());
    let tag = ctx.sign();
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

fn derive_eida_password(secret: &[u8], username: &str) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let mut ctx = hmac::Context::with_key(&key);
    ctx.update(EIDA_PASS_MAC_DOMAIN);
    ctx.update(username.as_bytes());
    let tag = ctx.sign();
    URL_SAFE_NO_PAD.encode(&tag.as_ref()[..EIDA_PASS_BYTES])
}
