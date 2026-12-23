use std::fs;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::hmac;
use ring::signature::{ED25519, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use serde::Deserialize;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::authenticator::AuthIdentity;
use crate::config::AuthConfig;
use crate::error::AuthError;

const JWKS_HTTP_TIMEOUT_SECS: u64 = 10;

#[derive(Debug, Clone)]
pub(crate) enum JwkKeyMaterial {
    Ed25519(Vec<u8>),
    RsaPkcs1Der(Vec<u8>),
}

#[derive(Debug, Clone)]
pub(crate) struct CachedJwk {
    pub(crate) kid: Option<String>,
    pub(crate) alg: String,
    pub(crate) material: JwkKeyMaterial,
}

#[derive(Debug, Clone, Default)]
struct JwksSnapshot {
    keys: Vec<CachedJwk>,
    last_attempt_secs: Option<u64>,
    last_success_secs: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct JwksCache {
    jwks_urls: Vec<String>,
    oidc_issuers: Vec<String>,
    update_min_secs: u64,
    update_max_secs: u64,
    client: reqwest::Client,
    snapshot: ArcSwap<JwksSnapshot>,
    refresh_lock: Mutex<()>,
}

fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(JWKS_HTTP_TIMEOUT_SECS))
        // Also applies to every redirect hop.
        .https_only(true)
}

impl JwksCache {
    pub(crate) fn new(
        jwks_urls: Vec<String>,
        oidc_issuers: Vec<String>,
        update_min_secs: u64,
        update_max_secs: u64,
    ) -> Result<Self, AuthError> {
        // Ensure ring is registered as the default rustls crypto provider so reqwest
        // never panics when transitive dependencies pull multiple providers.
        let _ = rustls::crypto::ring::default_provider().install_default();

        let client = client_builder().build().map_err(|e| {
            AuthError::InvalidConfig(format!("failed to build JWKS HTTP client: {e}"))
        })?;

        Ok(Self {
            jwks_urls,
            oidc_issuers,
            update_min_secs,
            update_max_secs,
            client,
            snapshot: ArcSwap::from_pointee(JwksSnapshot::default()),
            refresh_lock: Mutex::new(()),
        })
    }

    pub(crate) fn is_configured(&self) -> bool {
        !self.jwks_urls.is_empty() || !self.oidc_issuers.is_empty()
    }

    pub(crate) fn has_cached_keys(&self) -> bool {
        !self.snapshot.load().keys.is_empty()
    }

    pub(crate) fn cached_key_count(&self) -> usize {
        self.snapshot.load().keys.len()
    }

    pub(crate) fn needs_refresh(&self, now_secs: u64) -> bool {
        if !self.is_configured() {
            return false;
        }
        let snap = self.snapshot.load();
        match snap.last_success_secs {
            None => true,
            Some(last) => now_secs.saturating_sub(last) >= self.update_max_secs,
        }
    }

    fn keys(&self) -> Arc<JwksSnapshot> {
        self.snapshot.load_full()
    }

    /// Asynchronously fetch OIDC discovery documents and JWKS key sets without blocking
    /// the Tokio runtime, respecting `jwt_jwks_update_min_secs` unless `force` is true.
    pub(crate) async fn refresh(&self, now_secs: u64, force: bool) -> Result<usize, AuthError> {
        if !self.is_configured() {
            return Ok(0);
        }

        let _guard = self.refresh_lock.lock().await;
        let current = self.snapshot.load();
        if !force
            && current.last_success_secs.is_some()
            && let Some(last_attempt) = current.last_attempt_secs
            && now_secs.saturating_sub(last_attempt) < self.update_min_secs
        {
            return Ok(current.keys.len());
        }

        let mut target_urls = self.jwks_urls.clone();
        let mut errors = Vec::new();

        for issuer in &self.oidc_issuers {
            let discovery_url = format!("{issuer}/.well-known/openid-configuration");
            match self.fetch_oidc_jwks_uri(&discovery_url).await {
                Ok(jwks_uri) => target_urls.push(jwks_uri),
                Err(err) => {
                    warn!(issuer = %issuer, error = %err, "OIDC discovery fetch failed");
                    errors.push(err);
                }
            }
        }

        let mut fetched_keys = Vec::new();
        let mut any_success = false;

        for url in &target_urls {
            match self.fetch_jwks_url(url).await {
                Ok(mut keys) => {
                    any_success = true;
                    fetched_keys.append(&mut keys);
                }
                Err(err) => {
                    warn!(jwks_url = %url, error = %err, "JWKS fetch failed");
                    errors.push(err);
                }
            }
        }

        if any_success {
            let count = fetched_keys.len();
            self.snapshot.store(Arc::new(JwksSnapshot {
                keys: fetched_keys,
                last_attempt_secs: Some(now_secs),
                last_success_secs: Some(now_secs),
            }));
            Ok(count)
        } else {
            // Preserve previously cached keys on transient network errors.
            self.snapshot.store(Arc::new(JwksSnapshot {
                keys: current.keys.clone(),
                last_attempt_secs: Some(now_secs),
                last_success_secs: current.last_success_secs,
            }));
            let detail = if errors.is_empty() {
                "no valid JWKS endpoints configured".to_string()
            } else {
                errors.join("; ")
            };
            Err(AuthError::JwksRefresh(detail))
        }
    }

    async fn fetch_oidc_jwks_uri(&self, discovery_url: &str) -> Result<String, String> {
        let resp = self
            .client
            .get(discovery_url)
            .send()
            .await
            .map_err(|e| format!("GET {discovery_url}: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("GET {discovery_url}: HTTP {}", resp.status()));
        }
        let doc: OidcDiscoveryDocument = resp
            .json()
            .await
            .map_err(|e| format!("parse OIDC discovery {discovery_url}: {e}"))?;
        let uri = doc.jwks_uri.trim();
        if !is_https(uri) {
            return Err(format!(
                "OIDC discovery {discovery_url} jwks_uri is not an https:// URL"
            ));
        }
        Ok(uri.to_string())
    }

    async fn fetch_jwks_url(&self, url: &str) -> Result<Vec<CachedJwk>, String> {
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| format!("GET {url}: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("GET {url}: HTTP {}", resp.status()));
        }
        let jwks: JwkSetDocument = resp
            .json()
            .await
            .map_err(|e| format!("parse JWKS {url}: {e}"))?;

        let mut parsed = Vec::new();
        for jwk in jwks.keys {
            match parse_jwk_entry(jwk) {
                Ok(Some(key)) => parsed.push(key),
                Ok(None) => {}
                Err(reason) => {
                    debug!(jwks_url = url, reason = %reason, "skipping unsupported JWK entry");
                }
            }
        }
        Ok(parsed)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct JwtVerifier {
    hs256_secret: Option<Vec<u8>>,
    eddsa_pubkey: Option<Vec<u8>>,
    rs256_pubkey_der: Option<Vec<u8>>,
    issuer: Option<String>,
    oidc_issuers: Vec<String>,
    audience: Option<String>,
    jwks: Arc<JwksCache>,
}

impl JwtVerifier {
    pub(crate) fn from_config(cfg: &AuthConfig) -> Result<Self, AuthError> {
        let hs256_secret = if cfg.jwt_hs256_secret.trim().is_empty() {
            None
        } else {
            Some(cfg.jwt_hs256_secret.as_bytes().to_vec())
        };

        let eddsa_pem = load_pem_source(
            &cfg.jwt_eddsa_public_key_pem,
            &cfg.jwt_eddsa_public_key_path,
        )?;
        let eddsa_pubkey = match eddsa_pem {
            Some(pem_bytes) => Some(extract_ed25519_public_key(&pem_bytes)?),
            None => None,
        };

        let rs256_pem = load_pem_source(
            &cfg.jwt_rs256_public_key_pem,
            &cfg.jwt_rs256_public_key_path,
        )?;
        let rs256_pubkey_der = match rs256_pem {
            Some(pem_bytes) => Some(extract_rsa_pkcs1_public_key(&pem_bytes)?),
            None => None,
        };

        let jwks_urls = https_urls("jwt_jwks_urls", &cfg.jwt_jwks_urls)?;
        let oidc_issuers: Vec<String> = https_urls("jwt_oidc_issuers", &cfg.jwt_oidc_issuers)?
            .iter()
            .map(|s| s.trim_end_matches('/').to_string())
            .collect();

        let audience = non_empty(&cfg.jwt_audience);
        if audience.is_none() && !(jwks_urls.is_empty() && oidc_issuers.is_empty()) {
            return Err(AuthError::InvalidConfig(
                "auth.jwt_audience is required with auth.jwt_jwks_urls or auth.jwt_oidc_issuers: \
                 without it, tokens issued for other applications are accepted"
                    .to_string(),
            ));
        }

        let jwks = Arc::new(JwksCache::new(
            jwks_urls,
            oidc_issuers.clone(),
            cfg.jwt_jwks_update_min_secs,
            cfg.jwt_jwks_update_max_secs,
        )?);

        Ok(Self {
            hs256_secret,
            eddsa_pubkey,
            rs256_pubkey_der,
            issuer: non_empty(&cfg.jwt_issuer),
            oidc_issuers,
            audience,
            jwks,
        })
    }

    pub(crate) fn is_configured(&self) -> bool {
        self.hs256_secret.is_some()
            || self.eddsa_pubkey.is_some()
            || self.rs256_pubkey_der.is_some()
            || self.jwks.is_configured()
            || self.jwks.has_cached_keys()
    }

    pub(crate) fn jwks_needs_refresh(&self, now_secs: u64) -> bool {
        self.jwks.needs_refresh(now_secs)
    }

    pub(crate) fn cached_jwks_key_count(&self) -> usize {
        self.jwks.cached_key_count()
    }

    pub(crate) async fn refresh_jwks(
        &self,
        now_secs: u64,
        force: bool,
    ) -> Result<usize, AuthError> {
        self.jwks.refresh(now_secs, force).await
    }

    pub(crate) fn verify(&self, token: &str, now_secs: u64) -> Result<AuthIdentity, AuthError> {
        let mut parts = token.split('.');
        let header_b64 = parts
            .next()
            .ok_or_else(|| AuthError::Malformed("malformed JWT: missing header".to_string()))?;
        let payload_b64 = parts
            .next()
            .ok_or_else(|| AuthError::Malformed("malformed JWT: missing payload".to_string()))?;
        let sig_b64 = parts
            .next()
            .ok_or_else(|| AuthError::Malformed("malformed JWT: missing signature".to_string()))?;
        if parts.next().is_some() {
            return Err(AuthError::Malformed(
                "malformed JWT: extra segments".to_string(),
            ));
        }

        let header_bytes = URL_SAFE_NO_PAD
            .decode(header_b64)
            .map_err(|_| AuthError::Malformed("invalid JWT header base64url".to_string()))?;
        let header: JwtHeader = serde_json::from_slice(&header_bytes)
            .map_err(|_| AuthError::Malformed("invalid JWT header JSON".to_string()))?;

        let sig_bytes = URL_SAFE_NO_PAD
            .decode(sig_b64)
            .map_err(|_| AuthError::Malformed("invalid JWT signature base64url".to_string()))?;
        let signing_input = format!("{header_b64}.{payload_b64}");

        let verified_by_jwks =
            self.verify_signature(&header, signing_input.as_bytes(), &sig_bytes)?;

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|_| AuthError::Malformed("invalid JWT payload base64url".to_string()))?;
        let claims: JwtClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|_| AuthError::Malformed("invalid JWT claims JSON".to_string()))?;

        let exp = claims
            .exp
            .ok_or_else(|| AuthError::InvalidCredentials("JWT has no exp claim".to_string()))?;
        if now_secs >= exp {
            return Err(AuthError::Expired("JWT token expired".to_string()));
        }
        if let Some(nbf) = claims.nbf
            && now_secs < nbf
        {
            return Err(AuthError::NotYetValid(
                "JWT token not yet valid".to_string(),
            ));
        }

        if let Some(expected_iss) = &self.issuer {
            if claims.iss.as_deref() != Some(expected_iss.as_str()) {
                return Err(AuthError::InvalidCredentials(
                    "JWT issuer mismatch".to_string(),
                ));
            }
        } else if verified_by_jwks {
            let actual_iss =
                claims.iss.as_deref().and_then(non_empty).ok_or_else(|| {
                    AuthError::InvalidCredentials("JWT has no iss claim".to_string())
                })?;
            let normalized = actual_iss.trim_end_matches('/');
            if !self.oidc_issuers.is_empty()
                && !self.oidc_issuers.iter().any(|iss| iss == normalized)
            {
                return Err(AuthError::InvalidCredentials(
                    "JWT issuer is not in configured OIDC issuers".to_string(),
                ));
            }
        }

        if let Some(expected_aud) = &self.audience {
            let aud_ok = match &claims.aud {
                Some(JwtAudience::Single(s)) => s == expected_aud,
                Some(JwtAudience::Many(list)) => list.iter().any(|s| s == expected_aud),
                None => false,
            };
            if !aud_ok {
                return Err(AuthError::InvalidCredentials(
                    "JWT audience mismatch".to_string(),
                ));
            }
        }

        let email = claims
            .email
            .as_deref()
            .and_then(non_empty)
            .or_else(|| claims.mail.as_deref().and_then(non_empty));

        let subject = claims
            .sub
            .as_deref()
            .and_then(non_empty)
            .or_else(|| email.clone())
            .unwrap_or_else(|| "jwt-client".to_string());

        let groups = match claims.memberof {
            Some(JwtMemberOf::Delimited(s)) => s
                .split(';')
                .map(str::trim)
                .filter(|g| !g.is_empty())
                .map(ToOwned::to_owned)
                .collect(),
            Some(JwtMemberOf::List(items)) => items
                .into_iter()
                .map(|g| g.trim().to_string())
                .filter(|g| !g.is_empty())
                .collect(),
            None => Vec::new(),
        };

        Ok(AuthIdentity {
            subject,
            allow_stations: claims.stations.unwrap_or_default(),
            email,
            groups,
        })
    }

    /// Verify JWT signature against static keys and cached JWKS keys.
    /// Returns `Ok(true)` when verified by a JWKS key, `Ok(false)` when verified by a static key.
    fn verify_signature(
        &self,
        header: &JwtHeader,
        signing_input: &[u8],
        sig_bytes: &[u8],
    ) -> Result<bool, AuthError> {
        let alg = header.alg.as_str();
        if !matches!(alg, "HS256" | "EdDSA" | "RS256") {
            return Err(AuthError::UnsupportedAlgorithm(format!(
                "unsupported JWT algorithm '{alg}'"
            )));
        }

        let snap = self.jwks.keys();
        let mut attempted_any = false;

        // 1. If a `kid` is specified, try matching cached JWKS keys first.
        if let Some(kid) = header.kid.as_deref() {
            let matching: Vec<&CachedJwk> = snap
                .keys
                .iter()
                .filter(|k| k.alg == alg && k.kid.as_deref() == Some(kid))
                .collect();
            if !matching.is_empty() {
                attempted_any = true;
                for key in matching {
                    if verify_with_jwk_material(&key.material, signing_input, sig_bytes).is_ok() {
                        return Ok(true);
                    }
                }
            }
        }

        // 2. Try statically configured key for `alg`.
        if let Some(res) = self.try_verify_static(alg, signing_input, sig_bytes) {
            attempted_any = true;
            if res.is_ok() {
                return Ok(false);
            }
        }

        // 3. When no `kid` was provided, try all cached JWKS keys matching `alg`.
        if header.kid.is_none() {
            for key in snap.keys.iter().filter(|k| k.alg == alg) {
                attempted_any = true;
                if verify_with_jwk_material(&key.material, signing_input, sig_bytes).is_ok() {
                    return Ok(true);
                }
            }
        }

        if attempted_any {
            Err(AuthError::InvalidCredentials(format!(
                "invalid {alg} JWT signature"
            )))
        } else {
            Err(AuthError::NotConfigured(format!(
                "{alg} JWT verification key is not configured"
            )))
        }
    }

    fn try_verify_static(
        &self,
        alg: &str,
        signing_input: &[u8],
        sig_bytes: &[u8],
    ) -> Option<Result<(), ()>> {
        match alg {
            "HS256" => self.hs256_secret.as_deref().map(|secret| {
                let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
                hmac::verify(&key, signing_input, sig_bytes).map_err(|_| ())
            }),
            "EdDSA" => self.eddsa_pubkey.as_deref().map(|pubkey| {
                UnparsedPublicKey::new(&ED25519, pubkey)
                    .verify(signing_input, sig_bytes)
                    .map_err(|_| ())
            }),
            "RS256" => self.rs256_pubkey_der.as_deref().map(|pubkey| {
                UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, pubkey)
                    .verify(signing_input, sig_bytes)
                    .map_err(|_| ())
            }),
            _ => None,
        }
    }
}

fn verify_with_jwk_material(
    material: &JwkKeyMaterial,
    signing_input: &[u8],
    sig_bytes: &[u8],
) -> Result<(), ()> {
    match material {
        JwkKeyMaterial::Ed25519(pubkey) => UnparsedPublicKey::new(&ED25519, pubkey)
            .verify(signing_input, sig_bytes)
            .map_err(|_| ()),
        JwkKeyMaterial::RsaPkcs1Der(der) => {
            UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, der)
                .verify(signing_input, sig_bytes)
                .map_err(|_| ())
        }
    }
}

#[derive(Debug, Deserialize)]
struct OidcDiscoveryDocument {
    jwks_uri: String,
}

#[derive(Debug, Deserialize)]
struct JwkSetDocument {
    keys: Vec<JwkEntry>,
}

#[derive(Debug, Deserialize)]
struct JwkEntry {
    kty: String,
    #[serde(rename = "use")]
    key_use: Option<String>,
    alg: Option<String>,
    kid: Option<String>,
    crv: Option<String>,
    x: Option<String>,
    n: Option<String>,
    e: Option<String>,
}

fn parse_jwk_entry(entry: JwkEntry) -> Result<Option<CachedJwk>, String> {
    if let Some(ref key_use) = entry.key_use
        && key_use != "sig"
    {
        return Ok(None);
    }

    match entry.kty.as_str() {
        "RSA" => {
            let alg = entry.alg.unwrap_or_else(|| "RS256".to_string());
            if alg != "RS256" {
                return Err(format!("unsupported RSA JWK alg '{alg}'"));
            }
            let n_b64 = entry.n.ok_or_else(|| "RSA JWK missing 'n'".to_string())?;
            let e_b64 = entry.e.ok_or_else(|| "RSA JWK missing 'e'".to_string())?;
            let n_bytes = URL_SAFE_NO_PAD
                .decode(n_b64)
                .map_err(|_| "RSA JWK invalid 'n' base64url".to_string())?;
            let e_bytes = URL_SAFE_NO_PAD
                .decode(e_b64)
                .map_err(|_| "RSA JWK invalid 'e' base64url".to_string())?;
            let der = encode_rsa_pkcs1_public_key_der(&n_bytes, &e_bytes)?;
            Ok(Some(CachedJwk {
                kid: entry.kid,
                alg,
                material: JwkKeyMaterial::RsaPkcs1Der(der),
            }))
        }
        "OKP" => {
            let crv = entry.crv.as_deref().unwrap_or("");
            if crv != "Ed25519" {
                return Err(format!("unsupported OKP JWK curve '{crv}'"));
            }
            let alg = entry.alg.unwrap_or_else(|| "EdDSA".to_string());
            if alg != "EdDSA" {
                return Err(format!("unsupported OKP JWK alg '{alg}'"));
            }
            let x_b64 = entry.x.ok_or_else(|| "OKP JWK missing 'x'".to_string())?;
            let x_bytes = URL_SAFE_NO_PAD
                .decode(x_b64)
                .map_err(|_| "OKP JWK invalid 'x' base64url".to_string())?;
            if x_bytes.len() != 32 {
                return Err(format!(
                    "expected 32-byte Ed25519 JWK 'x', got {} bytes",
                    x_bytes.len()
                ));
            }
            Ok(Some(CachedJwk {
                kid: entry.kid,
                alg,
                material: JwkKeyMaterial::Ed25519(x_bytes),
            }))
        }
        // A symmetric key published by a remote endpoint is not a secret: never trust it.
        "oct" => Ok(None),
        other => Err(format!("unsupported JWK kty '{other}'")),
    }
}

/// Encode big-endian unsigned RSA `(n, e)` components as PKCS#1 `RSAPublicKey` DER.
fn encode_rsa_pkcs1_public_key_der(n: &[u8], e: &[u8]) -> Result<Vec<u8>, String> {
    let n_trimmed = trim_leading_zeros(n);
    let e_trimmed = trim_leading_zeros(e);
    if n_trimmed.is_empty() || e_trimmed.is_empty() {
        return Err("RSA JWK modulus or exponent is empty".to_string());
    }

    let mut body = Vec::with_capacity(n_trimmed.len() + e_trimmed.len() + 16);
    encode_der_unsigned_integer(&mut body, n_trimmed);
    encode_der_unsigned_integer(&mut body, e_trimmed);

    let mut seq = Vec::with_capacity(body.len() + 8);
    seq.push(0x30);
    encode_der_length(&mut seq, body.len());
    seq.extend_from_slice(&body);
    Ok(seq)
}

fn trim_leading_zeros(bytes: &[u8]) -> &[u8] {
    let first_non_zero = bytes.iter().position(|&b| b != 0).unwrap_or(bytes.len());
    &bytes[first_non_zero..]
}

fn encode_der_unsigned_integer(out: &mut Vec<u8>, value: &[u8]) {
    let needs_pad = value.first().is_some_and(|&b| b & 0x80 != 0);
    let len = value.len() + usize::from(needs_pad);
    out.push(0x02);
    encode_der_length(out, len);
    if needs_pad {
        out.push(0x00);
    }
    out.extend_from_slice(value);
}

fn encode_der_length(out: &mut Vec<u8>, len: usize) {
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xffff {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xff) as u8);
    } else {
        out.push(0x84);
        out.push(((len >> 24) & 0xff) as u8);
        out.push(((len >> 16) & 0xff) as u8);
        out.push(((len >> 8) & 0xff) as u8);
        out.push((len & 0xff) as u8);
    }
}

#[derive(Debug, Deserialize)]
struct JwtHeader {
    alg: String,
    kid: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum JwtAudience {
    Single(String),
    Many(Vec<String>),
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum JwtMemberOf {
    Delimited(String),
    List(Vec<String>),
}

#[derive(Debug, Deserialize)]
struct JwtClaims {
    sub: Option<String>,
    email: Option<String>,
    mail: Option<String>,
    iss: Option<String>,
    aud: Option<JwtAudience>,
    exp: Option<u64>,
    nbf: Option<u64>,
    stations: Option<Vec<String>>,
    memberof: Option<JwtMemberOf>,
}

fn is_https(url: &str) -> bool {
    // `Url::parse` rejects an `https` URL without a host.
    reqwest::Url::parse(url).is_ok_and(|u| u.scheme() == "https")
}

/// Trim configured key sources and require each one to be an absolute `https://` URL.
fn https_urls(field: &str, raw: &[String]) -> Result<Vec<String>, AuthError> {
    raw.iter()
        .enumerate()
        .map(|(i, s)| {
            let url = s.trim();
            if is_https(url) {
                Ok(url.to_string())
            } else {
                // The value is not echoed: it may carry userinfo credentials.
                Err(AuthError::InvalidConfig(format!(
                    "auth.{field}[{i}] must be an absolute https:// URL with a host"
                )))
            }
        })
        .collect()
}

fn non_empty(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

fn load_pem_source(inline_pem: &str, path: &str) -> Result<Option<Vec<u8>>, AuthError> {
    if !inline_pem.trim().is_empty() {
        return Ok(Some(inline_pem.as_bytes().to_vec()));
    }
    if !path.trim().is_empty() {
        let bytes = fs::read(path).map_err(|e| {
            AuthError::InvalidConfig(format!("failed to read PEM file '{path}': {e}"))
        })?;
        return Ok(Some(bytes));
    }
    Ok(None)
}

fn extract_ed25519_public_key(pem_bytes: &[u8]) -> Result<Vec<u8>, AuthError> {
    let mut reader = std::io::BufReader::new(pem_bytes);
    for item in rustls_pemfile::read_all(&mut reader) {
        let item =
            item.map_err(|e| AuthError::InvalidConfig(format!("invalid Ed25519 PEM: {e}")))?;
        if let rustls_pemfile::Item::SubjectPublicKeyInfo(spki) = item {
            let raw = extract_spki_bitstring(spki.as_ref())?;
            if raw.len() != 32 {
                return Err(AuthError::InvalidConfig(format!(
                    "expected 32-byte Ed25519 public key, got {} bytes",
                    raw.len()
                )));
            }
            return Ok(raw.to_vec());
        }
    }
    Err(AuthError::InvalidConfig(
        "no PUBLIC KEY block found in Ed25519 PEM".to_string(),
    ))
}

fn extract_rsa_pkcs1_public_key(pem_bytes: &[u8]) -> Result<Vec<u8>, AuthError> {
    let mut reader = std::io::BufReader::new(pem_bytes);
    for item in rustls_pemfile::read_all(&mut reader) {
        let item = item.map_err(|e| AuthError::InvalidConfig(format!("invalid RSA PEM: {e}")))?;
        if let rustls_pemfile::Item::SubjectPublicKeyInfo(spki) = item {
            return Ok(extract_spki_bitstring(spki.as_ref())?.to_vec());
        }
        if let rustls_pemfile::Item::Pkcs1Key(pkcs1) = item {
            return Ok(pkcs1.secret_pkcs1_der().to_vec());
        }
    }
    Err(AuthError::InvalidConfig(
        "no PUBLIC KEY block found in RSA PEM".to_string(),
    ))
}

/// Extract the inner BIT STRING key bytes from an X.509 SubjectPublicKeyInfo DER envelope.
fn extract_spki_bitstring(der: &[u8]) -> Result<&[u8], AuthError> {
    let (tag, body, rest) = read_der_tlv(der)?;
    if tag != 0x30 || !rest.is_empty() {
        return Err(AuthError::InvalidConfig(
            "invalid SPKI outer SEQUENCE".to_string(),
        ));
    }
    let (alg_tag, _alg_body, after_alg) = read_der_tlv(body)?;
    if alg_tag != 0x30 {
        return Err(AuthError::InvalidConfig(
            "invalid SPKI AlgorithmIdentifier".to_string(),
        ));
    }
    let (bs_tag, bs_body, trailing) = read_der_tlv(after_alg)?;
    if bs_tag != 0x03 || !trailing.is_empty() || bs_body.is_empty() || bs_body[0] != 0 {
        return Err(AuthError::InvalidConfig(
            "invalid SPKI BIT STRING".to_string(),
        ));
    }
    Ok(&bs_body[1..])
}

fn read_der_tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8]), AuthError> {
    if input.len() < 2 {
        return Err(AuthError::InvalidConfig("truncated DER TLV".to_string()));
    }
    let tag = input[0];
    let len_byte = input[1];
    let (len, hdr_len) = if len_byte < 0x80 {
        (usize::from(len_byte), 2usize)
    } else {
        let num_octets = usize::from(len_byte & 0x7f);
        if num_octets == 0 || num_octets > 4 || 2 + num_octets > input.len() {
            return Err(AuthError::InvalidConfig(
                "invalid DER length encoding".to_string(),
            ));
        }
        let mut len = 0usize;
        for &b in &input[2..2 + num_octets] {
            len = (len << 8) | usize::from(b);
        }
        (len, 2 + num_octets)
    };
    let end = hdr_len
        .checked_add(len)
        .ok_or_else(|| AuthError::InvalidConfig("DER length overflow".to_string()))?;
    if end > input.len() {
        return Err(AuthError::InvalidConfig("truncated DER value".to_string()));
    }
    Ok((tag, &input[hdr_len..end], &input[end..]))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
