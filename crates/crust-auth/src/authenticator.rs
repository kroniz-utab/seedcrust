use std::fs;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use ring::digest::SHA256;
use ring::hmac;
use subtle::ConstantTimeEq;

use crate::config::{
    AuthConfig, DEFAULT_DIGEST_REALM, DigestAlgorithm, ParsedCredential, compute_digest_ha1,
    parse_htdigest, parse_password_credential, resolve_secret_bytes,
};
use crate::digest::{
    DigestAuthorization, DigestChallenge, DigestNonceSigner, NonceUses,
    verify_digest_response_with_ha1,
};
use crate::eida::{
    EidaCredentials, derive_eida_digest_ha1, mint_eida_digest_credentials, verify_eida_digest_ha1,
};
use crate::error::AuthError;
use crate::glob_match;
use crate::jwt::JwtVerifier;

/// Authenticated session identity and station permissions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthIdentity {
    pub subject: String,
    pub allow_stations: Vec<String>,
    pub email: Option<String>,
    pub groups: Vec<String>,
}

impl AuthIdentity {
    /// Construct an [`AuthIdentity`] from a subject and station glob allow-list.
    pub fn new(subject: impl Into<String>, allow_stations: Vec<String>) -> Self {
        Self {
            subject: subject.into(),
            allow_stations,
            email: None,
            groups: Vec::new(),
        }
    }

    /// Return `true` if this identity is permitted to access `station_id`.
    ///
    /// An empty `allow_stations` list grants access to all stations allowed by server Scope.
    pub fn allows_station(&self, station_id: &str) -> bool {
        if self.allow_stations.is_empty() {
            return true;
        }
        self.allow_stations
            .iter()
            .any(|pat| glob_match(station_id, pat))
    }
}

#[derive(Debug, Clone)]
struct StoredUser {
    username: String,
    credential: ParsedCredential,
    allow_stations: Vec<String>,
}

/// Protocol-agnostic authenticator supporting SHA-256 userpass, RFC 7616 HTTP Digest,
/// JWT (static PEM/HS256 + async OIDC/JWKS), and opt-in stateless HMAC EIDA Auth Bridge.
#[derive(Debug, Clone)]
pub struct Authenticator {
    require_auth: bool,
    restricted_stations: Vec<String>,
    users: Vec<StoredUser>,
    digest_realm: String,
    digest_algorithm: DigestAlgorithm,
    digest_nonce_ttl_secs: u64,
    nonce_signer: DigestNonceSigner,
    nonce_uses: Arc<Mutex<NonceUses>>,
    pub(crate) jwt: JwtVerifier,
    eida_secret: Option<Vec<u8>>,
    eida_token_ttl_secs: u64,
}

impl Authenticator {
    /// Build an [`Authenticator`] from `require_auth` and [`AuthConfig`].
    pub fn from_config(require_auth: bool, cfg: &AuthConfig) -> Result<Self, AuthError> {
        let mut raw_users = cfg.users.clone();
        if !cfg.htdigest_path.trim().is_empty() {
            let content = fs::read_to_string(cfg.htdigest_path.trim()).map_err(|e| {
                AuthError::InvalidConfig(format!(
                    "failed to read htdigest file '{}': {e}",
                    cfg.htdigest_path
                ))
            })?;
            raw_users.extend(parse_htdigest(&content)?);
        }

        let mut users = Vec::with_capacity(raw_users.len());
        for entry in &raw_users {
            if entry.username.is_empty() {
                return Err(AuthError::InvalidConfig(
                    "auth user entry has empty username".to_string(),
                ));
            }
            let credential = parse_password_credential(&entry.password_hash)?;
            users.push(StoredUser {
                username: entry.username.clone(),
                credential,
                allow_stations: entry.allow_stations.clone(),
            });
        }

        let digest_realm = if cfg.digest_realm.trim().is_empty() {
            DEFAULT_DIGEST_REALM.to_string()
        } else {
            cfg.digest_realm.trim().to_string()
        };

        let eida_secret = if cfg.eida_auth_enabled {
            let resolved = resolve_secret_bytes(
                &cfg.eida_hmac_secret,
                &cfg.eida_hmac_secret_env,
                "eida_hmac_secret",
            )?;
            let Some(secret) = resolved else {
                return Err(AuthError::InvalidConfig(
                    "eida_auth_enabled is true but neither eida_hmac_secret nor eida_hmac_secret_env is configured".to_string(),
                ));
            };
            if cfg.eida_token_ttl_secs == 0 {
                return Err(AuthError::InvalidConfig(
                    "eida_token_ttl_secs must be greater than zero".to_string(),
                ));
            }
            Some(secret)
        } else {
            None
        };

        let nonce_secret =
            resolve_secret_bytes(&cfg.digest_nonce_secret, "", "digest_nonce_secret")?;
        let nonce_signer = match nonce_secret {
            Some(secret) => DigestNonceSigner::new(secret),
            None => match eida_secret.as_deref() {
                Some(eida_key) => {
                    let key = hmac::Key::new(hmac::HMAC_SHA256, eida_key);
                    let derived = hmac::sign(&key, b"crust-auth:derived-digest-nonce-key");
                    DigestNonceSigner::new(derived.as_ref().to_vec())
                }
                None => DigestNonceSigner::generate_ephemeral()?,
            },
        };

        let jwt = JwtVerifier::from_config(cfg)?;

        Ok(Self {
            require_auth,
            restricted_stations: cfg.restricted_stations.clone(),
            users,
            digest_realm,
            digest_algorithm: cfg.digest_algorithm,
            digest_nonce_ttl_secs: cfg.digest_nonce_ttl_secs.max(1),
            nonce_signer,
            nonce_uses: Arc::default(),
            jwt,
            eida_secret,
            eida_token_ttl_secs: cfg.eida_token_ttl_secs,
        })
    }

    /// Keep `previous`'s record of used Digest nonces. Call this on a config reload: with a
    /// configured nonce secret, nonces issued before the reload stay valid.
    #[must_use]
    pub fn with_nonce_uses_of(mut self, previous: &Self) -> Self {
        self.nonce_uses = Arc::clone(&previous.nonce_uses);
        self
    }

    pub fn require_auth(&self) -> bool {
        self.require_auth
    }

    pub fn supports_userpass(&self) -> bool {
        !self.users.is_empty()
    }

    pub fn supports_digest(&self) -> bool {
        self.eida_secret.is_some()
            || self
                .users
                .iter()
                .any(|u| matches!(u.credential, ParsedCredential::DigestHa1 { .. }))
    }

    pub fn supports_jwt(&self) -> bool {
        self.jwt.is_configured()
    }

    pub fn supports_eida_auth(&self) -> bool {
        self.eida_secret.is_some()
    }

    pub fn digest_realm(&self) -> &str {
        &self.digest_realm
    }

    pub fn is_station_restricted(&self, station_id: &str) -> bool {
        self.restricted_stations
            .iter()
            .any(|pat| glob_match(station_id, pat))
    }

    /// Check if an optional authenticated identity may access `station_id`.
    pub fn allows_station(&self, identity: Option<&AuthIdentity>, station_id: &str) -> bool {
        match identity {
            Some(id) => id.allows_station(station_id),
            None => !self.require_auth && !self.is_station_restricted(station_id),
        }
    }

    /// Verify a plaintext `username` and `password` against configured users.
    pub fn verify_userpass(
        &self,
        username: &str,
        password: &str,
    ) -> Result<AuthIdentity, AuthError> {
        // Constant-time sweep across all entries so username timing does not leak trivially.
        let mut matched: Option<&StoredUser> = None;
        for user in &self.users {
            let user_match = user.username.as_bytes().ct_eq(username.as_bytes());
            let cred_match = match &user.credential {
                ParsedCredential::Sha256 {
                    salt,
                    expected_sha256,
                } => {
                    let mut ctx = ring::digest::Context::new(&SHA256);
                    if let Some(salt_str) = salt {
                        ctx.update(salt_str.as_bytes());
                    }
                    ctx.update(password.as_bytes());
                    let computed = ctx.finish();
                    computed.as_ref().ct_eq(expected_sha256)
                }
                ParsedCredential::DigestHa1 {
                    algorithm,
                    realm,
                    ha1_hex,
                } => {
                    let computed = compute_digest_ha1(*algorithm, username, realm, password);
                    computed.as_bytes().ct_eq(ha1_hex.as_bytes())
                }
            };
            if bool::from(user_match & cred_match) {
                matched = Some(user);
            }
        }

        match matched {
            Some(user) => Ok(AuthIdentity::new(
                user.username.clone(),
                user.allow_stations.clone(),
            )),
            None => Err(AuthError::InvalidCredentials(
                "invalid username or password".to_string(),
            )),
        }
    }

    /// Verify a compact JWT (`HS256`, `EdDSA`, or `RS256`) against static keys and cached JWKS.
    pub fn verify_jwt(&self, token: &str) -> Result<AuthIdentity, AuthError> {
        self.verify_jwt_at(token, current_unix_secs())
    }

    /// Deterministic clock variant of [`Self::verify_jwt`].
    pub fn verify_jwt_at(&self, token: &str, now_secs: u64) -> Result<AuthIdentity, AuthError> {
        self.jwt.verify(token, now_secs)
    }

    /// Refresh OIDC discovery documents and JWKS key caches asynchronously without blocking
    /// the Tokio runtime. Respects `jwt_jwks_update_min_secs` rate limiting.
    pub async fn refresh_jwks(&self) -> Result<usize, AuthError> {
        self.jwt.refresh_jwks(current_unix_secs(), false).await
    }

    /// Force an immediate asynchronous JWKS refresh bypassing `jwt_jwks_update_min_secs`.
    pub async fn force_refresh_jwks(&self) -> Result<usize, AuthError> {
        self.jwt.refresh_jwks(current_unix_secs(), true).await
    }

    /// Return `true` when OIDC/JWKS endpoints are configured and the cache is uninitialized
    /// or older than `jwt_jwks_update_max_secs`.
    pub fn jwks_needs_refresh(&self) -> bool {
        self.jwt.jwks_needs_refresh(current_unix_secs())
    }

    /// Return the number of currently cached JWKS verification keys.
    pub fn cached_jwks_key_count(&self) -> usize {
        self.jwt.cached_jwks_key_count()
    }

    /// Build a stateless RFC 7616 HTTP Digest `WWW-Authenticate` challenge.
    pub fn digest_challenge(
        &self,
        algorithm: Option<DigestAlgorithm>,
        stale: bool,
    ) -> Result<DigestChallenge, AuthError> {
        self.digest_challenge_at(algorithm, stale, current_unix_secs())
    }

    /// Deterministic clock variant of [`Self::digest_challenge`].
    pub fn digest_challenge_at(
        &self,
        algorithm: Option<DigestAlgorithm>,
        stale: bool,
        now_secs: u64,
    ) -> Result<DigestChallenge, AuthError> {
        let alg = algorithm.unwrap_or(self.digest_algorithm);
        self.nonce_signer
            .build_challenge(&self.digest_realm, alg, stale, now_secs)
    }

    /// Verify an HTTP `Authorization: Digest ...` header for `method` and `request_uri`.
    ///
    /// Each `(nonce, nc)` is accepted once, so call this once per request.
    pub fn verify_digest(
        &self,
        authorization_header: &str,
        method: &str,
        request_uri: &str,
    ) -> Result<AuthIdentity, AuthError> {
        self.verify_digest_at(
            authorization_header,
            method,
            request_uri,
            current_unix_secs(),
        )
    }

    /// Deterministic clock variant of [`Self::verify_digest`].
    pub fn verify_digest_at(
        &self,
        authorization_header: &str,
        method: &str,
        request_uri: &str,
        now_secs: u64,
    ) -> Result<AuthIdentity, AuthError> {
        let parsed = DigestAuthorization::parse(authorization_header)?;

        if parsed.realm != self.digest_realm {
            return Err(AuthError::InvalidCredentials(
                "HTTP Digest realm mismatch".to_string(),
            ));
        }

        if !request_uri.is_empty() && parsed.uri != request_uri {
            return Err(AuthError::InvalidCredentials(
                "HTTP Digest uri mismatch".to_string(),
            ));
        }

        if let Some(ref provided_opaque) = parsed.opaque {
            let expected_opaque = self.nonce_signer.opaque_for_realm(&self.digest_realm);
            if !bool::from(provided_opaque.as_bytes().ct_eq(expected_opaque.as_bytes())) {
                return Err(AuthError::InvalidCredentials(
                    "HTTP Digest opaque mismatch".to_string(),
                ));
            }
        }

        let issued_at = self.nonce_signer.verify_nonce(
            &parsed.nonce,
            &self.digest_realm,
            parsed.algorithm,
            now_secs,
            self.digest_nonce_ttl_secs,
        )?;

        // 1. Check static precomputed Digest HA1 users in constant-time sweep.
        let mut matched_static: Option<(&StoredUser, &str)> = None;
        for user in &self.users {
            if let ParsedCredential::DigestHa1 {
                algorithm,
                realm,
                ha1_hex,
            } = &user.credential
            {
                let user_ok = user.username.as_bytes().ct_eq(parsed.username.as_bytes());
                let realm_ok = realm.as_bytes().ct_eq(parsed.realm.as_bytes());
                let alg_ok = subtle::Choice::from(u8::from(*algorithm == parsed.algorithm));
                if bool::from(user_ok & realm_ok & alg_ok) {
                    matched_static = Some((user, ha1_hex.as_str()));
                }
            }
        }

        if let Some((user, ha1_hex)) = matched_static {
            verify_digest_response_with_ha1(&parsed, method, ha1_hex)?;
            self.claim_nonce(&parsed, issued_at, now_secs)?;
            return Ok(AuthIdentity::new(
                user.username.clone(),
                user.allow_stations.clone(),
            ));
        }

        // 2. Fallback to opt-in stateless HMAC EIDA Auth Bridge credentials.
        if let Some(secret) = self.eida_secret.as_deref() {
            let (identity, expected_ha1) = derive_eida_digest_ha1(
                secret,
                &parsed.username,
                &self.digest_realm,
                parsed.algorithm,
                now_secs,
            )?;
            verify_digest_response_with_ha1(&parsed, method, &expected_ha1)?;
            self.claim_nonce(&parsed, issued_at, now_secs)?;
            return Ok(identity);
        }

        Err(AuthError::InvalidCredentials(
            "unknown HTTP Digest username or credentials".to_string(),
        ))
    }

    fn claim_nonce(
        &self,
        auth: &DigestAuthorization,
        issued_at: u64,
        now_secs: u64,
    ) -> Result<(), AuthError> {
        self.nonce_uses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .claim(auth, issued_at, now_secs, self.digest_nonce_ttl_secs)
    }

    /// Mint short-lived stateless HMAC EIDA Auth Bridge Digest credentials.
    pub fn mint_eida_digest_credentials(
        &self,
        subject: &str,
        allow_stations: Vec<String>,
        ttl_secs: Option<u64>,
    ) -> Result<EidaCredentials, AuthError> {
        self.mint_eida_digest_credentials_at(subject, allow_stations, ttl_secs, current_unix_secs())
    }

    /// Deterministic clock variant of [`Self::mint_eida_digest_credentials`].
    pub fn mint_eida_digest_credentials_at(
        &self,
        subject: &str,
        allow_stations: Vec<String>,
        ttl_secs: Option<u64>,
        now_secs: u64,
    ) -> Result<EidaCredentials, AuthError> {
        let secret = self.eida_secret.as_deref().ok_or_else(|| {
            AuthError::NotConfigured("EIDA Auth Bridge is not enabled".to_string())
        })?;
        let ttl = ttl_secs
            .unwrap_or(self.eida_token_ttl_secs)
            .min(self.eida_token_ttl_secs);
        mint_eida_digest_credentials(
            secret,
            subject,
            allow_stations,
            &self.digest_realm,
            ttl,
            now_secs,
        )
    }

    /// Verify a stateless EIDA Auth Bridge username and precomputed `HA1` hex digest.
    pub fn verify_eida_digest_ha1(
        &self,
        username: &str,
        algorithm: DigestAlgorithm,
        provided_ha1_hex: &str,
    ) -> Result<AuthIdentity, AuthError> {
        self.verify_eida_digest_ha1_at(username, algorithm, provided_ha1_hex, current_unix_secs())
    }

    /// Deterministic clock variant of [`Self::verify_eida_digest_ha1`].
    pub fn verify_eida_digest_ha1_at(
        &self,
        username: &str,
        algorithm: DigestAlgorithm,
        provided_ha1_hex: &str,
        now_secs: u64,
    ) -> Result<AuthIdentity, AuthError> {
        let secret = self.eida_secret.as_deref().ok_or_else(|| {
            AuthError::NotConfigured("EIDA Auth Bridge is not enabled".to_string())
        })?;
        verify_eida_digest_ha1(
            secret,
            username,
            &self.digest_realm,
            algorithm,
            provided_ha1_hex,
            now_secs,
        )
    }
}

fn current_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
