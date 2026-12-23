use std::collections::BTreeSet;

use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use subtle::ConstantTimeEq;

use crate::config::DigestAlgorithm;
use crate::error::AuthError;

const NONCE_DOMAIN: &str = "crust-auth-digest-nonce-v1";
const OPAQUE_DOMAIN: &str = "crust-auth-digest-opaque-v1";
const MAX_FUTURE_SKEW_SECS: u64 = 60;
/// Accepted Digest responses remembered at once (roughly 20 MB when full).
const MAX_NONCE_USES: usize = 100_000;

/// RFC 7616 / RFC 2617 HTTP Digest `WWW-Authenticate` challenge parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DigestChallenge {
    pub realm: String,
    pub qop: String,
    pub nonce: String,
    pub opaque: String,
    pub algorithm: DigestAlgorithm,
    pub stale: bool,
}

impl DigestChallenge {
    /// Format as an HTTP `WWW-Authenticate` header value.
    pub fn to_header_value(&self) -> String {
        let escaped_realm = escape_quoted(&self.realm);
        let mut out = format!(
            "Digest realm=\"{escaped_realm}\", qop=\"{}\", nonce=\"{}\", opaque=\"{}\", algorithm={}",
            self.qop,
            self.nonce,
            self.opaque,
            self.algorithm.as_rfc_str()
        );
        if self.stale {
            out.push_str(", stale=true");
        }
        out
    }
}

/// Parsed client `Authorization: Digest ...` header parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DigestAuthorization {
    pub username: String,
    pub realm: String,
    pub nonce: String,
    pub uri: String,
    pub response: String,
    pub qop: Option<String>,
    pub nc: Option<String>,
    pub cnonce: Option<String>,
    pub opaque: Option<String>,
    pub algorithm: DigestAlgorithm,
}

impl DigestAuthorization {
    /// Parse an HTTP `Authorization: Digest ...` header value.
    pub fn parse(header_value: &str) -> Result<Self, AuthError> {
        let trimmed = header_value.trim();
        let Some(rest) = strip_digest_scheme(trimmed) else {
            return Err(AuthError::Malformed(
                "Authorization header does not use Digest scheme".to_string(),
            ));
        };

        let mut username: Option<String> = None;
        let mut realm: Option<String> = None;
        let mut nonce: Option<String> = None;
        let mut uri: Option<String> = None;
        let mut response: Option<String> = None;
        let mut qop: Option<String> = None;
        let mut nc: Option<String> = None;
        let mut cnonce: Option<String> = None;
        let mut opaque: Option<String> = None;
        let mut algorithm = DigestAlgorithm::Md5;

        for (key, value) in parse_digest_params(rest)? {
            match key.to_ascii_lowercase().as_str() {
                "username" => username = Some(value),
                "realm" => realm = Some(value),
                "nonce" => nonce = Some(value),
                "uri" => uri = Some(value),
                "response" => response = Some(value),
                "qop" => qop = Some(value),
                "nc" => nc = Some(value),
                "cnonce" => cnonce = Some(value),
                "opaque" => opaque = Some(value),
                "algorithm" => algorithm = DigestAlgorithm::parse_rfc(&value)?,
                _ => {}
            }
        }

        let username = username.ok_or_else(|| {
            AuthError::Malformed("Digest header missing 'username' parameter".to_string())
        })?;
        let realm = realm.ok_or_else(|| {
            AuthError::Malformed("Digest header missing 'realm' parameter".to_string())
        })?;
        let nonce = nonce.ok_or_else(|| {
            AuthError::Malformed("Digest header missing 'nonce' parameter".to_string())
        })?;
        let uri = uri.ok_or_else(|| {
            AuthError::Malformed("Digest header missing 'uri' parameter".to_string())
        })?;
        let response = response.ok_or_else(|| {
            AuthError::Malformed("Digest header missing 'response' parameter".to_string())
        })?;

        if let Some(ref q) = qop {
            if !q.eq_ignore_ascii_case("auth") {
                return Err(AuthError::UnsupportedAlgorithm(format!(
                    "unsupported Digest qop '{q}' (only 'auth' is supported)"
                )));
            }
            if nc.is_none() || cnonce.is_none() {
                return Err(AuthError::Malformed(
                    "Digest header with qop=auth requires both 'nc' and 'cnonce'".to_string(),
                ));
            }
        }

        Ok(Self {
            username,
            realm,
            nonce,
            uri,
            response,
            qop,
            nc,
            cnonce,
            opaque,
            algorithm,
        })
    }
}

/// Accepted `(nonce, nc)` pairs, so that a captured `Authorization` header works only once.
///
/// Bounded: when full, the oldest entry is forgotten and every nonce issued up to that second
/// becomes stale, so forgetting never makes a replay possible.
#[derive(Debug, Default)]
pub(crate) struct NonceUses {
    /// `(issued_at, nonce, nc)`, oldest first.
    used: BTreeSet<(u64, String, u32)>,
    /// Nonces issued at or before this second are stale.
    stale_up_to: u64,
}

impl NonceUses {
    /// Record one use of a response that already verified. A response without `qop` has no `nc`
    /// and counts as `nc = 0`, which makes its nonce single-use.
    pub(crate) fn claim(
        &mut self,
        auth: &DigestAuthorization,
        issued_at: u64,
        now_secs: u64,
        ttl_secs: u64,
    ) -> Result<(), AuthError> {
        self.claim_capped(auth, issued_at, now_secs, ttl_secs, MAX_NONCE_USES)
    }

    fn claim_capped(
        &mut self,
        auth: &DigestAuthorization,
        issued_at: u64,
        now_secs: u64,
        ttl_secs: u64,
        cap: usize,
    ) -> Result<(), AuthError> {
        let nc = match (&auth.qop, &auth.nc) {
            (Some(_), Some(nc)) => u32::from_str_radix(nc, 16)
                .map_err(|_| AuthError::Malformed("Digest 'nc' is not 8 hex digits".to_string()))?,
            _ => 0,
        };
        while let Some(oldest) = self.used.first().map(|u| u.0)
            && (self.used.len() >= cap || now_secs.saturating_sub(oldest) > ttl_secs)
        {
            self.used.pop_first();
            self.stale_up_to = self.stale_up_to.max(oldest);
        }
        if issued_at <= self.stale_up_to || !self.used.insert((issued_at, auth.nonce.clone(), nc)) {
            return Err(AuthError::StaleNonce(
                "digest nonce already used".to_string(),
            ));
        }
        Ok(())
    }
}

/// Stateless HMAC-SHA256 Digest nonce minter and validator.
#[derive(Debug, Clone)]
pub(crate) struct DigestNonceSigner {
    secret: Vec<u8>,
}

impl DigestNonceSigner {
    pub(crate) fn new(secret: Vec<u8>) -> Self {
        Self { secret }
    }

    pub(crate) fn generate_ephemeral() -> Result<Self, AuthError> {
        let mut buf = [0u8; 32];
        SystemRandom::new()
            .fill(&mut buf)
            .map_err(|_| AuthError::InvalidConfig("CSPRNG failure generating nonce key".into()))?;
        Ok(Self {
            secret: buf.to_vec(),
        })
    }

    /// Compute the deterministic 32-char hex `opaque` token for `realm`.
    pub(crate) fn opaque_for_realm(&self, realm: &str) -> String {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.secret);
        let msg = format!("{OPAQUE_DOMAIN}|{realm}");
        let tag = hmac::sign(&key, msg.as_bytes());
        hex::encode(&tag.as_ref()[..16])
    }

    /// Mint a stateless HMAC-SHA256 nonce bound to `realm`, `algorithm`, and `now_secs`.
    pub(crate) fn mint_nonce(
        &self,
        realm: &str,
        algorithm: DigestAlgorithm,
        now_secs: u64,
    ) -> Result<String, AuthError> {
        let mut rnd = [0u8; 8];
        SystemRandom::new()
            .fill(&mut rnd)
            .map_err(|_| AuthError::InvalidConfig("CSPRNG failure generating nonce".into()))?;
        let ts_hex = format!("{now_secs:016x}");
        let rnd_hex = hex::encode(rnd);
        let mac = self.sign_nonce_parts(realm, algorithm, &ts_hex, &rnd_hex);
        Ok(format!("{ts_hex}.{rnd_hex}.{}", hex::encode(mac.as_ref())))
    }

    /// Build a complete RFC 7616 [`DigestChallenge`].
    pub(crate) fn build_challenge(
        &self,
        realm: &str,
        algorithm: DigestAlgorithm,
        stale: bool,
        now_secs: u64,
    ) -> Result<DigestChallenge, AuthError> {
        let nonce = self.mint_nonce(realm, algorithm, now_secs)?;
        let opaque = self.opaque_for_realm(realm);
        Ok(DigestChallenge {
            realm: realm.to_string(),
            qop: "auth".to_string(),
            nonce,
            opaque,
            algorithm,
            stale,
        })
    }

    /// Verify that `nonce` has a valid HMAC for `(realm, algorithm)` and has not expired.
    /// Returns the second it was issued.
    pub(crate) fn verify_nonce(
        &self,
        nonce: &str,
        realm: &str,
        algorithm: DigestAlgorithm,
        now_secs: u64,
        ttl_secs: u64,
    ) -> Result<u64, AuthError> {
        let mut parts = nonce.split('.');
        let Some(ts_hex) = parts.next() else {
            return Err(AuthError::Malformed("malformed digest nonce".to_string()));
        };
        let Some(rnd_hex) = parts.next() else {
            return Err(AuthError::Malformed("malformed digest nonce".to_string()));
        };
        let Some(mac_hex) = parts.next() else {
            return Err(AuthError::Malformed("malformed digest nonce".to_string()));
        };
        if parts.next().is_some() {
            return Err(AuthError::Malformed(
                "malformed digest nonce: trailing segments".to_string(),
            ));
        }

        let mac_bytes = hex::decode(mac_hex)
            .map_err(|_| AuthError::Malformed("malformed digest nonce MAC hex".to_string()))?;

        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.secret);
        let payload = format!(
            "{NONCE_DOMAIN}|{realm}|{}|{ts_hex}|{rnd_hex}",
            algorithm.as_rfc_str()
        );
        hmac::verify(&key, payload.as_bytes(), &mac_bytes)
            .map_err(|_| AuthError::InvalidCredentials("invalid digest nonce MAC".to_string()))?;

        let issued_at = u64::from_str_radix(ts_hex, 16)
            .map_err(|_| AuthError::Malformed("malformed digest nonce timestamp".to_string()))?;

        if issued_at > now_secs.saturating_add(MAX_FUTURE_SKEW_SECS) {
            return Err(AuthError::StaleNonce(
                "digest nonce timestamp is in the future".to_string(),
            ));
        }

        if now_secs.saturating_sub(issued_at) > ttl_secs {
            return Err(AuthError::StaleNonce("digest nonce expired".to_string()));
        }

        Ok(issued_at)
    }

    fn sign_nonce_parts(
        &self,
        realm: &str,
        algorithm: DigestAlgorithm,
        ts_hex: &str,
        rnd_hex: &str,
    ) -> hmac::Tag {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.secret);
        let payload = format!(
            "{NONCE_DOMAIN}|{realm}|{}|{ts_hex}|{rnd_hex}",
            algorithm.as_rfc_str()
        );
        hmac::sign(&key, payload.as_bytes())
    }
}

/// Quality-of-protection (`qop="auth"`) parameters required for RFC 7616 / RFC 2617 responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DigestQop<'a> {
    pub qop: &'a str,
    pub nc: &'a str,
    pub cnonce: &'a str,
}

/// Compute the expected RFC 7616 / RFC 2617 Digest `response` hex string for a known `HA1`.
pub fn compute_digest_response(
    algorithm: DigestAlgorithm,
    ha1_hex: &str,
    method: &str,
    uri: &str,
    nonce: &str,
    qop: Option<DigestQop<'_>>,
) -> String {
    let ha1_lower = ha1_hex.trim().to_ascii_lowercase();
    let ha2_input = format!("{method}:{uri}");
    let ha2 = algorithm.hash_hex(ha2_input.as_bytes());

    let response_input = match qop {
        Some(q) => format!("{ha1_lower}:{nonce}:{}:{}:{}:{ha2}", q.nc, q.cnonce, q.qop),
        None => format!("{ha1_lower}:{nonce}:{ha2}"),
    };

    algorithm.hash_hex(response_input.as_bytes())
}

/// Verify a parsed [`DigestAuthorization`] against a precomputed `HA1` hex digest
/// using constant-time byte comparison.
pub fn verify_digest_response_with_ha1(
    auth: &DigestAuthorization,
    method: &str,
    ha1_hex: &str,
) -> Result<(), AuthError> {
    let qop = match auth.qop.as_deref() {
        Some(q) => {
            let nc = auth.nc.as_deref().ok_or_else(|| {
                AuthError::Malformed("Digest qop requires 'nc' parameter".to_string())
            })?;
            let cnonce = auth.cnonce.as_deref().ok_or_else(|| {
                AuthError::Malformed("Digest qop requires 'cnonce' parameter".to_string())
            })?;
            Some(DigestQop { qop: q, nc, cnonce })
        }
        None => None,
    };

    let expected =
        compute_digest_response(auth.algorithm, ha1_hex, method, &auth.uri, &auth.nonce, qop);

    let provided = auth.response.trim().to_ascii_lowercase();
    let expected_bytes = hex::decode(&expected)
        .map_err(|_| AuthError::InvalidConfig("internal digest hex encoding error".to_string()))?;
    let provided_bytes = hex::decode(&provided)
        .map_err(|_| AuthError::InvalidCredentials("invalid digest response hex".to_string()))?;

    if expected_bytes.len() != provided_bytes.len()
        || !bool::from(expected_bytes.as_slice().ct_eq(provided_bytes.as_slice()))
    {
        return Err(AuthError::InvalidCredentials(
            "HTTP Digest response mismatch".to_string(),
        ));
    }

    Ok(())
}

fn strip_digest_scheme(input: &str) -> Option<&str> {
    let prefix = input.get(..6)?;
    if !prefix.eq_ignore_ascii_case("digest") {
        return None;
    }
    let after = input.get(6..)?;
    if after.is_empty() || !after.as_bytes()[0].is_ascii_whitespace() {
        return None;
    }
    Some(after.trim_start())
}

fn parse_digest_params(input: &str) -> Result<Vec<(String, String)>, AuthError> {
    let mut out = Vec::new();
    let mut chars = input.char_indices().peekable();

    loop {
        while let Some(&(_, ch)) = chars.peek() {
            if ch.is_ascii_whitespace() || ch == ',' {
                chars.next();
            } else {
                break;
            }
        }
        let Some(&(key_start, _)) = chars.peek() else {
            break;
        };

        let mut key_end = key_start;
        while let Some(&(idx, ch)) = chars.peek() {
            if ch == '=' || ch.is_ascii_whitespace() {
                break;
            }
            key_end = idx + ch.len_utf8();
            chars.next();
        }
        let key = input[key_start..key_end].trim();
        if key.is_empty() {
            return Err(AuthError::Malformed(
                "empty parameter name in Digest header".to_string(),
            ));
        }

        while let Some(&(_, ch)) = chars.peek() {
            if ch.is_ascii_whitespace() {
                chars.next();
            } else {
                break;
            }
        }
        match chars.next() {
            Some((_, '=')) => {}
            _ => {
                return Err(AuthError::Malformed(format!(
                    "expected '=' after Digest parameter '{key}'"
                )));
            }
        }
        while let Some(&(_, ch)) = chars.peek() {
            if ch.is_ascii_whitespace() {
                chars.next();
            } else {
                break;
            }
        }

        let value = match chars.peek().copied() {
            Some((_, '"')) => {
                chars.next();
                let mut val = String::new();
                let mut closed = false;
                while let Some((_, ch)) = chars.next() {
                    if ch == '\\' {
                        if let Some((_, esc)) = chars.next() {
                            val.push(esc);
                        } else {
                            return Err(AuthError::Malformed(
                                "unterminated escape in Digest quoted string".to_string(),
                            ));
                        }
                    } else if ch == '"' {
                        closed = true;
                        break;
                    } else {
                        val.push(ch);
                    }
                }
                if !closed {
                    return Err(AuthError::Malformed(format!(
                        "unterminated quoted value for Digest parameter '{key}'"
                    )));
                }
                val
            }
            Some((val_start, _)) => {
                let mut val_end = val_start;
                while let Some(&(idx, ch)) = chars.peek() {
                    if ch == ',' || ch.is_ascii_whitespace() {
                        break;
                    }
                    val_end = idx + ch.len_utf8();
                    chars.next();
                }
                input[val_start..val_end].to_string()
            }
            None => {
                return Err(AuthError::Malformed(format!(
                    "missing value for Digest parameter '{key}'"
                )));
            }
        };

        out.push((key.to_string(), value));
    }

    Ok(out)
}

fn escape_quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if ch == '"' || ch == '\\' {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn used(nonce: &str, nc: &str) -> DigestAuthorization {
        DigestAuthorization::parse(&format!(
            "Digest username=\"u\", realm=\"r\", nonce=\"{nonce}\", uri=\"/\", response=\"00\", \
             qop=auth, nc={nc}, cnonce=\"c\""
        ))
        .unwrap()
    }

    #[test]
    fn a_forgotten_nonce_is_stale_not_reusable() {
        let mut uses = NonceUses::default();
        for (nonce, issued_at) in [("a", 10), ("b", 11), ("c", 12)] {
            uses.claim_capped(&used(nonce, "00000001"), issued_at, 12, 300, 2)
                .unwrap();
        }
        assert_eq!(uses.used.len(), 2);
        for nc in ["00000001", "00000002"] {
            assert!(matches!(
                uses.claim_capped(&used("a", nc), 10, 12, 300, 3),
                Err(AuthError::StaleNonce(_))
            ));
        }
        // Expired entries go too, and stay unusable if the lifetime is raised later.
        uses.claim_capped(&used("d", "00000001"), 400, 400, 300, 9)
            .unwrap();
        assert_eq!(uses.used.len(), 1);
        assert!(uses.claim(&used("c", "00000001"), 12, 400, 9_000).is_err());
    }
}
