use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use crust_slink_proto::{AuthCredentials, glob_match};
use ring::digest::{SHA256, digest};
use ring::hmac;
use ring::signature::{ED25519, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use serde::Deserialize;
use subtle::ConstantTimeEq;

use crate::config::AuthConfig;

/// Authenticated session identity and station permissions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthIdentity {
    pub subject: String,
    pub allow_stations: Vec<String>,
}

impl AuthIdentity {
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
struct HashedUser {
    username: String,
    salt: Option<String>,
    expected_sha256: [u8; 32],
    allow_stations: Vec<String>,
}

#[derive(Debug, Clone)]
struct JwtVerifier {
    hs256_secret: Option<Vec<u8>>,
    eddsa_pubkey: Option<Vec<u8>>,
    rs256_pubkey_der: Option<Vec<u8>>,
    issuer: Option<String>,
    audience: Option<String>,
}

/// Server-side `AUTH USERPASS` and `AUTH JWT` verifier.
#[derive(Debug, Clone)]
pub struct Authenticator {
    require_auth: bool,
    restricted_stations: Vec<String>,
    users: Vec<HashedUser>,
    jwt: JwtVerifier,
}

impl Authenticator {
    pub fn from_config(require_auth: bool, cfg: &AuthConfig) -> Result<Self, String> {
        let mut users = Vec::with_capacity(cfg.users.len());
        for entry in &cfg.users {
            if entry.username.is_empty() {
                return Err("auth user entry has empty username".to_string());
            }
            let (salt, expected_sha256) = parse_password_hash(&entry.password_hash)?;
            users.push(HashedUser {
                username: entry.username.clone(),
                salt,
                expected_sha256,
                allow_stations: entry.allow_stations.clone(),
            });
        }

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

        Ok(Self {
            require_auth,
            restricted_stations: cfg.restricted_stations.clone(),
            users,
            jwt: JwtVerifier {
                hs256_secret,
                eddsa_pubkey,
                rs256_pubkey_der,
                issuer: non_empty(&cfg.jwt_issuer),
                audience: non_empty(&cfg.jwt_audience),
            },
        })
    }

    pub fn require_auth(&self) -> bool {
        self.require_auth
    }

    pub fn supports_userpass(&self) -> bool {
        !self.users.is_empty()
    }

    pub fn supports_jwt(&self) -> bool {
        self.jwt.hs256_secret.is_some()
            || self.jwt.eddsa_pubkey.is_some()
            || self.jwt.rs256_pubkey_der.is_some()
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

    pub fn verify(&self, creds: &AuthCredentials) -> Result<AuthIdentity, String> {
        match creds {
            AuthCredentials::UserPass { username, password } => {
                self.verify_userpass(username, password)
            }
            AuthCredentials::Jwt(token) => self.verify_jwt(token),
        }
    }

    fn verify_userpass(&self, username: &str, password: &str) -> Result<AuthIdentity, String> {
        // Constant-time lookup across all entries so username timing does not leak trivially.
        let mut matched: Option<&HashedUser> = None;
        for user in &self.users {
            let user_match = user.username.as_bytes().ct_eq(username.as_bytes());
            let mut ctx = ring::digest::Context::new(&SHA256);
            if let Some(salt) = &user.salt {
                ctx.update(salt.as_bytes());
            }
            ctx.update(password.as_bytes());
            let computed = ctx.finish();
            let hash_match = computed.as_ref().ct_eq(&user.expected_sha256);
            if bool::from(user_match & hash_match) {
                matched = Some(user);
            }
        }
        match matched {
            Some(user) => Ok(AuthIdentity {
                subject: user.username.clone(),
                allow_stations: user.allow_stations.clone(),
            }),
            None => Err("invalid username or password".to_string()),
        }
    }

    fn verify_jwt(&self, token: &str) -> Result<AuthIdentity, String> {
        let mut parts = token.split('.');
        let header_b64 = parts
            .next()
            .ok_or_else(|| "malformed JWT: missing header".to_string())?;
        let payload_b64 = parts
            .next()
            .ok_or_else(|| "malformed JWT: missing payload".to_string())?;
        let sig_b64 = parts
            .next()
            .ok_or_else(|| "malformed JWT: missing signature".to_string())?;
        if parts.next().is_some() {
            return Err("malformed JWT: extra segments".to_string());
        }

        let header_bytes = URL_SAFE_NO_PAD
            .decode(header_b64)
            .map_err(|_| "invalid JWT header base64url".to_string())?;
        let header: JwtHeader = serde_json::from_slice(&header_bytes)
            .map_err(|_| "invalid JWT header JSON".to_string())?;

        let sig_bytes = URL_SAFE_NO_PAD
            .decode(sig_b64)
            .map_err(|_| "invalid JWT signature base64url".to_string())?;
        let signing_input = format!("{header_b64}.{payload_b64}");

        match header.alg.as_str() {
            "HS256" => {
                let secret = self
                    .jwt
                    .hs256_secret
                    .as_deref()
                    .ok_or_else(|| "HS256 JWT verification is not configured".to_string())?;
                let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
                hmac::verify(&key, signing_input.as_bytes(), &sig_bytes)
                    .map_err(|_| "invalid HS256 JWT signature".to_string())?;
            }
            "EdDSA" => {
                let pubkey = self
                    .jwt
                    .eddsa_pubkey
                    .as_deref()
                    .ok_or_else(|| "EdDSA JWT verification is not configured".to_string())?;
                UnparsedPublicKey::new(&ED25519, pubkey)
                    .verify(signing_input.as_bytes(), &sig_bytes)
                    .map_err(|_| "invalid EdDSA JWT signature".to_string())?;
            }
            "RS256" => {
                let pubkey = self
                    .jwt
                    .rs256_pubkey_der
                    .as_deref()
                    .ok_or_else(|| "RS256 JWT verification is not configured".to_string())?;
                UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, pubkey)
                    .verify(signing_input.as_bytes(), &sig_bytes)
                    .map_err(|_| "invalid RS256 JWT signature".to_string())?;
            }
            other => {
                return Err(format!("unsupported JWT algorithm '{other}'"));
            }
        }

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|_| "invalid JWT payload base64url".to_string())?;
        let claims: JwtClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|_| "invalid JWT claims JSON".to_string())?;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        if let Some(exp) = claims.exp
            && now >= exp
        {
            return Err("JWT token expired".to_string());
        }
        if let Some(nbf) = claims.nbf
            && now < nbf
        {
            return Err("JWT token not yet valid".to_string());
        }
        if let Some(expected_iss) = &self.jwt.issuer
            && claims.iss.as_deref() != Some(expected_iss.as_str())
        {
            return Err("JWT issuer mismatch".to_string());
        }
        if let Some(expected_aud) = &self.jwt.audience {
            let aud_ok = match &claims.aud {
                Some(JwtAudience::Single(s)) => s == expected_aud,
                Some(JwtAudience::Many(list)) => list.iter().any(|s| s == expected_aud),
                None => false,
            };
            if !aud_ok {
                return Err("JWT audience mismatch".to_string());
            }
        }

        Ok(AuthIdentity {
            subject: claims.sub.unwrap_or_else(|| "jwt-client".to_string()),
            allow_stations: claims.stations.unwrap_or_default(),
        })
    }
}

/// Compute a `sha256:<hex>` digest string suitable for `[[auth.users]]` `password_hash`.
pub fn hash_password_sha256(password: &str) -> String {
    let d = digest(&SHA256, password.as_bytes());
    let mut hex = String::with_capacity(7 + 64);
    hex.push_str("sha256:");
    for b in d.as_ref() {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

#[derive(Debug, Deserialize)]
struct JwtHeader {
    alg: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum JwtAudience {
    Single(String),
    Many(Vec<String>),
}

#[derive(Debug, Deserialize)]
struct JwtClaims {
    sub: Option<String>,
    iss: Option<String>,
    aud: Option<JwtAudience>,
    exp: Option<u64>,
    nbf: Option<u64>,
    stations: Option<Vec<String>>,
}

fn non_empty(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

fn load_pem_source(inline_pem: &str, path: &str) -> Result<Option<Vec<u8>>, String> {
    if !inline_pem.trim().is_empty() {
        return Ok(Some(inline_pem.as_bytes().to_vec()));
    }
    if !path.trim().is_empty() {
        let bytes = fs::read(path).map_err(|e| format!("failed to read PEM file '{path}': {e}"))?;
        return Ok(Some(bytes));
    }
    Ok(None)
}

fn parse_password_hash(raw: &str) -> Result<(Option<String>, [u8; 32]), String> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("sha256$") {
        let Some((salt, hex)) = rest.split_once('$') else {
            return Err("salted hash must have format sha256$<salt>$<hex>".to_string());
        };
        return Ok((Some(salt.to_string()), decode_hex_32(hex)?));
    }
    let hex = trimmed.strip_prefix("sha256:").unwrap_or(trimmed);
    Ok((None, decode_hex_32(hex)?))
}

fn decode_hex_32(hex: &str) -> Result<[u8; 32], String> {
    if hex.len() != 64 {
        return Err(format!(
            "expected 64-char SHA-256 hex digest, got {} chars",
            hex.len()
        ));
    }
    let mut out = [0u8; 32];
    for (idx, chunk) in hex.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let s = std::str::from_utf8(chunk).map_err(|_| "invalid hex digest".to_string())?;
        out[idx] =
            u8::from_str_radix(s, 16).map_err(|_| format!("invalid hex byte '{s}' in digest"))?;
    }
    Ok(out)
}

fn extract_ed25519_public_key(pem_bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut reader = std::io::BufReader::new(pem_bytes);
    for item in rustls_pemfile::read_all(&mut reader) {
        let item = item.map_err(|e| format!("invalid Ed25519 PEM: {e}"))?;
        if let rustls_pemfile::Item::SubjectPublicKeyInfo(spki) = item {
            let raw = extract_spki_bitstring(spki.as_ref())?;
            if raw.len() != 32 {
                return Err(format!(
                    "expected 32-byte Ed25519 public key, got {} bytes",
                    raw.len()
                ));
            }
            return Ok(raw.to_vec());
        }
    }
    Err("no PUBLIC KEY block found in Ed25519 PEM".to_string())
}

fn extract_rsa_pkcs1_public_key(pem_bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut reader = std::io::BufReader::new(pem_bytes);
    for item in rustls_pemfile::read_all(&mut reader) {
        let item = item.map_err(|e| format!("invalid RSA PEM: {e}"))?;
        if let rustls_pemfile::Item::SubjectPublicKeyInfo(spki) = item {
            return Ok(extract_spki_bitstring(spki.as_ref())?.to_vec());
        }
        if let rustls_pemfile::Item::Pkcs1Key(pkcs1) = item {
            return Ok(pkcs1.secret_pkcs1_der().to_vec());
        }
    }
    Err("no PUBLIC KEY block found in RSA PEM".to_string())
}

/// Extract the inner BIT STRING key bytes from an X.509 SubjectPublicKeyInfo DER envelope.
fn extract_spki_bitstring(der: &[u8]) -> Result<&[u8], String> {
    let (tag, body, rest) = read_der_tlv(der)?;
    if tag != 0x30 || !rest.is_empty() {
        return Err("invalid SPKI outer SEQUENCE".to_string());
    }
    let (alg_tag, _alg_body, after_alg) = read_der_tlv(body)?;
    if alg_tag != 0x30 {
        return Err("invalid SPKI AlgorithmIdentifier".to_string());
    }
    let (bs_tag, bs_body, trailing) = read_der_tlv(after_alg)?;
    if bs_tag != 0x03 || !trailing.is_empty() || bs_body.is_empty() || bs_body[0] != 0 {
        return Err("invalid SPKI BIT STRING".to_string());
    }
    Ok(&bs_body[1..])
}

fn read_der_tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8]), String> {
    if input.len() < 2 {
        return Err("truncated DER TLV".to_string());
    }
    let tag = input[0];
    let len_byte = input[1];
    let (len, hdr_len) = if len_byte < 0x80 {
        (usize::from(len_byte), 2usize)
    } else {
        let num_octets = usize::from(len_byte & 0x7f);
        if num_octets == 0 || num_octets > 4 || 2 + num_octets > input.len() {
            return Err("invalid DER length encoding".to_string());
        }
        let mut len = 0usize;
        for &b in &input[2..2 + num_octets] {
            len = (len << 8) | usize::from(b);
        }
        (len, 2 + num_octets)
    };
    let end = hdr_len
        .checked_add(len)
        .ok_or_else(|| "DER length overflow".to_string())?;
    if end > input.len() {
        return Err("truncated DER value".to_string());
    }
    Ok((tag, &input[hdr_len..end], &input[end..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::UserPassEntry;
    use base64::engine::general_purpose::STANDARD;
    use ring::rand::SystemRandom;
    use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};

    #[test]
    fn salted_userpass_and_rs256_jwt_verification() {
        let salt = "salty";
        let mut ctx = ring::digest::Context::new(&SHA256);
        ctx.update(salt.as_bytes());
        ctx.update(b"hunter2");
        let digest_bytes = ctx.finish();
        let mut hex = String::new();
        for b in digest_bytes.as_ref() {
            hex.push_str(&format!("{b:02x}"));
        }

        let pkcs8_b64 = "MIIEowIBAAKCAQEA4srZSoAYbx93nwbWgHvq5WcS4jM44wXXZsWlcvIrVGCja2+hCE4g+N57IHppMZi5bsY7rW+EF/eNjH/OMHSkIC661CIPEt5lBR6hwsgSvzpbJR+LuiuCM2g0kh+iLwW6deL4AC2X+2xOz1/NVyXZyx6zD5D3gTxlL94Aod7lzw0T/RN2pHPsGklC2NnRmenGPwAx8k9CTGcAEQTBqOaw7AxA4jHsnWx4MKs6Q3c4hT7GVumefqfsJcSH7hcddcgX/937Rtyi2yQcyaj8c+Sk7fBNBFEoHZLFNXAfn+d+nM4YRMUzCRoOHYaAxVOEKZRKkllbs9tdn49+w6OEQNQPcQIDAQABAoIBAADBidGgwjhcE8K9N5AaN4OBuMnLDC+QwI2I84iS5J+M6qcTobgf1b/nKjnGweMlki+bnSlQYR5qAD52H2fnJTymfm2cEdsPg2T2X+lnLbyNloOG93XO0IWQSBjZItBnDCcTQARBvECQYBB65+BDGD071W5w2kWQe6SJAabd0dFczbmHYoFLcSxzClbdsiVav0+kesacThuVRDCPwzI9nvmV5rUDdu1VOqudYTtN8orZ13HAu2EVdgMS7tggsdKUd3PwvONHvw45XGyfNNhZ01DnJkM+EwoRQeJTtrzVWRS7rx+7xAoNQDGvlRFcqMLwibvgjdYlQOa12y207ioA2sECgYEA9YLHEWeaaXVP7tsZOdezyjEcJB55nOkuGPrJbJO9SI/8PKUGBd1oK0A06F3FUGKAfboliNNLaE/ID3JREtLKoA6XM6NGWkMGQQwYWAjZbgxr7Oq2T59qoKMU2s1LF51LdM86Ydlb/a9t/jeDJQn1p+CF5BqJ/hyqQUPSZMGuDrkCgYEA7HtXhuR6v6CVMPJiNaiiaq84UwO0nmjglKMjehugIc8zX+VRx/lAhwJe/FW+beEkHm8X6LtUMzbDdemaqjogWYunJayv53KFd5w/8ZKlbGYqp9Lm1sOmDSdpkTVBLhwQrBwlSvST+1Vv+xSoJrjaY7ZBA8lBnbzBH2No59/q6nkCgYAnTP8G5znNpezcxI/+NWxfcosZsRMwrhcmAodZ7TCAvCPZpWUYbT/upIGTrOcYHhyJg9HcXE6W7SaOanNV+w5anttPddSeQFpw8Tm4ZfpAZpakP1Jd3pwYCOMev3xE1HYuxbmHzl6udnW6GzLQLA76B7QHNsRePEJ43h2A6YwuaQKBgQCN+3ANuVhJfWyVurFkbh811oYGsY7cHTPZiilewv9dzT2XMePsIKaxaKcG8aQn7Kj27NR6Ex72sMaiIOOPmN6bZNGyOQBUAdpIejOaIuXXM3Ag2utlvooQE726RTMhMBCChVOOsVG38RAOu9RJi2rzuxVF5KvUvONmqRTvQu2UYQKBgCSahwrIPAQXDm3GPfIrsXiOCBgI1xv1fNSglzkBVsC5X01hD8O/DGq2lhKasqLhKNoacIzCtc3DzUURz6a3sOkHnMowAGXnqtOoS60JasWNbsGWKx85C4GE7WbxLT7UhQVC9st+PwJIf5uqlXS+ogOBDxes7Hg6hGRUHoWvQdPt";
        let spki_pem = "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA4srZSoAYbx93nwbWgHvq\n5WcS4jM44wXXZsWlcvIrVGCja2+hCE4g+N57IHppMZi5bsY7rW+EF/eNjH/OMHSk\nIC661CIPEt5lBR6hwsgSvzpbJR+LuiuCM2g0kh+iLwW6deL4AC2X+2xOz1/NVyXZ\nyx6zD5D3gTxlL94Aod7lzw0T/RN2pHPsGklC2NnRmenGPwAx8k9CTGcAEQTBqOaw\n7AxA4jHsnWx4MKs6Q3c4hT7GVumefqfsJcSH7hcddcgX/937Rtyi2yQcyaj8c+Sk\n7fBNBFEoHZLFNXAfn+d+nM4YRMUzCRoOHYaAxVOEKZRKkllbs9tdn49+w6OEQNQP\ncQIDAQAB\n-----END PUBLIC KEY-----\n";

        let cfg = AuthConfig {
            users: vec![UserPassEntry {
                username: "bob".into(),
                password_hash: format!("sha256${salt}${hex}"),
                allow_stations: vec![],
            }],
            jwt_rs256_public_key_pem: spki_pem.into(),
            jwt_audience: "seedcrust".into(),
            ..Default::default()
        };

        let auth = Authenticator::from_config(true, &cfg).unwrap();
        assert!(
            auth.verify(&AuthCredentials::UserPass {
                username: "bob".into(),
                password: "hunter2".into(),
            })
            .is_ok()
        );
        assert!(
            auth.verify(&AuthCredentials::UserPass {
                username: "bob".into(),
                password: "wrong".into(),
            })
            .is_err()
        );

        let pkcs1_der = STANDARD.decode(pkcs8_b64).unwrap();
        let rsa_kp = RsaKeyPair::from_der(&pkcs1_der).unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let pay = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&serde_json::json!({
                "sub": "rs256-client",
                "aud": ["other", "seedcrust"],
                "exp": now + 300
            }))
            .unwrap(),
        );
        let msg = format!("{hdr}.{pay}");
        let mut sig = vec![0u8; rsa_kp.public().modulus_len()];
        rsa_kp
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                msg.as_bytes(),
                &mut sig,
            )
            .unwrap();
        let token = format!("{msg}.{}", URL_SAFE_NO_PAD.encode(&sig));

        let id = auth.verify(&AuthCredentials::Jwt(token)).unwrap();
        assert_eq!(id.subject, "rs256-client");
    }
}
