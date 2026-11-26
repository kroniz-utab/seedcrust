use std::ops::Deref;

pub use crust_auth::{AuthError, AuthIdentity, hash_password_sha256};
use crust_slink_proto::AuthCredentials;

use crate::config::AuthConfig;

/// Thin `seedcrust` adapter around [`crust_auth::Authenticator`] supporting
/// SeedLink [`AuthCredentials`] verification.
#[derive(Debug, Clone)]
pub struct Authenticator(crust_auth::Authenticator);

impl Authenticator {
    pub fn from_config(require_auth: bool, cfg: &AuthConfig) -> Result<Self, String> {
        crust_auth::Authenticator::from_config(require_auth, cfg)
            .map(Self)
            .map_err(|e| e.to_string())
    }

    pub fn inner(&self) -> &crust_auth::Authenticator {
        &self.0
    }

    pub fn verify(&self, creds: &AuthCredentials) -> Result<AuthIdentity, String> {
        match creds {
            AuthCredentials::UserPass { username, password } => {
                self.0.verify_userpass(username, password)
            }
            AuthCredentials::Jwt(token) => self.0.verify_jwt(token),
        }
        .map_err(|e| e.to_string())
    }
}

impl Deref for Authenticator {
    type Target = crust_auth::Authenticator;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use base64::Engine;
    use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
    use ring::digest::SHA256;
    use ring::rand::SystemRandom;
    use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};

    use super::*;
    use crate::config::UserPassEntry;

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
