//! JWT signing helpers shared by the integration tests and the private JWKS fetch tests.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::hmac;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, RSA_PKCS1_SHA256, RsaKeyPair};

pub const RSA_PKCS1_TEST_KEY_B64: &str = "MIIEowIBAAKCAQEA4srZSoAYbx93nwbWgHvq5WcS4jM44wXXZsWlcvIrVGCja2+hCE4g+N57IHppMZi5bsY7rW+EF/eNjH/OMHSkIC661CIPEt5lBR6hwsgSvzpbJR+LuiuCM2g0kh+iLwW6deL4AC2X+2xOz1/NVyXZyx6zD5D3gTxlL94Aod7lzw0T/RN2pHPsGklC2NnRmenGPwAx8k9CTGcAEQTBqOaw7AxA4jHsnWx4MKs6Q3c4hT7GVumefqfsJcSH7hcddcgX/937Rtyi2yQcyaj8c+Sk7fBNBFEoHZLFNXAfn+d+nM4YRMUzCRoOHYaAxVOEKZRKkllbs9tdn49+w6OEQNQPcQIDAQABAoIBAADBidGgwjhcE8K9N5AaN4OBuMnLDC+QwI2I84iS5J+M6qcTobgf1b/nKjnGweMlki+bnSlQYR5qAD52H2fnJTymfm2cEdsPg2T2X+lnLbyNloOG93XO0IWQSBjZItBnDCcTQARBvECQYBB65+BDGD071W5w2kWQe6SJAabd0dFczbmHYoFLcSxzClbdsiVav0+kesacThuVRDCPwzI9nvmV5rUDdu1VOqudYTtN8orZ13HAu2EVdgMS7tggsdKUd3PwvONHvw45XGyfNNhZ01DnJkM+EwoRQeJTtrzVWRS7rx+7xAoNQDGvlRFcqMLwibvgjdYlQOa12y207ioA2sECgYEA9YLHEWeaaXVP7tsZOdezyjEcJB55nOkuGPrJbJO9SI/8PKUGBd1oK0A06F3FUGKAfboliNNLaE/ID3JREtLKoA6XM6NGWkMGQQwYWAjZbgxr7Oq2T59qoKMU2s1LF51LdM86Ydlb/a9t/jeDJQn1p+CF5BqJ/hyqQUPSZMGuDrkCgYEA7HtXhuR6v6CVMPJiNaiiaq84UwO0nmjglKMjehugIc8zX+VRx/lAhwJe/FW+beEkHm8X6LtUMzbDdemaqjogWYunJayv53KFd5w/8ZKlbGYqp9Lm1sOmDSdpkTVBLhwQrBwlSvST+1Vv+xSoJrjaY7ZBA8lBnbzBH2No59/q6nkCgYAnTP8G5znNpezcxI/+NWxfcosZsRMwrhcmAodZ7TCAvCPZpWUYbT/upIGTrOcYHhyJg9HcXE6W7SaOanNV+w5anttPddSeQFpw8Tm4ZfpAZpakP1Jd3pwYCOMev3xE1HYuxbmHzl6udnW6GzLQLA76B7QHNsRePEJ43h2A6YwuaQKBgQCN+3ANuVhJfWyVurFkbh811oYGsY7cHTPZiilewv9dzT2XMePsIKaxaKcG8aQn7Kj27NR6Ex72sMaiIOOPmN6bZNGyOQBUAdpIejOaIuXXM3Ag2utlvooQE726RTMhMBCChVOOsVG38RAOu9RJi2rzuxVF5KvUvONmqRTvQu2UYQKBgCSahwrIPAQXDm3GPfIrsXiOCBgI1xv1fNSglzkBVsC5X01hD8O/DGq2lhKasqLhKNoacIzCtc3DzUURz6a3sOkHnMowAGXnqtOoS60JasWNbsGWKx85C4GE7WbxLT7UhQVC9st+PwJIf5uqlXS+ogOBDxes7Hg6hGRUHoWvQdPt";

pub fn sign_hs256_jwt(
    secret: &[u8],
    header: serde_json::Value,
    claims: serde_json::Value,
) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let msg = format!("{hdr}.{pay}");
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let sig = hmac::sign(&key, msg.as_bytes());
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

pub fn sign_eddsa_jwt(
    kp: &Ed25519KeyPair,
    header: serde_json::Value,
    claims: serde_json::Value,
) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let msg = format!("{hdr}.{pay}");
    let sig = kp.sign(msg.as_bytes());
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

pub fn sign_rs256_jwt(
    kp: &RsaKeyPair,
    header: serde_json::Value,
    claims: serde_json::Value,
) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let msg = format!("{hdr}.{pay}");
    let mut sig = vec![0u8; kp.public().modulus_len()];
    kp.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        msg.as_bytes(),
        &mut sig,
    )
    .unwrap();
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(&sig))
}
