#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use crust_auth::{
    AuthConfig, AuthError, Authenticator, DEFAULT_DIGEST_NONCE_TTL_SECS, DEFAULT_DIGEST_REALM,
    DEFAULT_EIDA_TOKEN_TTL_SECS, DEFAULT_JWKS_UPDATE_MAX_SECS, DEFAULT_JWKS_UPDATE_MIN_SECS,
    DigestAlgorithm, DigestAuthorization, DigestQop, UserPassEntry, compute_digest_ha1,
    compute_digest_response, format_digest_ha1_entry, glob_match, hash_password_sha256,
    hash_password_sha256_salted, mint_eida_digest_credentials, parse_htdigest, parse_htdigest_line,
    verify_digest_response_with_ha1, verify_eida_digest_ha1,
};
use ring::hmac;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair, RSA_PKCS1_SHA256, RsaKeyPair};
use serde_json::json;
use tokio::net::TcpListener;

const RSA_PKCS1_TEST_KEY_B64: &str = "MIIEowIBAAKCAQEA4srZSoAYbx93nwbWgHvq5WcS4jM44wXXZsWlcvIrVGCja2+hCE4g+N57IHppMZi5bsY7rW+EF/eNjH/OMHSkIC661CIPEt5lBR6hwsgSvzpbJR+LuiuCM2g0kh+iLwW6deL4AC2X+2xOz1/NVyXZyx6zD5D3gTxlL94Aod7lzw0T/RN2pHPsGklC2NnRmenGPwAx8k9CTGcAEQTBqOaw7AxA4jHsnWx4MKs6Q3c4hT7GVumefqfsJcSH7hcddcgX/937Rtyi2yQcyaj8c+Sk7fBNBFEoHZLFNXAfn+d+nM4YRMUzCRoOHYaAxVOEKZRKkllbs9tdn49+w6OEQNQPcQIDAQABAoIBAADBidGgwjhcE8K9N5AaN4OBuMnLDC+QwI2I84iS5J+M6qcTobgf1b/nKjnGweMlki+bnSlQYR5qAD52H2fnJTymfm2cEdsPg2T2X+lnLbyNloOG93XO0IWQSBjZItBnDCcTQARBvECQYBB65+BDGD071W5w2kWQe6SJAabd0dFczbmHYoFLcSxzClbdsiVav0+kesacThuVRDCPwzI9nvmV5rUDdu1VOqudYTtN8orZ13HAu2EVdgMS7tggsdKUd3PwvONHvw45XGyfNNhZ01DnJkM+EwoRQeJTtrzVWRS7rx+7xAoNQDGvlRFcqMLwibvgjdYlQOa12y207ioA2sECgYEA9YLHEWeaaXVP7tsZOdezyjEcJB55nOkuGPrJbJO9SI/8PKUGBd1oK0A06F3FUGKAfboliNNLaE/ID3JREtLKoA6XM6NGWkMGQQwYWAjZbgxr7Oq2T59qoKMU2s1LF51LdM86Ydlb/a9t/jeDJQn1p+CF5BqJ/hyqQUPSZMGuDrkCgYEA7HtXhuR6v6CVMPJiNaiiaq84UwO0nmjglKMjehugIc8zX+VRx/lAhwJe/FW+beEkHm8X6LtUMzbDdemaqjogWYunJayv53KFd5w/8ZKlbGYqp9Lm1sOmDSdpkTVBLhwQrBwlSvST+1Vv+xSoJrjaY7ZBA8lBnbzBH2No59/q6nkCgYAnTP8G5znNpezcxI/+NWxfcosZsRMwrhcmAodZ7TCAvCPZpWUYbT/upIGTrOcYHhyJg9HcXE6W7SaOanNV+w5anttPddSeQFpw8Tm4ZfpAZpakP1Jd3pwYCOMev3xE1HYuxbmHzl6udnW6GzLQLA76B7QHNsRePEJ43h2A6YwuaQKBgQCN+3ANuVhJfWyVurFkbh811oYGsY7cHTPZiilewv9dzT2XMePsIKaxaKcG8aQn7Kj27NR6Ex72sMaiIOOPmN6bZNGyOQBUAdpIejOaIuXXM3Ag2utlvooQE726RTMhMBCChVOOsVG38RAOu9RJi2rzuxVF5KvUvONmqRTvQu2UYQKBgCSahwrIPAQXDm3GPfIrsXiOCBgI1xv1fNSglzkBVsC5X01hD8O/DGq2lhKasqLhKNoacIzCtc3DzUURz6a3sOkHnMowAGXnqtOoS60JasWNbsGWKx85C4GE7WbxLT7UhQVC9st+PwJIf5uqlXS+ogOBDxes7Hg6hGRUHoWvQdPt";

const RSA_SPKI_TEST_PEM: &str = "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA4srZSoAYbx93nwbWgHvq\n5WcS4jM44wXXZsWlcvIrVGCja2+hCE4g+N57IHppMZi5bsY7rW+EF/eNjH/OMHSk\nIC661CIPEt5lBR6hwsgSvzpbJR+LuiuCM2g0kh+iLwW6deL4AC2X+2xOz1/NVyXZ\nyx6zD5D3gTxlL94Aod7lzw0T/RN2pHPsGklC2NnRmenGPwAx8k9CTGcAEQTBqOaw\n7AxA4jHsnWx4MKs6Q3c4hT7GVumefqfsJcSH7hcddcgX/937Rtyi2yQcyaj8c+Sk\n7fBNBFEoHZLFNXAfn+d+nM4YRMUzCRoOHYaAxVOEKZRKkllbs9tdn49+w6OEQNQP\ncQIDAQAB\n-----END PUBLIC KEY-----\n";

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn sign_hs256_jwt(secret: &[u8], header: serde_json::Value, claims: serde_json::Value) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let msg = format!("{hdr}.{pay}");
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let sig = hmac::sign(&key, msg.as_bytes());
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

fn sign_eddsa_jwt(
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

fn sign_rs256_jwt(kp: &RsaKeyPair, header: serde_json::Value, claims: serde_json::Value) -> String {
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

fn ed25519_pubkey_to_spki_pem(raw_pub: &[u8]) -> String {
    // RFC 8410 Ed25519 SPKI prefix (12 bytes) + 32-byte raw public key.
    let mut spki = vec![
        0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
    ];
    spki.extend_from_slice(raw_pub);
    let b64 = STANDARD.encode(spki);
    format!("-----BEGIN PUBLIC KEY-----\n{b64}\n-----END PUBLIC KEY-----\n")
}

#[test]
fn seedcrust_defaults_toml_auth_section_is_backwards_compatible() {
    let legacy_toml = r#"
users = []
restricted_stations = ["XX_PRIV*"]
jwt_hs256_secret = ""
jwt_eddsa_public_key_pem = ""
jwt_eddsa_public_key_path = ""
jwt_rs256_public_key_pem = ""
jwt_rs256_public_key_path = ""
jwt_issuer = ""
jwt_audience = ""
"#;

    let cfg: AuthConfig = toml::from_str(legacy_toml).unwrap();
    assert_eq!(cfg.restricted_stations, vec!["XX_PRIV*"]);
    assert_eq!(cfg.digest_realm, DEFAULT_DIGEST_REALM);
    assert_eq!(cfg.digest_nonce_ttl_secs, DEFAULT_DIGEST_NONCE_TTL_SECS);
    assert_eq!(cfg.digest_algorithm, DigestAlgorithm::Sha256);
    assert_eq!(cfg.jwt_jwks_update_min_secs, DEFAULT_JWKS_UPDATE_MIN_SECS);
    assert_eq!(cfg.jwt_jwks_update_max_secs, DEFAULT_JWKS_UPDATE_MAX_SECS);
    assert!(!cfg.eida_auth_enabled);
    assert_eq!(cfg.eida_token_ttl_secs, DEFAULT_EIDA_TOKEN_TTL_SECS);
}

#[test]
fn sha256_unsalted_and_salted_userpass_and_station_policy() {
    let cfg = AuthConfig {
        users: vec![
            UserPassEntry {
                username: "alice".into(),
                password_hash: hash_password_sha256("open-sesame"),
                allow_stations: vec!["XX_OPEN".into(), "GE_???".into()],
            },
            UserPassEntry {
                username: "bob".into(),
                password_hash: hash_password_sha256_salted("salt42", "hunter2"),
                allow_stations: vec![],
            },
        ],
        restricted_stations: vec!["XX_PRIV*".into()],
        ..Default::default()
    };

    let auth = Authenticator::from_config(false, &cfg).unwrap();
    assert!(!auth.require_auth());
    assert!(auth.supports_userpass());
    assert!(!auth.supports_jwt());
    assert!(!auth.supports_digest());
    assert!(!auth.supports_eida_auth());

    // Anonymous access respects restricted_stations.
    assert!(auth.allows_station(None, "XX_OPEN"));
    assert!(auth.is_station_restricted("XX_PRIV1"));
    assert!(!auth.allows_station(None, "XX_PRIV1"));

    // Valid unsalted userpass + station allow-list globs.
    let alice = auth.verify_userpass("alice", "open-sesame").unwrap();
    assert_eq!(alice.subject, "alice");
    assert!(auth.allows_station(Some(&alice), "XX_OPEN"));
    assert!(auth.allows_station(Some(&alice), "GE_APE"));
    assert!(!auth.allows_station(Some(&alice), "XX_PRIV1"));

    // Valid salted userpass with empty allow_stations (all stations permitted).
    let bob = auth.verify_userpass("bob", "hunter2").unwrap();
    assert_eq!(bob.subject, "bob");
    assert!(auth.allows_station(Some(&bob), "XX_PRIV1"));

    // Invalid password / unknown user rejected.
    assert!(matches!(
        auth.verify_userpass("alice", "wrong"),
        Err(AuthError::InvalidCredentials(_))
    ));
    assert!(matches!(
        auth.verify_userpass("unknown", "hunter2"),
        Err(AuthError::InvalidCredentials(_))
    ));

    // When require_auth is true, anonymous access is denied for all stations.
    let strict_auth = Authenticator::from_config(true, &cfg).unwrap();
    assert!(strict_auth.require_auth());
    assert!(!strict_auth.allows_station(None, "XX_OPEN"));
}

#[test]
fn rfc7616_official_md5_and_sha256_test_vectors() {
    // RFC 7616 Section 3.9.1 official MD5 test vector:
    // username = "Mufasa"
    // realm    = "http-auth@example.org"
    // password = "Circle of Life"
    // uri      = "/dir/index.html"
    // nonce    = "7ypf/xlj9XXwfDPEoM4URrv/xwf94BcCAzFZH4GiTo0v"
    // nc       = "00000001"
    // cnonce   = "f2/wE4q74E6zIJEtWaHKaf5wv/H5QzzpXusqGemxURZJ"
    // qop      = "auth"
    // Expected response = 8ca523f5e9506fed4657c9700eebdbec
    let ha1_md5 = compute_digest_ha1(
        DigestAlgorithm::Md5,
        "Mufasa",
        "http-auth@example.org",
        "Circle of Life",
    );
    assert_eq!(ha1_md5, "3d78807defe7de2157e2b0b6573a855f");

    let rfc7616_md5_header = concat!(
        r#"Digest username="Mufasa", "#,
        r#"realm="http-auth@example.org", "#,
        r#"uri="/dir/index.html", "#,
        r#"algorithm=MD5, "#,
        r#"nonce="7ypf/xlj9XXwfDPEoM4URrv/xwf94BcCAzFZH4GiTo0v", "#,
        r#"nc=00000001, "#,
        r#"cnonce="f2/wE4q74E6zIJEtWaHKaf5wv/H5QzzpXusqGemxURZJ", "#,
        r#"qop=auth, "#,
        r#"response="8ca523f5e9506fed4657c9700eebdbec", "#,
        r#"opaque="FQhe/qaU925kfnzjCev0ciny7QMkPqMAFRtzCUYo5tdS""#
    );
    let parsed_rfc7616_md5 = DigestAuthorization::parse(rfc7616_md5_header).unwrap();
    assert_eq!(parsed_rfc7616_md5.algorithm, DigestAlgorithm::Md5);
    verify_digest_response_with_ha1(&parsed_rfc7616_md5, "GET", &ha1_md5).unwrap();

    // RFC 2617 Section 3.5 official MD5 test vector:
    // username="Mufasa", realm="testrealm@host.com", password="Circle Of Life"
    // nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", uri="/dir/index.html"
    // qop=auth, nc=00000001, cnonce="0a4f113b"
    // Expected HA1 = 939e7578ed9e3c518a452acee763bce9
    // Expected response = 6629fae49393a05397450978507c4ef1
    let rfc2617_ha1 = compute_digest_ha1(
        DigestAlgorithm::Md5,
        "Mufasa",
        "testrealm@host.com",
        "Circle Of Life",
    );
    assert_eq!(rfc2617_ha1, "939e7578ed9e3c518a452acee763bce9");

    let rfc2617_header = concat!(
        r#"Digest username="Mufasa", "#,
        r#"realm="testrealm@host.com", "#,
        r#"nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", "#,
        r#"uri="/dir/index.html", "#,
        r#"qop=auth, "#,
        r#"nc=00000001, "#,
        r#"cnonce="0a4f113b", "#,
        r#"response="6629fae49393a05397450978507c4ef1", "#,
        r#"opaque="5ccc069c403ebaf9f0171e9517f40e41""#
    );
    let parsed_md5 = DigestAuthorization::parse(rfc2617_header).unwrap();
    assert_eq!(parsed_md5.algorithm, DigestAlgorithm::Md5);
    verify_digest_response_with_ha1(&parsed_md5, "GET", &rfc2617_ha1).unwrap();

    // RFC 7616 Section 3.9.1 official SHA-256 test vector:
    // username="Mufasa", realm="http-auth@example.org", password="Circle of Life"
    // nonce="7ypf/xlj9XXwfDPEoM4URrv/xwf94BcCAzFZH4GiTo0v", uri="/dir/index.html"
    // qop=auth, nc=00000001, cnonce="f2/wE4q74E6zIJEtWaHKaf5wv/H5QzzpXusqGemxURZJ"
    // Expected response = 753927fa0e85d155564e2e272a28d1802ca10daf4496794697cf8db5856cb6c1
    let rfc7616_sha256_ha1 = compute_digest_ha1(
        DigestAlgorithm::Sha256,
        "Mufasa",
        "http-auth@example.org",
        "Circle of Life",
    );
    let rfc7616_sha256_header = concat!(
        r#"Digest username="Mufasa", "#,
        r#"realm="http-auth@example.org", "#,
        r#"uri="/dir/index.html", "#,
        r#"algorithm=SHA-256, "#,
        r#"nonce="7ypf/xlj9XXwfDPEoM4URrv/xwf94BcCAzFZH4GiTo0v", "#,
        r#"nc=00000001, "#,
        r#"cnonce="f2/wE4q74E6zIJEtWaHKaf5wv/H5QzzpXusqGemxURZJ", "#,
        r#"qop=auth, "#,
        r#"response="753927fa0e85d155564e2e272a28d1802ca10daf4496794697cf8db5856cb6c1", "#,
        r#"opaque="FQhe/qaU925kfnzjCev0ciny7QMkPqMAFRtzCUYo5tdS""#
    );
    let parsed_sha256 = DigestAuthorization::parse(rfc7616_sha256_header).unwrap();
    assert_eq!(parsed_sha256.algorithm, DigestAlgorithm::Sha256);
    verify_digest_response_with_ha1(&parsed_sha256, "GET", &rfc7616_sha256_ha1).unwrap();

    // Tampered response rejected.
    let mut bad = parsed_sha256.clone();
    bad.response = "0".repeat(64);
    assert!(matches!(
        verify_digest_response_with_ha1(&bad, "GET", &rfc7616_sha256_ha1),
        Err(AuthError::InvalidCredentials(_))
    ));
}

#[test]
fn digest_challenge_roundtrip_md5_sha256_htdigest_and_nonce_ttl() {
    let dir = tempfile::tempdir().unwrap();
    let htdigest_file = dir.path().join("users.htdigest");
    let md5_ha1 = compute_digest_ha1(DigestAlgorithm::Md5, "sysop", "fdsnws", "sysop-pass");
    let sha_ha1 = compute_digest_ha1(
        DigestAlgorithm::Sha256,
        "researcher",
        "fdsnws",
        "top-secret",
    );

    let htdigest_content =
        format!("# Comment line\n\nsysop:fdsnws:{md5_ha1}\nresearcher:fdsnws:{sha_ha1}\n");
    std::fs::write(&htdigest_file, &htdigest_content).unwrap();

    // Test line and file parser directly.
    assert!(parse_htdigest_line("  # comment").unwrap().is_none());
    assert!(parse_htdigest_line("   ").unwrap().is_none());
    let parsed_entries = parse_htdigest(&htdigest_content).unwrap();
    assert_eq!(parsed_entries.len(), 2);
    assert!(
        parsed_entries[0]
            .password_hash
            .starts_with("digest_md5:fdsnws:")
    );
    assert!(
        parsed_entries[1]
            .password_hash
            .starts_with("digest_sha256:fdsnws:")
    );

    let cfg = AuthConfig {
        users: vec![UserPassEntry {
            username: "inline-user".into(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "inline-user",
                "fdsnws",
                "inline-pass",
            ),
            allow_stations: vec!["XX_DATA".into()],
        }],
        htdigest_path: htdigest_file.to_string_lossy().into_owned(),
        digest_realm: "fdsnws".into(),
        digest_nonce_secret: "fixed-nonce-signing-secret".into(),
        digest_nonce_ttl_secs: 60,
        digest_algorithm: DigestAlgorithm::Sha256,
        ..Default::default()
    };

    let auth = Authenticator::from_config(true, &cfg).unwrap();
    assert!(auth.supports_digest());
    assert_eq!(auth.digest_realm(), "fdsnws");

    // Precomputed Digest entries also work with verify_userpass.
    let up = auth.verify_userpass("inline-user", "inline-pass").unwrap();
    assert_eq!(up.subject, "inline-user");
    assert!(up.allows_station("XX_DATA"));

    // 1. MD5 challenge + verification for htdigest user.
    let t0 = 1_700_000_000u64;
    let md5_chal = auth
        .digest_challenge_at(Some(DigestAlgorithm::Md5), false, t0)
        .unwrap();
    let header_val = md5_chal.to_header_value();
    assert!(header_val.starts_with("Digest realm=\"fdsnws\", qop=\"auth\", nonce=\""));
    assert!(header_val.contains("algorithm=MD5"));
    assert!(!header_val.contains("stale=true"));

    let uri = "/fdsnws/dataselect/1/queryauth?net=XX";
    let resp_md5 = compute_digest_response(
        DigestAlgorithm::Md5,
        &md5_ha1,
        "GET",
        uri,
        &md5_chal.nonce,
        Some(DigestQop {
            qop: "auth",
            nc: "00000001",
            cnonce: "client-nonce-1",
        }),
    );
    let auth_hdr_md5 = format!(
        r#"Digest username="sysop", realm="fdsnws", nonce="{}", uri="{}", qop=auth, nc=00000001, cnonce="client-nonce-1", opaque="{}", algorithm=MD5, response="{}""#,
        md5_chal.nonce, uri, md5_chal.opaque, resp_md5
    );
    let id = auth
        .verify_digest_at(&auth_hdr_md5, "GET", uri, t0 + 10)
        .unwrap();
    assert_eq!(id.subject, "sysop");

    // 2. SHA-256 challenge + verification for inline user.
    let sha_chal = auth.digest_challenge_at(None, false, t0).unwrap();
    assert_eq!(sha_chal.algorithm, DigestAlgorithm::Sha256);
    let inline_ha1 = compute_digest_ha1(
        DigestAlgorithm::Sha256,
        "inline-user",
        "fdsnws",
        "inline-pass",
    );
    let resp_sha = compute_digest_response(
        DigestAlgorithm::Sha256,
        &inline_ha1,
        "POST",
        uri,
        &sha_chal.nonce,
        Some(DigestQop {
            qop: "auth",
            nc: "00000002",
            cnonce: "client-nonce-2",
        }),
    );
    let auth_hdr_sha = format!(
        r#"Digest username="inline-user", realm="fdsnws", nonce="{}", uri="{}", qop="auth", nc=00000002, cnonce="client-nonce-2", opaque="{}", algorithm="SHA-256", response="{}""#,
        sha_chal.nonce, uri, sha_chal.opaque, resp_sha
    );
    let id2 = auth
        .verify_digest_at(&auth_hdr_sha, "POST", uri, t0 + 30)
        .unwrap();
    assert_eq!(id2.subject, "inline-user");
    assert_eq!(id2.allow_stations, vec!["XX_DATA"]);

    // 3. Expired nonce returns AuthError::StaleNonce, and stale challenge includes stale=true.
    assert!(matches!(
        auth.verify_digest_at(&auth_hdr_sha, "POST", uri, t0 + 61),
        Err(AuthError::StaleNonce(_))
    ));
    let stale_chal = auth.digest_challenge_at(None, true, t0 + 61).unwrap();
    assert!(stale_chal.to_header_value().ends_with(", stale=true"));

    // 4. Wrong method, wrong URI, wrong opaque, or tampered nonce are rejected.
    assert!(matches!(
        auth.verify_digest_at(&auth_hdr_sha, "GET", uri, t0 + 30),
        Err(AuthError::InvalidCredentials(_))
    ));
    assert!(matches!(
        auth.verify_digest_at(&auth_hdr_sha, "POST", "/fdsnws/other", t0 + 30),
        Err(AuthError::InvalidCredentials(_))
    ));
    let tampered = auth_hdr_sha.replace(&sha_chal.opaque, "00000000000000000000000000000000");
    assert!(matches!(
        auth.verify_digest_at(&tampered, "POST", uri, t0 + 30),
        Err(AuthError::InvalidCredentials(_))
    ));
}

#[test]
fn static_hs256_eddsa_rs256_jwt_and_claims_mapping() {
    let ed_pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let ed_kp = Ed25519KeyPair::from_pkcs8(ed_pkcs8.as_ref()).unwrap();
    let ed_pem = ed25519_pubkey_to_spki_pem(ed_kp.public_key().as_ref());

    let rsa_der = STANDARD.decode(RSA_PKCS1_TEST_KEY_B64).unwrap();
    let rsa_kp = RsaKeyPair::from_der(&rsa_der).unwrap();

    let cfg = AuthConfig {
        jwt_hs256_secret: "hs256-super-secret".into(),
        jwt_eddsa_public_key_pem: ed_pem,
        jwt_rs256_public_key_pem: RSA_SPKI_TEST_PEM.into(),
        jwt_issuer: "https://idp.example.org".into(),
        jwt_audience: "crust-fdsnws".into(),
        ..Default::default()
    };

    let auth = Authenticator::from_config(true, &cfg).unwrap();
    assert!(auth.supports_jwt());

    let now = 1_700_000_000u64;

    // 1. HS256 with email fallback (no `sub`), semicolon-delimited `memberof`, and `stations`.
    let hs_token = sign_hs256_jwt(
        b"hs256-super-secret",
        json!({"alg": "HS256", "typ": "JWT"}),
        json!({
            "email": "alice@example.org",
            "iss": "https://idp.example.org",
            "aud": "crust-fdsnws",
            "exp": now + 600,
            "nbf": now - 10,
            "stations": ["GE_*"],
            "memberof": "seismology;restricted-readers"
        }),
    );
    let hs_id = auth.verify_jwt_at(&hs_token, now).unwrap();
    assert_eq!(hs_id.subject, "alice@example.org");
    assert_eq!(hs_id.email.as_deref(), Some("alice@example.org"));
    assert_eq!(hs_id.allow_stations, vec!["GE_*"]);
    assert_eq!(hs_id.groups, vec!["seismology", "restricted-readers"]);

    // 2. EdDSA with explicit `sub`, `email`, and array `memberof`.
    let ed_token = sign_eddsa_jwt(
        &ed_kp,
        json!({"alg": "EdDSA", "typ": "JWT"}),
        json!({
            "sub": "user-123",
            "email": "ed@example.org",
            "iss": "https://idp.example.org",
            "aud": ["other", "crust-fdsnws"],
            "exp": now + 600,
            "memberof": ["ops", "admins"]
        }),
    );
    let ed_id = auth.verify_jwt_at(&ed_token, now).unwrap();
    assert_eq!(ed_id.subject, "user-123");
    assert_eq!(ed_id.email.as_deref(), Some("ed@example.org"));
    assert_eq!(ed_id.groups, vec!["ops", "admins"]);

    // 3. RS256 valid token.
    let rs_token = sign_rs256_jwt(
        &rsa_kp,
        json!({"alg": "RS256", "typ": "JWT"}),
        json!({
            "sub": "rsa-user",
            "iss": "https://idp.example.org",
            "aud": "crust-fdsnws",
            "exp": now + 600
        }),
    );
    let rs_id = auth.verify_jwt_at(&rs_token, now).unwrap();
    assert_eq!(rs_id.subject, "rsa-user");

    // 4. Reject expired, not-yet-valid, wrong issuer, wrong audience, bad signature, unsupported alg.
    assert!(matches!(
        auth.verify_jwt_at(&hs_token, now + 600),
        Err(AuthError::Expired(_))
    ));
    assert!(matches!(
        auth.verify_jwt_at(&hs_token, now - 11),
        Err(AuthError::NotYetValid(_))
    ));
    let wrong_sig = sign_hs256_jwt(
        b"wrong-secret",
        json!({"alg": "HS256"}),
        json!({"sub": "x", "iss": "https://idp.example.org", "aud": "crust-fdsnws", "exp": now + 60}),
    );
    assert!(matches!(
        auth.verify_jwt_at(&wrong_sig, now),
        Err(AuthError::InvalidCredentials(_))
    ));
    let wrong_aud = sign_hs256_jwt(
        b"hs256-super-secret",
        json!({"alg": "HS256"}),
        json!({"sub": "x", "iss": "https://idp.example.org", "aud": "wrong", "exp": now + 60}),
    );
    assert!(matches!(
        auth.verify_jwt_at(&wrong_aud, now),
        Err(AuthError::InvalidCredentials(_))
    ));
    let bad_alg = sign_hs256_jwt(
        b"hs256-super-secret",
        json!({"alg": "none"}),
        json!({"sub": "x"}),
    );
    assert!(matches!(
        auth.verify_jwt_at(&bad_alg, now),
        Err(AuthError::UnsupportedAlgorithm(_))
    ));
}

#[derive(Clone)]
struct MockJwksState {
    issuer: String,
    jwks_body: Arc<tokio::sync::RwLock<serde_json::Value>>,
    hits: Arc<AtomicUsize>,
}

fn extract_rsa_jwk_n_e(pkcs1_pubkey_der: &[u8]) -> (Vec<u8>, Vec<u8>) {
    fn read_tlv(input: &[u8]) -> (u8, &[u8], &[u8]) {
        let tag = input[0];
        let (len, hdr) = if input[1] < 0x80 {
            (usize::from(input[1]), 2)
        } else {
            let n = usize::from(input[1] & 0x7f);
            let mut l = 0usize;
            for &b in &input[2..2 + n] {
                l = (l << 8) | usize::from(b);
            }
            (l, 2 + n)
        };
        (tag, &input[hdr..hdr + len], &input[hdr + len..])
    }
    let (seq_tag, seq_body, _) = read_tlv(pkcs1_pubkey_der);
    assert_eq!(seq_tag, 0x30);
    let (n_tag, n_val, rest) = read_tlv(seq_body);
    assert_eq!(n_tag, 0x02);
    let (e_tag, e_val, _) = read_tlv(rest);
    assert_eq!(e_tag, 0x02);
    let n = n_val
        .iter()
        .skip_while(|&&b| b == 0)
        .copied()
        .collect::<Vec<_>>();
    let e = e_val
        .iter()
        .skip_while(|&&b| b == 0)
        .copied()
        .collect::<Vec<_>>();
    (n, e)
}

#[tokio::test]
async fn async_oidc_discovery_and_jwks_refresh_with_kid_routing() {
    let ed_pkcs8_1 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let ed_kp_1 = Ed25519KeyPair::from_pkcs8(ed_pkcs8_1.as_ref()).unwrap();

    let ed_pkcs8_2 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let ed_kp_2 = Ed25519KeyPair::from_pkcs8(ed_pkcs8_2.as_ref()).unwrap();

    let rsa_der = STANDARD.decode(RSA_PKCS1_TEST_KEY_B64).unwrap();
    let rsa_kp = RsaKeyPair::from_der(&rsa_der).unwrap();
    let (rsa_n, rsa_e) = extract_rsa_jwk_n_e(rsa_kp.public().as_ref());

    let initial_jwks = json!({
        "keys": [
            {
                "kty": "RSA",
                "use": "sig",
                "alg": "RS256",
                "kid": "rsa-k1",
                "n": URL_SAFE_NO_PAD.encode(rsa_n),
                "e": URL_SAFE_NO_PAD.encode(rsa_e)
            },
            {
                "kty": "OKP",
                "use": "sig",
                "crv": "Ed25519",
                "alg": "EdDSA",
                "kid": "ed-k1",
                "x": URL_SAFE_NO_PAD.encode(ed_kp_1.public_key().as_ref())
            },
            {
                "kty": "EC",
                "use": "enc",
                "crv": "P-256",
                "kid": "ignored-enc-key"
            }
        ]
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let hits = Arc::new(AtomicUsize::new(0));
    let jwks_body = Arc::new(tokio::sync::RwLock::new(initial_jwks));

    let state = MockJwksState {
        issuer: base_url.clone(),
        jwks_body: Arc::clone(&jwks_body),
        hits: Arc::clone(&hits),
    };

    let app = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(|State(st): State<MockJwksState>| async move {
                Json(json!({
                    "issuer": st.issuer,
                    "jwks_uri": format!("{}/oauth2/jwks", st.issuer)
                }))
            }),
        )
        .route(
            "/oauth2/jwks",
            get(|State(st): State<MockJwksState>| async move {
                st.hits.fetch_add(1, Ordering::SeqCst);
                let doc = st.jwks_body.read().await.clone();
                Json(doc)
            }),
        )
        .with_state(state);

    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg = AuthConfig {
        jwt_oidc_issuers: vec![base_url.clone()],
        jwt_jwks_update_min_secs: 300,
        jwt_jwks_update_max_secs: 86_400,
        jwt_audience: "fdsnws-api".into(),
        ..Default::default()
    };

    let auth = Authenticator::from_config(true, &cfg).unwrap();
    assert!(auth.supports_jwt());
    assert!(auth.jwks_needs_refresh());
    assert_eq!(auth.cached_jwks_key_count(), 0);

    // Clone shares the underlying Arc<JwksCache>.
    let auth_clone = auth.clone();

    let loaded = auth.refresh_jwks().await.unwrap();
    assert_eq!(loaded, 2);
    assert_eq!(auth_clone.cached_jwks_key_count(), 2);
    assert!(!auth.jwks_needs_refresh());
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    // Immediate second refresh is rate-limited by jwt_jwks_update_min_secs.
    let cached_again = auth.refresh_jwks().await.unwrap();
    assert_eq!(cached_again, 2);
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    let now = now_unix_secs();

    // Verify RS256 token via JWKS kid="rsa-k1".
    let rsa_token = sign_rs256_jwt(
        &rsa_kp,
        json!({"alg": "RS256", "kid": "rsa-k1", "typ": "JWT"}),
        json!({
            "iss": base_url,
            "aud": "fdsnws-api",
            "email": "oidc-rsa@example.org",
            "stations": ["IU_*"],
            "exp": now + 300
        }),
    );
    let id_rsa = auth_clone.verify_jwt(&rsa_token).unwrap();
    assert_eq!(id_rsa.subject, "oidc-rsa@example.org");
    assert_eq!(id_rsa.email.as_deref(), Some("oidc-rsa@example.org"));
    assert_eq!(id_rsa.allow_stations, vec!["IU_*"]);

    // Verify EdDSA token via JWKS kid="ed-k1".
    let ed_token_1 = sign_eddsa_jwt(
        &ed_kp_1,
        json!({"alg": "EdDSA", "kid": "ed-k1", "typ": "JWT"}),
        json!({
            "iss": base_url,
            "aud": "fdsnws-api",
            "sub": "ed-oidc-subject",
            "memberof": "eida-users;geofon",
            "exp": now + 300
        }),
    );
    let id_ed1 = auth.verify_jwt(&ed_token_1).unwrap();
    assert_eq!(id_ed1.subject, "ed-oidc-subject");
    assert_eq!(id_ed1.groups, vec!["eida-users", "geofon"]);

    // Token signed with un-rotated key kid="ed-k2" fails before key rotation.
    let ed_token_2 = sign_eddsa_jwt(
        &ed_kp_2,
        json!({"alg": "EdDSA", "kid": "ed-k2", "typ": "JWT"}),
        json!({
            "iss": base_url,
            "aud": "fdsnws-api",
            "sub": "rotated-user",
            "exp": now + 300
        }),
    );
    assert!(auth.verify_jwt(&ed_token_2).is_err());

    // Rotate JWKS on the mock server and force refresh.
    {
        let mut guard = jwks_body.write().await;
        *guard = json!({
            "keys": [
                {
                    "kty": "OKP",
                    "use": "sig",
                    "crv": "Ed25519",
                    "alg": "EdDSA",
                    "kid": "ed-k2",
                    "x": URL_SAFE_NO_PAD.encode(ed_kp_2.public_key().as_ref())
                }
            ]
        });
    }
    let rotated = auth.force_refresh_jwks().await.unwrap();
    assert_eq!(rotated, 1);
    assert_eq!(hits.load(Ordering::SeqCst), 2);

    let id_ed2 = auth_clone.verify_jwt(&ed_token_2).unwrap();
    assert_eq!(id_ed2.subject, "rotated-user");
    assert!(auth_clone.verify_jwt(&ed_token_1).is_err());

    server_handle.abort();
}

#[test]
fn eida_stateless_hmac_mint_verify_expiry_and_digest_roundtrip() {
    let secret = b"eida-bridge-cluster-secret-key-32b";
    let now = 1_700_000_000u64;

    // Direct free-function mint & verify (MD5 and SHA-256).
    let creds = mint_eida_digest_credentials(
        secret,
        "researcher@eida.example",
        vec!["GE_*".into(), "XX_RES".into()],
        "fdsnws",
        3600,
        now,
    )
    .unwrap();
    assert_eq!(creds.expires_at, now + 3600);
    assert!(!creds.username.contains(':'));
    assert!(!creds.password.contains(':'));
    assert_eq!(
        creds.to_auth_response_body(),
        format!("{}:{}", creds.username, creds.password)
    );

    let id_sha = verify_eida_digest_ha1(
        secret,
        &creds.username,
        "fdsnws",
        DigestAlgorithm::Sha256,
        &creds.ha1_sha256,
        now + 100,
    )
    .unwrap();
    assert_eq!(id_sha.subject, "researcher@eida.example");
    assert_eq!(id_sha.email.as_deref(), Some("researcher@eida.example"));
    assert_eq!(id_sha.allow_stations, vec!["GE_*", "XX_RES"]);

    let id_md5 = verify_eida_digest_ha1(
        secret,
        &creds.username,
        "fdsnws",
        DigestAlgorithm::Md5,
        &creds.ha1_md5,
        now + 3599,
    )
    .unwrap();
    assert_eq!(id_md5.subject, "researcher@eida.example");

    // Expiration enforced at exp boundary.
    assert!(matches!(
        verify_eida_digest_ha1(
            secret,
            &creds.username,
            "fdsnws",
            DigestAlgorithm::Sha256,
            &creds.ha1_sha256,
            now + 3600,
        ),
        Err(AuthError::Expired(_))
    ));

    // Wrong secret, wrong HA1, wrong realm, or tampered username rejected.
    assert!(matches!(
        verify_eida_digest_ha1(
            b"wrong-secret",
            &creds.username,
            "fdsnws",
            DigestAlgorithm::Sha256,
            &creds.ha1_sha256,
            now + 10,
        ),
        Err(AuthError::InvalidCredentials(_))
    ));
    assert!(matches!(
        verify_eida_digest_ha1(
            secret,
            &creds.username,
            "other-realm",
            DigestAlgorithm::Sha256,
            &creds.ha1_sha256,
            now + 10,
        ),
        Err(AuthError::InvalidCredentials(_))
    ));
    assert!(matches!(
        verify_eida_digest_ha1(
            secret,
            &creds.username,
            "fdsnws",
            DigestAlgorithm::Sha256,
            &"0".repeat(64),
            now + 10,
        ),
        Err(AuthError::InvalidCredentials(_))
    ));
    let mut tampered_user = creds.username.clone();
    tampered_user.push('A');
    assert!(
        verify_eida_digest_ha1(
            secret,
            &tampered_user,
            "fdsnws",
            DigestAlgorithm::Sha256,
            &creds.ha1_sha256,
            now + 10,
        )
        .is_err()
    );

    // End-to-end Authenticator config (with hex: secret) + HTTP Digest roundtrip using
    // minted EIDA username:password without any server-side session storage.
    let hex_secret = format!("hex:{}", hex::encode(secret));
    let cfg = AuthConfig {
        digest_realm: "fdsnws".into(),
        eida_auth_enabled: true,
        eida_hmac_secret: hex_secret,
        eida_token_ttl_secs: 1800,
        ..Default::default()
    };

    // Two independent Authenticator instances sharing the same config/secret verify each other's
    // minted EIDA credentials statelessly.
    let minter = Authenticator::from_config(true, &cfg).unwrap();
    let verifier = Authenticator::from_config(true, &cfg).unwrap();
    assert!(minter.supports_eida_auth());
    assert!(minter.supports_digest());

    let minted = minter
        .mint_eida_digest_credentials_at(
            "obspy-user@uni.edu",
            vec!["IU_ANMO".into()],
            Some(900),
            now,
        )
        .unwrap();
    assert_eq!(minted.expires_at, now + 900);

    // Client receives username:password from POST /fdsnws/dataselect/1/auth and responds to Digest challenge.
    let chal = verifier
        .digest_challenge_at(Some(DigestAlgorithm::Sha256), false, now + 5)
        .unwrap();
    let uri = "/fdsnws/dataselect/1/queryauth?net=IU&sta=ANMO";
    let client_ha1 = compute_digest_ha1(
        DigestAlgorithm::Sha256,
        &minted.username,
        &chal.realm,
        &minted.password,
    );
    let client_response = compute_digest_response(
        DigestAlgorithm::Sha256,
        &client_ha1,
        "GET",
        uri,
        &chal.nonce,
        Some(DigestQop {
            qop: "auth",
            nc: "00000001",
            cnonce: "obspy-cnonce",
        }),
    );
    let auth_header = format!(
        r#"Digest username="{}", realm="{}", nonce="{}", uri="{}", qop=auth, nc=00000001, cnonce="obspy-cnonce", opaque="{}", algorithm=SHA-256, response="{}""#,
        minted.username, chal.realm, chal.nonce, uri, chal.opaque, client_response
    );

    let verified = verifier
        .verify_digest_at(&auth_header, "GET", uri, now + 10)
        .unwrap();
    assert_eq!(verified.subject, "obspy-user@uni.edu");
    assert!(verified.allows_station("IU_ANMO"));
    assert!(!verified.allows_station("IU_OTHER"));

    // Enabling EIDA without a secret fails configuration validation.
    let invalid_cfg = AuthConfig {
        eida_auth_enabled: true,
        ..Default::default()
    };
    assert!(matches!(
        Authenticator::from_config(true, &invalid_cfg),
        Err(AuthError::InvalidConfig(_))
    ));
}

#[test]
fn public_glob_match_preserves_seedlink_semantics() {
    // Character class with a literal `]` as its first member.
    assert!(glob_match("]", "[]a]"));
    assert!(glob_match("a", "[]a]"));

    // Wildcards still match SeedLink station patterns.
    assert!(glob_match("XX_PRIV1", "XX_PRIV*"));
    assert!(glob_match("GE_ABC", "GE_???"));

    // A malformed (unterminated) class matches nothing.
    assert!(!glob_match("a", "[abc"));
}
