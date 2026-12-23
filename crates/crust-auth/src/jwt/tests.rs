//! Fetch tests. They live inside the crate to trust a loopback TLS root on the production
//! client builder without a public test option.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::routing::get;
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair, RsaKeyPair};
use rustls::pki_types::PrivateKeyDer;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

use super::*;
use crate::authenticator::Authenticator;

#[path = "../../tests/support/mod.rs"]
mod support;
use support::*;

struct TlsListener {
    tcp: TcpListener,
    acceptor: TlsAcceptor,
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (tcp, addr) = self.tcp.accept().await.unwrap();
            if let Ok(tls) = self.acceptor.accept(tcp).await {
                return (tls, addr);
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.tcp.local_addr()
    }
}

/// Ephemeral loopback HTTPS listener, its base URL, and the self-signed root to trust.
async fn bind_https() -> (TlsListener, String, reqwest::Certificate) {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    let key = PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());
    let server_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)
        .unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("https://{}", tcp.local_addr().unwrap());
    let listener = TlsListener {
        tcp,
        acceptor: TlsAcceptor::from(Arc::new(server_config)),
    };
    let root = reqwest::Certificate::from_der(cert.cert.der()).unwrap();
    (listener, base_url, root)
}

fn trusting(cfg: &AuthConfig, root: reqwest::Certificate) -> Authenticator {
    let mut auth = Authenticator::from_config(true, cfg).unwrap();
    Arc::get_mut(&mut auth.jwt.jwks).unwrap().client =
        client_builder().add_root_certificate(root).build().unwrap();
    auth
}

/// Plain-HTTP JWKS endpoint that counts the requests reaching it.
async fn plain_http_jwks() -> (String, Arc<AtomicUsize>) {
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/jwks", tcp.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let app = Router::new().route(
        "/jwks",
        get(move || async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Json(json!({"keys": []}))
        }),
    );
    tokio::spawn(async move { axum::serve(tcp, app).await });
    (url, hits)
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn oct_jwk() -> Value {
    json!({"kty": "oct", "use": "sig", "alg": "HS256", "kid": "hs-k1", "k": "c2VjcmV0"})
}

#[tokio::test]
async fn remote_jwks_skips_oct_keys() {
    let entry: JwkEntry = serde_json::from_value(oct_jwk()).unwrap();
    assert!(matches!(parse_jwk_entry(entry), Ok(None)));

    let rsa_der = STANDARD.decode(RSA_PKCS1_TEST_KEY_B64).unwrap();
    let rsa_kp = RsaKeyPair::from_der(&rsa_der).unwrap();
    let (rsa_n, rsa_e) = extract_rsa_jwk_n_e(rsa_kp.public().as_ref());
    let mixed = json!({"keys": [
        oct_jwk(),
        {"kty": "RSA", "kid": "rsa-k1",
         "n": URL_SAFE_NO_PAD.encode(rsa_n), "e": URL_SAFE_NO_PAD.encode(rsa_e)},
        {"kty": "OKP", "crv": "Ed25519", "kid": "ed-k1",
         "x": URL_SAFE_NO_PAD.encode([7u8; 32])},
    ]});

    let (listener, base_url, root) = bind_https().await;
    let app = Router::new().route("/jwks", get(move || async move { Json(mixed) }));
    tokio::spawn(async move { axum::serve(listener, app).await });

    let cfg = AuthConfig {
        jwt_jwks_urls: vec![format!("{base_url}/jwks")],
        jwt_audience: "fdsnws-api".into(),
        ..Default::default()
    };
    let auth = trusting(&cfg, root);
    assert_eq!(auth.refresh_jwks().await.unwrap(), 2);

    let forged = sign_hs256_jwt(
        b"secret",
        json!({"alg": "HS256", "kid": "hs-k1"}),
        json!({"sub": "x"}),
    );
    assert!(matches!(
        auth.verify_jwt(&forged),
        Err(AuthError::NotConfigured(_))
    ));
}

#[tokio::test]
async fn oidc_discovery_requires_https_jwks_uri() {
    let (http_jwks, hits) = plain_http_jwks().await;
    let (listener, base_url, root) = bind_https().await;
    let app = Router::new().route(
        "/.well-known/openid-configuration",
        get(move || async move { Json(json!({"jwks_uri": http_jwks})) }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await });

    let cfg = AuthConfig {
        jwt_oidc_issuers: vec![base_url],
        jwt_audience: "fdsnws-api".into(),
        ..Default::default()
    };
    let result = trusting(&cfg, root).refresh_jwks().await;
    assert!(
        matches!(result, Err(AuthError::JwksRefresh(_))),
        "{result:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn jwks_refresh_rejects_http_redirect() {
    let (http_jwks, hits) = plain_http_jwks().await;
    let (listener, base_url, root) = bind_https().await;
    let app = Router::new().route(
        "/jwks",
        get(move || async move { (StatusCode::FOUND, [(header::LOCATION, http_jwks)]) }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await });

    let cfg = AuthConfig {
        jwt_jwks_urls: vec![format!("{base_url}/jwks")],
        jwt_audience: "fdsnws-api".into(),
        ..Default::default()
    };
    let result = trusting(&cfg, root).refresh_jwks().await;
    assert!(
        matches!(result, Err(AuthError::JwksRefresh(_))),
        "{result:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);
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

    let (listener, base_url, root) = bind_https().await;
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

    let auth = trusting(&cfg, root);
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

    // A JWKS-verified token must name its issuer (#105).
    let no_iss = sign_eddsa_jwt(
        &ed_kp_1,
        json!({"alg": "EdDSA", "kid": "ed-k1", "typ": "JWT"}),
        json!({"aud": "fdsnws-api", "sub": "no-iss", "exp": now + 300}),
    );
    assert!(matches!(
        auth.verify_jwt(&no_iss),
        Err(AuthError::InvalidCredentials(msg)) if msg.contains("iss")
    ));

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
