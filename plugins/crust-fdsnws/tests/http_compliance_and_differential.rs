#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::header::{
    ACCEPT_ENCODING, AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_TYPE, HOST,
    HeaderName, HeaderValue, WWW_AUTHENTICATE,
};
use axum::http::{Method, Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use crust_auth::{
    DigestAlgorithm, DigestQop, UserPassEntry, compute_digest_response, format_digest_ha1_entry,
};
use crust_fdsnws::config::FdsnwsConfig;
use crust_fdsnws::error::{ErrorContext, NoDataCode, fdsn_nodata_response};
use crust_fdsnws::request::{
    ChannelFilter, GeoBBox, GeoBCircle, RequestOptions, ServiceKind, haversine_distance_deg,
    parse_fdsn_datetime, parse_fdsn_float,
};
use crust_fdsnws::runtime::FdsnwsState;
use crust_fdsnws::server::{
    AVAILABILITY_VERSION, DATASELECT_VERSION, EVENT_VERSION, ListenerContext, STATION_VERSION,
    build_router, build_tls_acceptor, install_rustls_ring_provider, serve_http, serve_tls,
};
use http_body_util::BodyExt;
use quick_xml::Reader;
use quick_xml::events::Event;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::TlsConnector;
use tower::ServiceExt;

async fn read_body_bytes(body: Body) -> Vec<u8> {
    body.collect()
        .await
        .expect("collect response body")
        .to_bytes()
        .to_vec()
}

async fn read_body_string(body: Body) -> String {
    String::from_utf8(read_body_bytes(body).await).expect("valid utf-8 body")
}

fn validate_obspy_wadl(xml: &str) -> Vec<(String, String, Option<String>)> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut saw_ns = false;
    let mut params = Vec::new();
    let mut active_param: Option<(String, bool)> = None;
    let mut in_doc = false;

    loop {
        match reader.read_event().expect("valid WADL xml") {
            Event::Start(e) => match e.name().as_ref() {
                "application" => {
                    for attr in e.attributes().filter_map(Result::ok) {
                        if attr.key.as_ref() == "xmlns"
                            && attr.value.as_ref() == "http://wadl.dev.java.net/2009/02"
                        {
                            saw_ns = true;
                        }
                    }
                }
                "param" => {
                    let mut name = None;
                    let mut xsd_type = None;
                    let mut default = None;
                    for attr in e.attributes().filter_map(Result::ok) {
                        let v = attr.value.into_owned();
                        match attr.key.as_ref() {
                            "name" => name = Some(v),
                            "type" => xsd_type = Some(v),
                            "default" => default = Some(v),
                            _ => {}
                        }
                    }
                    let name = name.expect("param name");
                    let xsd_type = xsd_type.expect("param xsd type");
                    assert!(
                        xsd_type.starts_with("xsd:"),
                        "param {name} must use xsd:* type, got {xsd_type}"
                    );
                    params.push((name.clone(), xsd_type, default));
                    active_param = Some((name, false));
                }
                "doc" if active_param.is_some() => in_doc = true,
                _ => {}
            },
            Event::Empty(e) => {
                assert_ne!(
                    e.name().as_ref(),
                    "param",
                    "ObsPy WADLParser requires non-empty <doc> inside every <param>"
                );
            }
            Event::Text(t) if in_doc => {
                if let Some((_, ref mut has_doc)) = active_param
                    && !t.as_ref().trim().is_empty()
                {
                    *has_doc = true;
                }
            }
            Event::End(e) => match e.name().as_ref() {
                "doc" => in_doc = false,
                "param" => {
                    let (name, has_doc) = active_param.take().expect("param close");
                    assert!(has_doc, "param '{name}' missing non-empty <doc>");
                }
                _ => {}
            },
            Event::Eof => break,
            _ => {}
        }
    }
    assert!(saw_ns, "missing WADL 2009/02 namespace");
    params
}

#[tokio::test]
async fn live_routes_version_wadl_openapi_healthz_metrics_and_placeholders() {
    let mut cfg = FdsnwsConfig::default();
    cfg.auth.eida_auth_enabled = true;
    cfg.auth.eida_hmac_secret = "test-hmac-secret-123456".to_string();
    cfg.services.allow_miniseed3 = true;
    cfg.services.event_geojson = true;
    cfg.services.station_includerestricted_default = true;
    cfg.metrics.prometheus_enabled = false;

    let state = FdsnwsState::new(cfg.clone()).unwrap();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    // /healthz
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let health: serde_json::Value =
        serde_json::from_slice(&read_body_bytes(resp.into_body()).await).unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["plugin"], "crust-fdsnws");

    // /metrics disabled by default -> FDSN 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let err_text = read_body_string(resp.into_body()).await;
    assert!(err_text.starts_with("Error 404: Not Found\n\n"));

    // Enable metrics dynamically via live config reload -> 200 Prometheus text
    cfg.metrics.prometheus_enabled = true;
    state.update_config(cfg).unwrap();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let metrics_text = read_body_string(resp.into_body()).await;
    assert!(metrics_text.contains("crust_fdsnws_requests_total"));

    // /openapi.json
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/openapi.json")
                .header(HOST, "fdsn.local")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let openapi: serde_json::Value =
        serde_json::from_slice(&read_body_bytes(resp.into_body()).await).unwrap();
    assert_eq!(openapi["openapi"], "3.1.0");
    assert_eq!(openapi["servers"][0]["url"], "http://fdsn.local");

    // /version and /application.wadl for all 4 services + ext/availability alias
    let version_cases = [
        ("/fdsnws/dataselect/1/version", DATASELECT_VERSION),
        ("/fdsnws/station/1/version", STATION_VERSION),
        ("/fdsnws/event/1/version", EVENT_VERSION),
        ("/fdsnws/availability/1/version", AVAILABILITY_VERSION),
        ("/fdsnws/ext/availability/1/version", AVAILABILITY_VERSION),
    ];
    for (path, expected_ver) in version_cases {
        let resp = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "path {path}");
        assert_eq!(
            resp.headers().get(CONTENT_TYPE).unwrap(),
            "text/plain; charset=utf-8"
        );
        assert_eq!(read_body_string(resp.into_body()).await, expected_ver);
    }

    for wadl_path in [
        "/fdsnws/dataselect/1/application.wadl",
        "/fdsnws/station/1/application.wadl",
        "/fdsnws/event/1/application.wadl",
        "/fdsnws/availability/1/application.wadl",
        "/fdsnws/ext/availability/1/application.wadl",
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(wadl_path)
                    .header(HOST, "fdsn.local")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "wadl {wadl_path}");
        assert_eq!(
            resp.headers().get(CONTENT_TYPE).unwrap(),
            "application/xml; charset=utf-8"
        );
        let xml = read_body_string(resp.into_body()).await;
        let params = validate_obspy_wadl(&xml);
        if wadl_path.contains("dataselect") {
            assert!(xml.contains("path=\"auth\""));
            assert!(xml.contains("miniseed3"));
            assert!(
                params
                    .iter()
                    .any(|(n, t, _)| n == "quality" && t == "xsd:string")
            );
        }
        if wadl_path.contains("station") {
            assert!(
                params
                    .iter()
                    .any(|(n, _, d)| n == "includerestricted" && d.as_deref() == Some("true"))
            );
        }
        if wadl_path.contains("event") {
            assert!(xml.contains("geojson"));
            assert!(
                params
                    .iter()
                    .any(|(n, t, _)| n == "eventid" && t == "xsd:string")
            );
        }
    }

    // Valid query hits clean FDSN 501 placeholder; invalid query returns FDSN 400; event POST -> 405
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU&sta=ANMO&loc=--&cha=BHZ")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);
    let body = read_body_string(resp.into_body()).await;
    assert!(body.starts_with("Error 501: Not Implemented\n\n"));
    assert!(body.contains("Usage details are available from"));
    assert!(body.contains("Request:\n"));
    assert!(body.contains("Request Submitted:\n"));
    assert!(body.contains("Service version:\n1.1.0\n"));

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?minlat=1e2")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/event/1/query")
                .body(Body::from("IU ANMO 00 BHZ 2024-01-01T00:00:00Z\n"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);

    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/dataselect/1/auth")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn uri_length_414_enforced_at_2000_byte_boundary() {
    let state = FdsnwsState::new(FdsnwsConfig::default()).unwrap();
    let app = build_router(state, ListenerContext::default());

    let prefix = "/fdsnws/station/1/query?sta=";
    // Exact 2000 bytes -> accepted by URI length middleware (reaches station handler -> 204)
    let exact_2000 = format!("{prefix}{}", "A".repeat(2000 - prefix.len()));
    assert_eq!(exact_2000.len(), 2000);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(exact_2000)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 2001 bytes -> rejected with 414 FDSN 5-section plain text error
    let over_2000 = format!("{prefix}{}", "A".repeat(2001 - prefix.len()));
    assert_eq!(over_2000.len(), 2001);
    let resp = app
        .oneshot(
            Request::builder()
                .uri(over_2000)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::URI_TOO_LONG);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap(),
        "text/plain; charset=utf-8"
    );
    let body = read_body_string(resp.into_body()).await;
    assert!(body.starts_with("Error 414: Request-URI Too Large\n\n"));
    assert!(body.contains("Service version:\n1.1.0\n"));
}

#[tokio::test]
async fn opt_in_gzip_and_zstd_compression_and_204_zero_header_hygiene() {
    let state = FdsnwsState::new(FdsnwsConfig::default()).unwrap();
    let app = build_router(state, ListenerContext::default());

    // 1. Without Accept-Encoding -> uncompressed, no Content-Encoding
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/application.wadl")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.headers().get(CONTENT_ENCODING).is_none());
    let plain = read_body_string(resp.into_body()).await;
    assert!(plain.contains("<application"));

    // 2. With Accept-Encoding: gzip -> gzip compressed
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/application.wadl")
                .header(ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get(CONTENT_ENCODING).unwrap(), "gzip");
    let gz_bytes = read_body_bytes(resp.into_body()).await;
    assert!(gz_bytes.starts_with(&[0x1f, 0x8b]), "valid gzip magic");

    // 3. With Accept-Encoding: zstd -> zstd compressed
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/application.wadl")
                .header(ACCEPT_ENCODING, "zstd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get(CONTENT_ENCODING).unwrap(), "zstd");
    let zstd_bytes = read_body_bytes(resp.into_body()).await;
    assert!(
        zstd_bytes.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]),
        "valid zstd magic"
    );

    // 4. 204 No Content via OPTIONS even with Accept-Encoding: gzip has zero Content-Type / Content-Disposition / Content-Encoding
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/fdsnws/station/1/query")
                .header(ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert!(resp.headers().get(CONTENT_TYPE).is_none());
    assert!(resp.headers().get(CONTENT_DISPOSITION).is_none());
    assert!(resp.headers().get(CONTENT_ENCODING).is_none());
    assert!(read_body_bytes(resp.into_body()).await.is_empty());

    // 5. Direct fdsn_nodata_response 204 zero-header hygiene
    let ctx = ErrorContext::now(
        "https://fdsn.example.org",
        "/fdsnws/station/1/query",
        "1.1.0",
    );
    let resp204 = fdsn_nodata_response(NoDataCode::NoContent, "empty", &ctx);
    assert_eq!(resp204.status(), StatusCode::NO_CONTENT);
    assert!(resp204.headers().get(CONTENT_TYPE).is_none());
    assert!(resp204.headers().get(CONTENT_DISPOSITION).is_none());
    assert!(read_body_bytes(resp204.into_body()).await.is_empty());
}

#[tokio::test]
async fn proxy_header_precedence_in_wadl_and_error_responses() {
    let mut cfg = FdsnwsConfig::default();
    cfg.http.trust_proxy_headers = true;
    cfg.http.trusted_proxies = vec!["10.0.0.0/8".to_string()];

    let state = FdsnwsState::new(cfg.clone()).unwrap();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    // Trusted proxy peer -> X-Forwarded-Proto & X-Forwarded-Host applied
    let mut req = Request::builder()
        .uri("/fdsnws/dataselect/1/application.wadl")
        .header(HOST, "backend.internal:8080")
        .header(
            HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("https"),
        )
        .header(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("data.example.org"),
        )
        .body(Body::empty())
        .unwrap();
    req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(10, 42, 0, 7)),
        50000,
    )));
    let resp = app.clone().oneshot(req).await.unwrap();
    let xml = read_body_string(resp.into_body()).await;
    assert!(xml.contains("base=\"https://data.example.org/fdsnws/dataselect/1\""));

    // Untrusted peer -> X-Forwarded-* ignored, falls back to listener scheme + Host
    let mut req_untrusted = Request::builder()
        .uri("/fdsnws/dataselect/1/application.wadl")
        .header(HOST, "backend.internal:8080")
        .header(
            HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("https"),
        )
        .header(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("spoofed.attacker.test"),
        )
        .body(Body::empty())
        .unwrap();
    req_untrusted
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9)),
            50001,
        )));
    let resp = app.clone().oneshot(req_untrusted).await.unwrap();
    let xml = read_body_string(resp.into_body()).await;
    assert!(xml.contains("base=\"http://backend.internal:8080/fdsnws/dataselect/1\""));
    assert!(!xml.contains("spoofed.attacker.test"));

    // Non-empty public_base_url overrides both trusted proxy headers and Host
    cfg.http.public_base_url = "https://official.example.edu/".to_string();
    state.update_config(cfg).unwrap();
    let mut req_override = Request::builder()
        .uri("/fdsnws/dataselect/1/query?badparam=1")
        .header(HOST, "backend.internal:8080")
        .header(
            HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("http"),
        )
        .header(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("proxy.example.org"),
        )
        .body(Body::empty())
        .unwrap();
    req_override
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(10, 42, 0, 7)),
            50002,
        )));
    let resp = app.oneshot(req_override).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let err_body = read_body_string(resp.into_body()).await;
    assert!(err_body.contains(
        "Usage details are available from https://official.example.edu/fdsnws/dataselect/1/"
    ));
    assert!(err_body.contains("https://official.example.edu/fdsnws/dataselect/1/query?badparam=1"));
}

#[tokio::test]
async fn independent_http_and_tls_listeners_serve_concurrently_with_alpn_h2() {
    install_rustls_ring_provider();

    let dir = tempfile::TempDir::new().unwrap();
    let cert_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, cert_key.cert.pem()).unwrap();
    std::fs::write(&key_path, cert_key.key_pair.serialize_pem()).unwrap();

    let state = FdsnwsState::new(FdsnwsConfig::default()).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Bind independent HTTP and TLS listeners on ephemeral ports
    let http_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_tcp.local_addr().unwrap();
    let tls_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = tls_tcp.local_addr().unwrap();

    let acceptor = build_tls_acceptor(
        cert_path.to_str().unwrap(),
        key_path.to_str().unwrap(),
        true,
    )
    .expect("build TLS acceptor");

    let http_task = tokio::spawn(serve_http(
        http_tcp,
        Arc::clone(&state),
        shutdown_rx.clone(),
    ));
    let tls_task = tokio::spawn(serve_tls(
        tls_tcp,
        acceptor,
        Arc::clone(&state),
        shutdown_rx,
    ));

    // 1. Plaintext HTTP/1.1 request
    let mut tcp = TcpStream::connect(http_addr).await.unwrap();
    tcp.write_all(b"GET /fdsnws/dataselect/1/version HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut http_buf = String::new();
    tcp.read_to_string(&mut http_buf).await.unwrap();
    assert!(http_buf.starts_with("HTTP/1.1 200 OK"));
    assert!(http_buf.ends_with(DATASELECT_VERSION));

    // 2. TLS HTTP/1.1 request verifying https:// listener scheme in WADL
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_key.cert.der().clone()).unwrap();
    let mut client_cfg_h1 = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(root_store.clone())
    .with_no_client_auth();
    client_cfg_h1.alpn_protocols = vec![b"http/1.1".to_vec()];

    let connector_h1 = TlsConnector::from(Arc::new(client_cfg_h1));
    let stream = TcpStream::connect(tls_addr).await.unwrap();
    let server_name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls_stream = connector_h1
        .connect(server_name.clone(), stream)
        .await
        .unwrap();
    assert_eq!(
        tls_stream.get_ref().1.alpn_protocol(),
        Some(b"http/1.1".as_slice())
    );
    tls_stream
        .write_all(
            b"GET /fdsnws/station/1/application.wadl HTTP/1.1\r\nHost: localhost:8443\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
    let mut tls_buf = String::new();
    tls_stream.read_to_string(&mut tls_buf).await.unwrap();
    assert!(tls_buf.starts_with("HTTP/1.1 200 OK"));
    assert!(tls_buf.contains("base=\"https://localhost:8443/fdsnws/station/1\""));

    // 3. TLS ALPN h2 negotiation check
    let mut client_cfg_h2 = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(root_store)
    .with_no_client_auth();
    client_cfg_h2.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let connector_h2 = TlsConnector::from(Arc::new(client_cfg_h2));
    let stream_h2 = TcpStream::connect(tls_addr).await.unwrap();
    let tls_h2 = connector_h2.connect(server_name, stream_h2).await.unwrap();
    assert_eq!(tls_h2.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
    drop(tls_h2);

    let _ = shutdown_tx.send(true);
    http_task.await.unwrap().unwrap();
    tls_task.await.unwrap().unwrap();
}

/// Tier-1 differential oracle suite verified against SeisComP/main@v7 `request.py` & `http.py`
/// edge cases (wildcards, `--` empty location, FloatChars, antimeridian wrap, Haversine circle,
/// 5-vs-6-token POST, and 5-section error formatting).
#[test]
fn tier1_differential_seiscomp_v7_request_and_http_parity() {
    // 1. Wildcards & `--` empty location matching (request.py:90-100)
    let filter = ChannelFilter {
        net: Some(vec!["G?".to_string(), "IU".to_string()]),
        sta: Some(vec!["A*O".to_string(), "BER".to_string()]),
        loc: Some(vec!["--".to_string(), "0?".to_string()]),
        cha: Some(vec!["BH?".to_string(), "HHZ".to_string()]),
    };
    assert!(filter.match_nslc("GE", "BER", "", "BHZ"));
    assert!(filter.match_nslc("GE", "BER", "--", "BHN"));
    assert!(filter.match_nslc("IU", "ANMO", "00", "HHZ"));
    assert!(!filter.match_nslc("ge", "BER", "", "BHZ")); // case-sensitive per fnmatchcase
    assert!(!filter.match_nslc("IU", "ANMO", "10", "BHZ"));
    assert!(!filter.match_nslc("IU", "ANMO", "", "LHZ"));

    // 2. FloatChars validation (request.py:27, 442-446)
    for (raw, expected) in [
        ("0", 0.0),
        ("-90", -90.0),
        ("45.125", 45.125),
        ("-.5", -0.5),
    ] {
        assert_eq!(
            parse_fdsn_float("lat", raw, Some(-90.0), Some(90.0)).unwrap(),
            expected
        );
    }
    for rejected in ["1e0", "1E+2", "+45.0", "1.0e-5", "nan", "inf"] {
        assert!(parse_fdsn_float("lat", rejected, Some(-90.0), Some(90.0)).is_err());
    }

    // 3. Antimeridian wrap BBox (request.py:154-159, 220-221)
    let dateline_box = GeoBBox {
        min_lat: Some(-20.0),
        max_lat: Some(20.0),
        min_lon: Some(170.0),
        max_lon: Some(-170.0),
    };
    assert!(dateline_box.crosses_antimeridian());
    assert!(dateline_box.contains(0.0, 170.0));
    assert!(dateline_box.contains(0.0, 179.9));
    assert!(dateline_box.contains(0.0, -179.9));
    assert!(dateline_box.contains(0.0, -170.0));
    assert!(!dateline_box.contains(0.0, 169.9));
    assert!(!dateline_box.contains(0.0, -169.9));
    assert!(!dateline_box.contains(0.0, 0.0));

    // 4. Haversine BCircle annulus (request.py:228-235)
    let ring = GeoBCircle {
        lat: 0.0,
        lon: 179.0,
        min_radius: Some(1.0),
        max_radius: Some(5.0),
    };
    assert!(!ring.contains(0.0, 179.5)); // 0.5 deg < min_radius 1.0
    assert!(ring.contains(0.0, -179.0)); // 2.0 deg across antimeridian -> inside
    assert!(!ring.contains(0.0, -170.0)); // 11.0 deg -> outside
    let d_wrap = haversine_distance_deg(0.0, 179.0, 0.0, -179.0);
    assert!((d_wrap - 2.0).abs() < 1e-9);

    // 5. POST 5-token vs 6-token stream lines + global params anywhere + comments (request.py:520-610)
    let limits = crust_fdsnws::config::LimitsConfig::default();
    let post_body = b"\
# SeisComP v7 test/data/post style
IU ANMO 00 BHZ 2024-01-01T00:00:00 2024-01-01T01:00:00
GE APE -- BH? 2024-01-01T00:00:00Z
format = text
nodata = 404
level = channel
";
    let parsed =
        RequestOptions::parse_post(ServiceKind::Station, post_body, &limits, &["xml", "text"])
            .expect("valid station POST");
    assert_eq!(parsed.format, "text");
    assert_eq!(parsed.nodata, NoDataCode::NotFound);
    assert_eq!(parsed.level.as_deref(), Some("channel"));
    assert_eq!(parsed.streams.len(), 2);
    assert_eq!(
        parsed.streams[0].start,
        parse_fdsn_datetime("2024-01-01T00:00:00Z").unwrap()
    );
    assert!(parsed.streams[0].end.is_some());
    assert!(parsed.streams[1].end.is_none());
    assert!(parsed.streams[1].channel.match_loc(""));

    // Reject 4-token or 7-token stream lines with 400
    assert!(
        RequestOptions::parse_post(
            ServiceKind::Dataselect,
            b"IU ANMO 00 BHZ\n",
            &limits,
            &["miniseed"]
        )
        .is_err()
    );
    assert!(
        RequestOptions::parse_post(
            ServiceKind::Dataselect,
            b"IU ANMO 00 BHZ 2024-01-01 2024-01-02 EXTRA\n",
            &limits,
            &["miniseed"]
        )
        .is_err()
    );

    // Reject SeisComP's `updateafter` typo on station GET, accept canonical `updatedafter`
    assert!(
        RequestOptions::parse_get(
            ServiceKind::Station,
            "updateafter=2024-01-01T00:00:00Z",
            &["xml", "text"]
        )
        .is_err()
    );
    let ok_updated = RequestOptions::parse_get(
        ServiceKind::Station,
        "updatedafter=2024-01-01T00:00:00Z",
        &["xml", "text"],
    )
    .expect("canonical updatedafter accepted");
    assert!(ok_updated.updated_after.is_some());

    // Eventid mutual exclusion strictly rejects eventtype too (fixing SeisComP bug)
    assert!(
        RequestOptions::parse_get(
            ServiceKind::Event,
            "eventid=ev1&eventtype=earthquake",
            &["xml", "text"]
        )
        .is_err()
    );
    let ok_ev = RequestOptions::parse_get(
        ServiceKind::Event,
        "eventid=ev1&eventid=ev2&includeallorigins=true",
        &["xml", "text"],
    )
    .expect("eventid with detail flags accepted");
    assert_eq!(ok_ev.event_ids, vec!["ev1", "ev2"]);
    assert_eq!(ok_ev.include_all_origins, Some(true));
}

fn sign_hs256_jwt(secret: &str, sub: &str, stations: &[&str], exp_secs: u64) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let stations_json: Vec<String> = stations.iter().map(|s| format!("\"{s}\"")).collect();
    let payload_json = format!(
        r#"{{"sub":"{sub}","exp":{exp_secs},"stations":[{}]}}"#,
        stations_json.join(",")
    );
    let payload = URL_SAFE_NO_PAD.encode(payload_json.as_bytes());
    let signing_input = format!("{header}.{payload}");
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
    let sig = ring::hmac::sign(&key, signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(sig.as_ref());
    format!("{signing_input}.{sig_b64}")
}

fn parse_digest_challenge_field<'a>(header: &'a str, key: &str) -> Option<&'a str> {
    let rest = header.strip_prefix("Digest ")?;
    let prefix = format!("{key}=");
    for part in rest.split(',') {
        let trimmed = part.trim();
        if let Some(val) = trimmed.strip_prefix(&prefix) {
            return Some(val.trim_matches('"'));
        }
    }
    None
}

fn build_digest_auth_header(
    www_auth: &str,
    username: &str,
    password: &str,
    method: &str,
    uri: &str,
) -> String {
    let realm = parse_digest_challenge_field(www_auth, "realm").unwrap();
    let nonce = parse_digest_challenge_field(www_auth, "nonce").unwrap();
    let opaque = parse_digest_challenge_field(www_auth, "opaque").unwrap();
    let qop = parse_digest_challenge_field(www_auth, "qop").unwrap_or("auth");
    let alg_str = parse_digest_challenge_field(www_auth, "algorithm").unwrap_or("MD5");
    let alg = DigestAlgorithm::parse_rfc(alg_str).unwrap();

    let ha1 = crust_auth::compute_digest_ha1(alg, username, realm, password);
    let nc = "00000001";
    let cnonce = "0a4f113b";
    let response = compute_digest_response(
        alg,
        &ha1,
        method,
        uri,
        nonce,
        Some(DigestQop { qop, nc, cnonce }),
    );
    format!(
        "Digest username=\"{username}\", realm=\"{realm}\", nonce=\"{nonce}\", uri=\"{uri}\", algorithm={alg_str}, qop={qop}, nc={nc}, cnonce=\"{cnonce}\", opaque=\"{opaque}\", response=\"{response}\""
    )
}

#[tokio::test]
async fn queryauth_extentauth_options_and_digest_jwt_verification() {
    let jwt_secret = "integration-hs256-jwt-secret-key-0123456";
    let mut cfg = FdsnwsConfig::default();
    cfg.auth.digest_realm = "fdsnws".to_string();
    cfg.auth.digest_nonce_secret = "integration-digest-nonce-secret-012345".to_string();
    cfg.auth.digest_algorithm = DigestAlgorithm::Sha256;
    cfg.auth.jwt_hs256_secret = jwt_secret.to_string();
    cfg.auth.users = vec![
        UserPassEntry {
            username: "alice".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "alice",
                "fdsnws",
                "alice-secret",
            ),
            allow_stations: vec!["IU.*".to_string()],
        },
        UserPassEntry {
            username: "bob".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Md5,
                "bob",
                "fdsnws",
                "bob-secret",
            ),
            allow_stations: vec!["IU.*".to_string()],
        },
    ];

    let state = FdsnwsState::new(cfg.clone()).unwrap();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    // 1. OPTIONS preflight passes unauthenticated on *queryauth and *extentauth
    for path in [
        "/fdsnws/dataselect/1/queryauth",
        "/fdsnws/availability/1/queryauth",
        "/fdsnws/availability/1/extentauth",
        "/fdsnws/ext/availability/1/queryauth",
        "/fdsnws/ext/availability/1/extentauth",
    ] {
        let opt_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::OPTIONS)
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(opt_resp.status(), StatusCode::NO_CONTENT, "OPTIONS {path}");

        // Unauthenticated GET returns 401 + WWW-Authenticate: Digest + 5-section FDSN body
        let uri = format!("{path}?net=IU");
        let unauth = app
            .clone()
            .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED, "GET {uri}");
        let www_auth = unauth
            .headers()
            .get(WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok())
            .unwrap()
            .to_string();
        assert!(
            www_auth.starts_with("Digest "),
            "expected Digest challenge on {uri}, got {www_auth}"
        );
        assert!(www_auth.contains("algorithm=SHA-256"));

        let auth_hdr = build_digest_auth_header(&www_auth, "alice", "alice-secret", "GET", &uri);
        let authed = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(&uri)
                    .header(AUTHORIZATION, auth_hdr)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        // Passes auth layer cleanly: dataselect remains Wave F3 placeholder, while availability returns 204 when empty.
        let expected_status = if path.starts_with("/fdsnws/dataselect/") {
            StatusCode::NOT_IMPLEMENTED
        } else {
            StatusCode::NO_CONTENT
        };
        assert_eq!(authed.status(), expected_status, "authed {uri}");
    }

    // 2. Verify MD5 Digest path via dynamic config update
    let mut md5_cfg = cfg.clone();
    md5_cfg.auth.digest_algorithm = DigestAlgorithm::Md5;
    state.update_config(md5_cfg).unwrap();

    let md5_uri = "/fdsnws/availability/1/queryauth?net=IU";
    let md5_challenge_resp = app
        .clone()
        .oneshot(Request::builder().uri(md5_uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(md5_challenge_resp.status(), StatusCode::UNAUTHORIZED);
    let md5_www_auth = md5_challenge_resp
        .headers()
        .get(WWW_AUTHENTICATE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(md5_www_auth.contains("algorithm=MD5"));

    let md5_auth_hdr = build_digest_auth_header(&md5_www_auth, "bob", "bob-secret", "GET", md5_uri);
    let md5_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(md5_uri)
                .header(AUTHORIZATION, md5_auth_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(md5_ok.status(), StatusCode::NO_CONTENT);

    // 3. Bearer JWT authentication on /queryauth and /query, plus invalid token rejection on /query
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let valid_jwt = sign_hs256_jwt(
        jwt_secret,
        "researcher@example.org",
        &["IU.*"],
        now_secs + 3600,
    );
    let ok_bearer_queryauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/queryauth?net=IU")
                .header(AUTHORIZATION, format!("Bearer {valid_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_bearer_queryauth.status(), StatusCode::NOT_IMPLEMENTED);

    let ok_bearer_query = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU")
                .header(AUTHORIZATION, format!("Bearer {valid_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_bearer_query.status(), StatusCode::NOT_IMPLEMENTED);

    let bad_jwt = sign_hs256_jwt(
        "wrong-secret-01234567890123456789",
        "intruder@example.org",
        &["*.*"],
        now_secs + 3600,
    );
    let invalid_bearer_query = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/dataselect/1/query?net=IU")
                .header(AUTHORIZATION, format!("Bearer {bad_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(invalid_bearer_query.status(), StatusCode::UNAUTHORIZED);
    let bearer_www = invalid_bearer_query
        .headers()
        .get(WWW_AUTHENTICATE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(bearer_www.starts_with("Bearer error=\"invalid_token\""));
}

#[tokio::test]
async fn eida_auth_bridge_token_exchange_and_digest_roundtrip() {
    let jwt_secret = "eida-jwt-secret-key-0123456789abcdef";
    let mut cfg = FdsnwsConfig::default();
    cfg.auth.digest_realm = "fdsnws".to_string();
    cfg.auth.digest_algorithm = DigestAlgorithm::Sha256;
    cfg.auth.jwt_hs256_secret = jwt_secret.to_string();
    cfg.auth.eida_auth_enabled = false;
    cfg.auth.eida_hmac_secret = "eida-hmac-secret-key-0123456789abcdef".to_string();

    let state = FdsnwsState::new(cfg.clone()).unwrap();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let valid_jwt = sign_hs256_jwt(
        jwt_secret,
        "eida-user@example.org",
        &["IU.ANMO"],
        now_secs + 600,
    );

    // Disabled EIDA bridge returns 404
    let disabled_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/dataselect/1/auth")
                .body(Body::from(valid_jwt.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disabled_resp.status(), StatusCode::NOT_FOUND);

    // Enable EIDA bridge dynamically
    cfg.auth.eida_auth_enabled = true;
    state.update_config(cfg).unwrap();

    // Missing token -> 400 Bad Request
    let empty_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/dataselect/1/auth")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_resp.status(), StatusCode::BAD_REQUEST);

    // Invalid token -> 401 Bearer error="invalid_token"
    let invalid_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/dataselect/1/auth")
                .body(Body::from("not.a.valid.jwt"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(invalid_resp.status(), StatusCode::UNAUTHORIZED);
    assert!(
        invalid_resp
            .headers()
            .get(WWW_AUTHENTICATE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("Bearer error=\"invalid_token\"")
    );

    // Valid JWT -> 200 text/plain `eida1.<payload>.<mac>:<password>`
    let exchange_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/dataselect/1/auth")
                .body(Body::from(valid_jwt))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(exchange_resp.status(), StatusCode::OK);
    let ct = exchange_resp
        .headers()
        .get(CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(ct.starts_with("text/plain"));
    let creds_body = read_body_string(exchange_resp.into_body()).await;
    let (eida_user, eida_pass) = creds_body
        .trim()
        .split_once(':')
        .expect("expected username:password body");
    assert!(eida_user.starts_with("eida1."));
    assert!(!eida_pass.is_empty());

    // Authenticate against /fdsnws/dataselect/1/queryauth with minted EIDA Digest credentials
    let target_uri = "/fdsnws/dataselect/1/queryauth?net=IU&sta=ANMO";
    let challenge = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(target_uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(challenge.status(), StatusCode::UNAUTHORIZED);
    let www_auth = challenge
        .headers()
        .get(WWW_AUTHENTICATE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let digest_hdr = build_digest_auth_header(&www_auth, eida_user, eida_pass, "GET", target_uri);
    let authed_resp = app
        .oneshot(
            Request::builder()
                .uri(target_uri)
                .header(AUTHORIZATION, digest_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(authed_resp.status(), StatusCode::NOT_IMPLEMENTED);
}
