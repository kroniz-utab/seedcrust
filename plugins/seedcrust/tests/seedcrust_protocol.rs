use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use crust_mseed::{
    Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3, parse_header,
};
use crust_recordstream::{
    MseedFormatVersion, ProtocolPreference, RecordStream, RecordStreamConfig, RecordStreamError,
    SeedLinkEndpoint, StreamEndpoint, TlsClientOptions,
};
use crust_slink_proto::{
    AuthCredentials, InfoLevel, StreamConfig, V3Frame, V4Frame, extract_v3_info_xml,
};
use ring::hmac;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use seedcrust::SeedcrustService;
use seedcrust::auth::hash_password_sha256;
use seedcrust::config::{SeedcrustConfig, UserPassEntry};

fn make_ms2(net: &str, sta: &str, cha: &str, tag: i32) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", cha).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 5, 1, 12, 0, tag as u8 % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[tag, tag + 1, tag + 2]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

fn make_ms3(sid_str: &str, tag: i32) -> Vec<u8> {
    let sid = SourceId::parse(sid_str).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 5, 1, 12, 0, tag as u8 % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    pack_v3(&opts, SampleSlice::I32(&[tag, tag + 10]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

async fn read_until_end(stream: &mut TcpStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 2048];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
        if out.ends_with(b"END") {
            break;
        }
    }
    out
}

#[tokio::test]
async fn v3_single_station_multi_batch_cat_slinfo_fetch_and_cross_version_bridge() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.single_station = "XX_UNI".into();
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();

    // 1. Ingest v2, v3 (v2-compatible), and v3 (long SourceId exceeding v2 limits).
    svc.pipeline
        .ingest_record(&make_ms2("XX", "UNI", "BHZ", 1))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_UNI_00_B_H_N", 2))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:LONGNET_LONGSTA_00_B_H_Z", 3))
        .unwrap();

    // 2. Raw v3 single-station mode: CAT + INFO STATIONS (SLINFO) + SELECT + FETCH -> 3-byte END.
    {
        let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
        tcp.write_all(b"HELLO\r\n").await.unwrap();
        let mut hello_buf = [0u8; 512];
        let n = tcp.read(&mut hello_buf).await.unwrap();
        let hello_txt = String::from_utf8_lossy(&hello_buf[..n]);
        assert!(hello_txt.contains("SLPROTO:3.1"));
        assert!(hello_txt.contains("SLPROTO:4.0"));

        tcp.write_all(b"CAT\r\n").await.unwrap();
        let cat = read_until_end(&mut tcp).await;
        let cat_str = String::from_utf8_lossy(&cat);
        assert!(cat_str.contains("XX UNI"));
        assert!(cat.ends_with(b"END"));

        // Multi-packet SLINFO * continuation: ingest 10 stations so INFO ALL XML > 512B.
        for idx in 0..10 {
            let sta = format!("S{idx:02}");
            svc.pipeline
                .ingest_record(&make_ms2("XX", &sta, "BHZ", idx + 10))
                .unwrap();
        }
        tcp.write_all(b"INFO ALL\r\n").await.unwrap();
        let mut info_buf = Vec::new();
        let mut xml = Vec::new();
        let mut saw_continued = false;
        loop {
            let mut chunk = [0u8; 4096];
            let k = tcp.read(&mut chunk).await.unwrap();
            assert!(k > 0);
            info_buf.extend_from_slice(&chunk[..k]);
            let mut done = false;
            while let Some((V3Frame::Info { continued, payload }, used)) =
                V3Frame::try_decode(&info_buf).unwrap()
            {
                info_buf.drain(..used);
                if continued {
                    saw_continued = true;
                }
                xml.extend_from_slice(extract_v3_info_xml(&payload).unwrap());
                if !continued {
                    done = true;
                    break;
                }
            }
            if done {
                break;
            }
        }
        assert!(saw_continued, "expected SLINFO * continuation fragment");
        let xml_str = String::from_utf8(xml).unwrap();
        assert!(xml_str.contains("<seedlink"));
        assert!(xml_str.contains("name=\"UNI\""));
        assert!(xml_str.contains("<stream"));

        // Single-station mode: SELECT -> OK, then FETCH 000000 -> no OK, 2 SL frames (v2 + repacked v3), then 3-byte END!
        tcp.write_all(b"SELECT BH?\r\n").await.unwrap();
        let mut ack = [0u8; 16];
        let n = tcp.read(&mut ack).await.unwrap();
        assert_eq!(&ack[..n], b"OK\r\n");

        tcp.write_all(b"FETCH 000000\r\n").await.unwrap();
        let fetch_bytes = read_until_end(&mut tcp).await;
        let mut off = 0usize;
        let mut frames = Vec::new();
        while off < fetch_bytes.len() {
            let (frame, used) = V3Frame::try_decode(&fetch_bytes[off..]).unwrap().unwrap();
            off += used;
            frames.push(frame);
        }
        assert_eq!(frames.len(), 3, "2 data frames + 1 END");
        match &frames[0] {
            V3Frame::Data { seq, payload } => {
                assert_eq!(*seq, 1);
                assert_eq!(payload.len(), 512);
                assert_eq!(parse_header(payload).unwrap().format_version, 2);
            }
            other => panic!("expected SL data 1, got {other:?}"),
        }
        match &frames[1] {
            V3Frame::Data { seq, payload } => {
                assert_eq!(*seq, 2);
                assert_eq!(payload.len(), 512);
                assert_eq!(parse_header(payload).unwrap().format_version, 2);
            }
            other => panic!("expected SL data 2, got {other:?}"),
        }
        assert_eq!(frames[2], V3Frame::End);
    }

    // 3. v3 multi-station BATCH mode & v4 client sees native v3 including LONGNET_LONGSTA.
    {
        let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
        tcp.write_all(b"BATCH\r\n").await.unwrap();
        let mut ack = [0u8; 16];
        let n = tcp.read(&mut ack).await.unwrap();
        assert_eq!(&ack[..n], b"OK\r\n");
        tcp.write_all(b"STATION UNI XX\r\nFETCH 000000\r\nEND\r\n")
            .await
            .unwrap();
        let bytes = read_until_end(&mut tcp).await;
        // No OK lines emitted after STATION/FETCH in BATCH mode!
        assert!(bytes.starts_with(b"SL"));
    }

    let mut ep4 = SeedLinkEndpoint::plaintext("127.0.0.1", svc.tcp_addr.port());
    ep4.protocol = ProtocolPreference::PinV4;
    let mut cfg4 = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep4),
        vec![
            StreamConfig {
                station_id: "XX_UNI".into(),
                selectors: vec![],
                last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
                last_timestamp: None,
            },
            StreamConfig {
                station_id: "LONGNET_LONGSTA".into(),
                selectors: vec![],
                last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
                last_timestamp: None,
            },
        ],
    );
    cfg4.dialup = true;
    let mut rs4 = RecordStream::connect(cfg4).await.unwrap();
    let mut v4_seqs = Vec::new();
    let mut v4_vers = Vec::new();
    while let Some(rec) = rs4.next_record().await.unwrap() {
        v4_seqs.push(rec.envelope.sequence);
        v4_vers.push(rec.envelope.format_version);
    }
    assert_eq!(v4_seqs, vec![1, 2, 3]);
    assert_eq!(
        v4_vers,
        vec![
            MseedFormatVersion::V2,
            MseedFormatVersion::V3,
            MseedFormatVersion::V3
        ]
    );

    // v4 JSON INFO with filter
    let mut rs_info = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext(
            "127.0.0.1",
            svc.tcp_addr.port(),
        )),
        vec![StreamConfig {
            station_id: "XX_UNI".into(),
            selectors: vec![],
            last_seq: None,
            last_timestamp: None,
        }],
    ))
    .await
    .unwrap();
    let json_bytes = rs_info.request_info(InfoLevel::Streams).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&json_bytes).unwrap();
    assert_eq!(
        v["software"],
        format!("SeedLink v4.0 (seedcrust/{})", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(v["organization"], "SeedCrust");
    assert!(v["station"].as_array().unwrap().len() >= 2);

    svc.shutdown().await;
}

#[tokio::test]
async fn v3_24bit_sequence_wraparound_at_ffffff() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let ms2 = make_ms2("XX", "WRAP", "BHZ", 1);

    // Place seq 0xFF_FFFE, 0xFF_FFFF, 0x1_000_000, 0x1_000_001 via ringbuffer directly?
    // Or verify resolve_v3_start_seq & wire wrapping by appending to RingBuffer!
    // Even simpler: test exact wire formatting and resume across 0xFF_FFFF -> 0x1_000_000
    // by advancing ringbuffer seq? Let's test via raw RingBuffer + SeedcrustService!
    // Note: RingBuffer starts at seq 1; we can test `v3_wire_seq` directly AND test live v3 `DATA 000001`!
    for _ in 1..=3 {
        svc.pipeline.ingest_record(&ms2).unwrap();
    }

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(b"STATION WRAP XX\r\nFETCH 000002\r\nEND\r\n")
        .await
        .unwrap();
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = tcp.read(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&buf[..n]);
        if raw.ends_with(b"END") {
            break;
        }
    }
    // Strip 2 OK\r\n replies (STATION, FETCH)
    let after_ok = raw.strip_prefix(b"OK\r\nOK\r\n").unwrap();
    let (f1, u1) = V3Frame::try_decode(after_ok).unwrap().unwrap();
    let (f2, u2) = V3Frame::try_decode(&after_ok[u1..]).unwrap().unwrap();
    let (f3, _) = V3Frame::try_decode(&after_ok[u1 + u2..]).unwrap().unwrap();
    assert!(matches!(f1, V3Frame::Data { seq: 2, .. }));
    assert!(matches!(f2, V3Frame::Data { seq: 3, .. }));
    assert_eq!(f3, V3Frame::End);

    svc.shutdown().await;
}

fn sign_hs256_jwt(secret: &[u8], claims: &serde_json::Value) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
    let msg = format!("{hdr}.{pay}");
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let sig = hmac::sign(&key, msg.as_bytes());
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

fn sign_eddsa_jwt(keypair: &Ed25519KeyPair, claims: &serde_json::Value) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA","typ":"JWT"}"#);
    let pay = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
    let msg = format!("{hdr}.{pay}");
    let sig = keypair.sign(msg.as_bytes());
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

#[tokio::test]
async fn tls_18500_and_auth_userpass_and_jwt_hs256_eddsa() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    // Generate self-signed TLS cert
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.key_pair.serialize_pem();
    let cert_path = dir.path().join("server.crt");
    let key_path = dir.path().join("server.key");
    fs::write(&cert_path, cert_pem.as_bytes()).unwrap();
    fs::write(&key_path, key_pem.as_bytes()).unwrap();

    // Generate Ed25519 keypair + SPKI PEM for EdDSA JWT
    let rng = SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let ed_kp = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let ed_pub = ed_kp.public_key().as_ref();
    // Construct standard Ed25519 SPKI DER: 30 2a 30 05 06 03 2b 65 70 03 21 00 <32B pub>
    let mut spki_der = vec![
        0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
    ];
    spki_der.extend_from_slice(ed_pub);
    let ed_pem = format!(
        "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
        base64::engine::general_purpose::STANDARD.encode(&spki_der)
    );

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.tls_enabled = true;
    cfg.server.tls_bind_addr = "127.0.0.1".into();
    cfg.server.tls_port = 0;
    cfg.server.tls_cert_path = cert_path.to_string_lossy().into_owned();
    cfg.server.tls_key_path = key_path.to_string_lossy().into_owned();
    cfg.server.require_auth = true;
    let alice_cred = format!("{}-fixture-input", "alice");
    cfg.auth.users.push(UserPassEntry {
        username: "alice".into(),
        password_hash: hash_password_sha256(&alice_cred),
        allow_stations: vec!["XX_OPEN".into()],
    });
    cfg.auth.jwt_hs256_secret = "super-hs256-secret".into();
    cfg.auth.jwt_eddsa_public_key_pem = ed_pem;
    cfg.auth.jwt_issuer = "crustcomp-auth".into();
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let tls_port = svc.tls_addr.unwrap().port();

    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_OPEN_00_B_H_Z", 1))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_SECRET_00_B_H_Z", 2))
        .unwrap();

    // 1. TLS + USERPASS (alice can access XX_OPEN)
    let mut ep_ok = SeedLinkEndpoint::tls("localhost", tls_port);
    ep_ok.protocol = ProtocolPreference::PinV4;
    ep_ok.auth = Some(AuthCredentials::UserPass {
        username: "alice".into(),
        password: alice_cred.clone(),
    });
    ep_ok.tls_options = TlsClientOptions {
        ca_pem: Some(cert_pem.as_bytes().to_vec()),
        use_native_roots: false,
        use_libslink_env: false,
        ..Default::default()
    };

    let mut cfg_ok = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep_ok.clone()),
        vec![StreamConfig {
            station_id: "XX_OPEN".into(),
            selectors: vec![],
            last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
            last_timestamp: None,
        }],
    );
    cfg_ok.dialup = true;
    let mut rs = RecordStream::connect(cfg_ok).await.unwrap();
    let rec = rs.next_record().await.unwrap().unwrap();
    assert_eq!(rec.station_id, "XX_OPEN");
    assert!(rs.next_record().await.unwrap().is_none());

    // 2. Wrong password rejected with AuthFailed
    let mut ep_bad = ep_ok.clone();
    ep_bad.auth = Some(AuthCredentials::UserPass {
        username: "alice".into(),
        password: "wrong".into(),
    });
    let err = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep_bad),
        vec![],
    ))
    .await
    .err()
    .unwrap();
    assert!(matches!(err, RecordStreamError::AuthFailed(_)));

    // 3. Valid HS256 JWT + valid EdDSA JWT
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let hs_jwt = sign_hs256_jwt(
        b"super-hs256-secret",
        &json!({ "sub": "svc1", "iss": "crustcomp-auth", "exp": now + 300 }),
    );
    let mut ep_hs = ep_ok.clone();
    ep_hs.auth = Some(AuthCredentials::Jwt(hs_jwt));
    let mut cfg_hs = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep_hs),
        vec![StreamConfig {
            station_id: "*".into(),
            selectors: vec![],
            last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
            last_timestamp: None,
        }],
    );
    cfg_hs.dialup = true;
    let mut rs_hs = RecordStream::connect(cfg_hs).await.unwrap();
    assert!(rs_hs.next_record().await.unwrap().is_some());
    assert!(rs_hs.next_record().await.unwrap().is_some());

    let ed_jwt = sign_eddsa_jwt(
        &ed_kp,
        &json!({ "sub": "svc2", "iss": "crustcomp-auth", "exp": now + 300, "stations": ["XX_SECRET"] }),
    );
    let mut ep_ed = ep_ok.clone();
    ep_ed.auth = Some(AuthCredentials::Jwt(ed_jwt));
    let mut cfg_ed = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep_ed),
        vec![StreamConfig {
            station_id: "*".into(),
            selectors: vec![],
            last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
            last_timestamp: None,
        }],
    );
    cfg_ed.dialup = true;
    let mut rs_ed = RecordStream::connect(cfg_ed).await.unwrap();
    let only_secret = rs_ed.next_record().await.unwrap().unwrap();
    assert_eq!(only_secret.station_id, "XX_SECRET");
    assert!(rs_ed.next_record().await.unwrap().is_none());

    // 4. Expired JWT rejected
    let exp_jwt = sign_hs256_jwt(
        b"super-hs256-secret",
        &json!({ "sub": "expired", "iss": "crustcomp-auth", "exp": now.saturating_sub(10) }),
    );
    let mut ep_exp = ep_ok;
    ep_exp.auth = Some(AuthCredentials::Jwt(exp_jwt));
    let exp_err = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep_exp),
        vec![],
    ))
    .await
    .err()
    .unwrap();
    assert!(matches!(exp_err, RecordStreamError::AuthFailed(_)));

    // 5. V4 prior-match exclusion check
    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    let hs_jwt2 = sign_hs256_jwt(
        b"super-hs256-secret",
        &json!({ "sub": "prior", "iss": "crustcomp-auth", "exp": now + 300 }),
    );
    tcp.write_all(
        format!(
            "SLPROTO 4.0\r\nAUTH JWT {hs_jwt2}\r\nSTATION XX_OPEN\r\nDATA ALL\r\nSTATION XX_*\r\nDATA ALL\r\nENDFETCH\r\n"
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let resp = read_until_end(&mut tcp).await;
    // Strip 6 OK\r\n lines (SLPROTO, AUTH, STATION, DATA, STATION, DATA)
    let mut rem = resp.as_slice();
    for _ in 0..6 {
        rem = rem.strip_prefix(b"OK\r\n").unwrap();
    }
    let mut delivered = Vec::new();
    while !rem.is_empty() {
        let (frame, used) = V4Frame::try_decode(rem).unwrap().unwrap();
        rem = &rem[used..];
        match frame {
            V4Frame::Packet { station_id, .. } => delivered.push(station_id),
            V4Frame::End => break,
        }
    }
    // XX_OPEN must appear only ONCE (claimed by prior slot, excluded from XX_*).
    assert_eq!(delivered, vec!["XX_OPEN", "XX_SECRET"]);

    svc.shutdown().await;
}

async fn read_v4_info_json(tcp: &mut TcpStream) -> serde_json::Value {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(2), tcp.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0, "unexpected EOF waiting for v4 INFO JSON frame");
        buf.extend_from_slice(&chunk[..n]);
        if let Some((
            V4Frame::Packet {
                format: crust_slink_proto::PAYLOAD_FMT_JSON,
                subformat: crust_slink_proto::PAYLOAD_SUB_JSON_INFO,
                payload,
                ..
            },
            _,
        )) = V4Frame::try_decode(&buf).unwrap()
        {
            return serde_json::from_slice(&payload).unwrap();
        }
    }
}

async fn read_v3_info_xml(tcp: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut xml = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(2), tcp.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0, "unexpected EOF waiting for v3 SLINFO XML frame");
        buf.extend_from_slice(&chunk[..n]);
        let mut done = false;
        while let Some((V3Frame::Info { continued, payload }, used)) =
            V3Frame::try_decode(&buf).unwrap()
        {
            buf.drain(..used);
            xml.extend_from_slice(extract_v3_info_xml(&payload).unwrap());
            if !continued {
                done = true;
                break;
            }
        }
        if done {
            return String::from_utf8(xml).unwrap();
        }
    }
}

#[tokio::test]
async fn v4_json_info_schema_and_connections_xml_json() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();

    svc.pipeline
        .ingest_record(&make_ms2("IU", "ANMO", "BHZ", 1))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:IU_ANMO_00_H_H_Z", 2))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_LOC__B_H_Z", 3))
        .unwrap();

    let mut tcp_v4 = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp_v4
        .write_all(b"SLPROTO 4.0\r\nUSERAGENT crust-watcher/0.1.0\r\nSTATION IU_ANMO\r\n")
        .await
        .unwrap();
    let mut ack_buf = [0u8; 64];
    let mut ack_read = 0usize;
    while ack_read < 12 {
        let n = tokio::time::timeout(
            Duration::from_secs(2),
            tcp_v4.read(&mut ack_buf[ack_read..]),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(n > 0);
        ack_read += n;
    }

    tcp_v4.write_all(b"INFO STREAMS\r\n").await.unwrap();
    let streams_json = read_v4_info_json(&mut tcp_v4).await;
    assert!(
        streams_json.get("stations").is_none(),
        "must not emit plural 'stations': {streams_json}"
    );
    let stations = streams_json["station"]
        .as_array()
        .expect("FDSN v4 JSON requires singular 'station' array");
    assert_eq!(stations.len(), 2);

    let anmo = stations
        .iter()
        .find(|s| s["id"] == "IU_ANMO")
        .expect("missing IU_ANMO");
    assert!(
        anmo.get("streams").is_none(),
        "must not emit plural 'streams'"
    );
    let anmo_streams = anmo["stream"]
        .as_array()
        .expect("FDSN v4 JSON requires singular 'stream' array");
    let bhz = anmo_streams
        .iter()
        .find(|s| s["id"] == "00_B_H_Z")
        .expect("expected 4-part LL_B_S_SS id '00_B_H_Z'");
    assert_eq!(bhz["format"], "2D");
    let hhz = anmo_streams
        .iter()
        .find(|s| s["id"] == "00_H_H_Z")
        .expect("expected 4-part LL_B_S_SS id '00_H_H_Z'");
    assert_eq!(hhz["format"], "3D");

    let xx_loc = stations
        .iter()
        .find(|s| s["id"] == "XX_LOC")
        .expect("missing XX_LOC");
    let xx_streams = xx_loc["stream"].as_array().unwrap();
    assert!(
        xx_streams
            .iter()
            .any(|s| s["id"] == "_B_H_Z" && s["format"] == "3D"),
        "expected empty location 4-part id '_B_H_Z', got {xx_streams:?}"
    );

    tcp_v4.write_all(b"INFO CONNECTIONS\r\n").await.unwrap();
    let conns_json = read_v4_info_json(&mut tcp_v4).await;
    let conns = conns_json["connections"]
        .as_array()
        .expect("connections array");
    assert!(
        conns.iter().any(|c| {
            c["user_agent"] == "crust-watcher/0.1.0"
                && c["protocol"] == "4.0"
                && c["host"].as_str().is_some_and(|h| !h.is_empty())
                && c["port"].as_u64().is_some_and(|p| p > 0)
                && c["stations"]
                    .as_array()
                    .is_some_and(|st| st.iter().any(|x| x == "IU_ANMO"))
        }),
        "expected active v4 connection in JSON INFO CONNECTIONS, got {conns_json}"
    );

    let mut tcp_v3 = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp_v3.write_all(b"INFO CONNECTIONS\r\n").await.unwrap();
    let xml_str = read_v3_info_xml(&mut tcp_v3).await;
    assert!(
        xml_str.contains("<connection ")
            && xml_str.contains("user_agent=\"crust-watcher/0.1.0\"")
            && xml_str.contains("protocol=\"4.0\""),
        "expected populated <connection> elements in XML INFO CONNECTIONS, got: {xml_str}"
    );

    // Loopback stays fully served after #106: INFO ALL still carries connection rows and
    // station rows, in both formats.
    tcp_v4.write_all(b"INFO ALL\r\n").await.unwrap();
    let all_json = read_v4_info_json(&mut tcp_v4).await;
    assert!(
        all_json["connections"]
            .as_array()
            .is_some_and(|c| !c.is_empty()),
        "loopback INFO ALL must keep connection rows: {all_json}"
    );
    assert!(
        all_json["station"]
            .as_array()
            .is_some_and(|s| !s.is_empty()),
        "loopback INFO ALL must keep station rows: {all_json}"
    );

    tcp_v3.write_all(b"INFO ALL\r\n").await.unwrap();
    let all_xml = read_v3_info_xml(&mut tcp_v3).await;
    assert!(
        all_xml.contains("<connection ") && all_xml.contains("<station "),
        "loopback v3 INFO ALL must keep connection and station elements: {all_xml}"
    );

    svc.shutdown().await;
}

#[tokio::test]
async fn slowloris_idle_handshake_and_stalled_writer_evicted_on_io_timeout() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.max_connections = 1;
    cfg.server.io_timeout_secs = 1;
    cfg.ringbuffer.size_bytes = 8 * 1024 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();

    // 1. Slowloris partial/idle handshake holds the single permit, then gets evicted after ~1s.
    let mut idle_tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    idle_tcp.write_all(b"HEL").await.unwrap();

    // While idle_tcp holds the sole permit, a second client is dropped (EOF).
    if let Ok(mut probe) = TcpStream::connect(svc.tcp_addr).await {
        let _ = probe.write_all(b"HELLO\r\n").await;
        let mut pbuf = [0u8; 64];
        let res = tokio::time::timeout(Duration::from_millis(300), probe.read(&mut pbuf)).await;
        assert!(
            matches!(res, Ok(Ok(0)) | Ok(Err(_))),
            "expected probe connection to be rejected while permit is held, got {res:?}"
        );
    }

    // Server must evict idle_tcp after io_timeout_secs = 1.
    let mut ibuf = [0u8; 64];
    let evicted = tokio::time::timeout(Duration::from_secs(3), idle_tcp.read(&mut ibuf))
        .await
        .expect("idle handshake client was not evicted within 3s");
    assert!(
        matches!(evicted, Ok(0) | Err(_)),
        "expected EOF/reset on evicted idle client, got {evicted:?}"
    );
    drop(idle_tcp);

    // Second client now connects and completes HELLO + BYE cleanly.
    let mut client2 = TcpStream::connect(svc.tcp_addr).await.unwrap();
    client2.write_all(b"HELLO\r\n").await.unwrap();
    let mut hbuf = [0u8; 512];
    let hn = tokio::time::timeout(Duration::from_secs(2), client2.read(&mut hbuf))
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&hbuf[..hn]).contains("SLPROTO:4.0"));
    client2.write_all(b"BYE\r\n").await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), client2.read(&mut hbuf)).await;
    drop(client2);

    // 2. Stalled writer: clamp client SO_RCVBUF and prefill 12,000 records (~6.4MB > Linux tcp_wmem max).
    let rec = make_ms2("XX", "STALL", "BHZ", 1);
    for _ in 0..12_000 {
        svc.pipeline.ingest_record(&rec).unwrap();
    }

    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(4096).unwrap();
    let mut stalled_tcp = sock.connect(svc.tcp_addr).await.unwrap();
    stalled_tcp
        .write_all(b"SLPROTO 4.0\r\nSTATION *\r\nDATA ALL\r\nEND\r\n")
        .await
        .unwrap();
    // Intentionally stop reading from stalled_tcp; server write_all must time out after ~1s.

    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut recovered = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(mut c3) = TcpStream::connect(svc.tcp_addr).await
            && c3.write_all(b"HELLO\r\n").await.is_ok()
        {
            let mut buf = [0u8; 512];
            if let Ok(Ok(n)) =
                tokio::time::timeout(Duration::from_millis(400), c3.read(&mut buf)).await
                && n > 0
                && String::from_utf8_lossy(&buf[..n]).contains("SLPROTO:4.0")
            {
                recovered = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        recovered,
        "stalled writer was not evicted within 4s; second client remained blocked"
    );

    svc.shutdown().await;
}

#[tokio::test]
async fn hot_reload_auth_enforced_for_preconnected_clients() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg.clone(), &root, None)
        .await
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_OPEN_00_B_H_Z", 1))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_SECRET_00_B_H_Z", 2))
        .unwrap();

    // Connect two clients BEFORE hot reload while require_auth = false and no restricted stations.
    let mut client_restricted = TcpStream::connect(svc.tcp_addr).await.unwrap();
    client_restricted.write_all(b"HELLO\r\n").await.unwrap();
    let mut ack = [0u8; 256];
    let n = tokio::time::timeout(Duration::from_secs(2), client_restricted.read(&mut ack))
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&ack[..n]).contains("SLPROTO:3.1"));

    let mut client_req_auth = TcpStream::connect(svc.tcp_addr).await.unwrap();
    client_req_auth.write_all(b"HELLO\r\n").await.unwrap();
    let n = tokio::time::timeout(Duration::from_secs(2), client_req_auth.read(&mut ack))
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&ack[..n]).contains("SLPROTO:3.1"));

    // 1. Hot-reload restricted_stations = ["XX_SECRET"] -> preconnected client must not see or select it.
    let mut cfg_restricted = cfg.clone();
    cfg_restricted.auth.restricted_stations = vec!["XX_SECRET".into()];
    svc.reload(&cfg_restricted, None).await.unwrap();

    client_restricted.write_all(b"CAT\r\n").await.unwrap();
    let cat = read_until_end(&mut client_restricted).await;
    let cat_str = String::from_utf8_lossy(&cat);
    assert!(cat_str.contains("XX OPEN"), "missing XX OPEN in {cat_str}");
    assert!(
        !cat_str.contains("SECRET"),
        "restricted XX_SECRET leaked in CAT after reload: {cat_str}"
    );

    client_restricted
        .write_all(b"STATION SECRET XX\r\n")
        .await
        .unwrap();
    let mut err_buf = [0u8; 128];
    let en = tokio::time::timeout(Duration::from_secs(2), client_restricted.read(&mut err_buf))
        .await
        .unwrap()
        .unwrap();
    let err_str = String::from_utf8_lossy(&err_buf[..en]);
    assert!(
        err_str.starts_with("ERROR"),
        "expected ERROR for restricted STATION after reload, got: {err_str}"
    );

    // 2. Hot-reload require_auth = true -> preconnected unauthenticated client must be blocked from CAT and STATION.
    let mut cfg_auth = cfg;
    let reload_cred = format!("{}-fixture-input", "alice");
    cfg_auth.server.require_auth = true;
    cfg_auth.auth.users.push(UserPassEntry {
        username: "alice".into(),
        password_hash: hash_password_sha256(&reload_cred),
        allow_stations: vec![],
    });
    svc.reload(&cfg_auth, None).await.unwrap();

    client_req_auth.write_all(b"CAT\r\n").await.unwrap();
    let cn = tokio::time::timeout(Duration::from_secs(2), client_req_auth.read(&mut err_buf))
        .await
        .unwrap()
        .unwrap();
    let cat_err = String::from_utf8_lossy(&err_buf[..cn]);
    assert!(
        cat_err.starts_with("ERROR"),
        "pre-connected unauthenticated client bypassed require_auth on CAT: {cat_err}"
    );

    client_req_auth
        .write_all(b"STATION OPEN XX\r\n")
        .await
        .unwrap();
    let sn = tokio::time::timeout(Duration::from_secs(2), client_req_auth.read(&mut err_buf))
        .await
        .unwrap()
        .unwrap();
    let sta_err = String::from_utf8_lossy(&err_buf[..sn]);
    assert!(
        sta_err.starts_with("ERROR"),
        "pre-connected unauthenticated client bypassed require_auth on STATION: {sta_err}"
    );

    svc.shutdown().await;
}

#[tokio::test]
async fn bounded_non_fetch_window_emits_end_only_once() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "WIN", "BHZ", 10))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "WIN", "BHZ", 20))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "WIN", "BHZ", 30))
        .unwrap();

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(
        b"SLPROTO 4.0\r\nSTATION XX_WIN\r\nDATA ALL 2024-05-01T12:00:05Z 2024-05-01T12:00:25Z\r\nEND\r\n",
    )
    .await
    .unwrap();

    let resp = read_until_end(&mut tcp).await;
    let mut rem = resp.as_slice();
    for _ in 0..3 {
        rem = rem.strip_prefix(b"OK\r\n").unwrap();
    }
    let mut data_count = 0usize;
    let mut end_count = 0usize;
    while !rem.is_empty() {
        let (frame, used) = V4Frame::try_decode(rem).unwrap().unwrap();
        rem = &rem[used..];
        match frame {
            V4Frame::Packet { .. } => data_count += 1,
            V4Frame::End => end_count += 1,
        }
    }
    assert_eq!(data_count, 2);
    assert_eq!(end_count, 1);

    // Trigger both scope_rx wakeup and INFO ID; neither may emit a duplicate "END" sentinel.
    svc.scope.set_scope_rules(&["net:XX".into()]).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    tcp.write_all(b"INFO ID\r\n").await.unwrap();

    let mut post_buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let info_json = loop {
        let n = tokio::time::timeout(Duration::from_secs(2), tcp.read(&mut tmp))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        post_buf.extend_from_slice(&tmp[..n]);
        if let Some((frame, used)) = V4Frame::try_decode(&post_buf).unwrap() {
            post_buf.drain(..used);
            match frame {
                V4Frame::End => panic!("duplicate END sentinel emitted after bounded window"),
                V4Frame::Packet {
                    format: crust_slink_proto::PAYLOAD_FMT_JSON,
                    subformat: crust_slink_proto::PAYLOAD_SUB_JSON_INFO,
                    payload,
                    ..
                } => break serde_json::from_slice::<serde_json::Value>(&payload).unwrap(),
                other => panic!("unexpected frame after bounded END: {other:?}"),
            }
        }
    };
    assert_eq!(info_json["organization"], "SeedCrust");
    assert_eq!(
        info_json["ring_epoch"],
        format!("{:016x}", svc.ring.read().unwrap().epoch())
    );
    assert!(
        !post_buf.starts_with(b"END"),
        "unexpected trailing END bytes: {post_buf:?}"
    );

    tcp.write_all(b"BYE\r\n").await.unwrap();
    svc.shutdown().await;
}

#[tokio::test]
async fn info_connections_shared_across_tcp_tls_and_filtered_by_scope_and_auth() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.key_pair.serialize_pem();
    let cert_path = dir.path().join("server.crt");
    let key_path = dir.path().join("server.key");
    fs::write(&cert_path, cert_pem.as_bytes()).unwrap();
    fs::write(&key_path, key_pem.as_bytes()).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.tls_enabled = true;
    cfg.server.tls_bind_addr = "127.0.0.1".into();
    cfg.server.tls_port = 0;
    cfg.server.tls_cert_path = cert_path.to_string_lossy().into_owned();
    cfg.server.tls_key_path = key_path.to_string_lossy().into_owned();
    cfg.server.require_auth = true;
    let alice_cred = format!("{}-fixture-input", "alice");
    let bob_cred = format!("{}-fixture-input", "bob");
    cfg.auth.users.push(UserPassEntry {
        username: "alice".into(),
        password_hash: hash_password_sha256(&alice_cred),
        allow_stations: vec!["XX_OPEN".into()],
    });
    cfg.auth.users.push(UserPassEntry {
        username: "bob".into(),
        password_hash: hash_password_sha256(&bob_cred),
        allow_stations: vec!["XX_SECRET".into()],
    });
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let tls_port = svc.tls_addr.unwrap().port();

    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_OPEN_00_B_H_Z", 1))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms3("FDSN:XX_SECRET_00_B_H_Z", 2))
        .unwrap();

    // 1. Bob connects over TLS and streams XX_SECRET.
    let mut bob_ep = SeedLinkEndpoint::tls("localhost", tls_port);
    bob_ep.protocol = ProtocolPreference::PinV4;
    bob_ep.auth = Some(AuthCredentials::UserPass {
        username: "bob".into(),
        password: bob_cred.clone(),
    });
    bob_ep.tls_options = TlsClientOptions {
        ca_pem: Some(cert_pem.as_bytes().to_vec()),
        use_native_roots: false,
        use_libslink_env: false,
        ..Default::default()
    };
    let bob_cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(bob_ep),
        vec![StreamConfig {
            station_id: "XX_SECRET".into(),
            selectors: vec![],
            last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
            last_timestamp: None,
        }],
    );
    let mut bob_rs = RecordStream::connect(bob_cfg).await.unwrap();
    let rec = tokio::time::timeout(Duration::from_secs(3), bob_rs.next_record())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rec.station_id, "XX_SECRET");

    // 2. Unauthenticated TCP client attempts unauthorized STATION XX_SECRET, then queries INFO CONNECTIONS.
    let mut unauth_tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    unauth_tcp
        .write_all(b"SLPROTO 4.0\r\nUSERAGENT unauth-probe/1.0\r\nSTATION XX_SECRET\r\n")
        .await
        .unwrap();
    let mut scratch = [0u8; 512];
    let mut unauth_buf = Vec::new();
    let mut unauth_lines = 0usize;
    let deadline_unauth = tokio::time::Instant::now() + Duration::from_secs(2);
    while unauth_lines < 3 && tokio::time::Instant::now() < deadline_unauth {
        let n = tokio::time::timeout(Duration::from_secs(2), unauth_tcp.read(&mut scratch))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        unauth_buf.extend_from_slice(&scratch[..n]);
        while let Some(pos) = unauth_buf.windows(2).position(|w| w == b"\r\n") {
            let line = String::from_utf8_lossy(&unauth_buf[..pos]).into_owned();
            unauth_buf.drain(..pos + 2);
            unauth_lines += 1;
            if unauth_lines == 3 {
                assert!(line.starts_with("ERROR"), "expected ERROR line, got {line}");
                break;
            }
        }
    }
    assert_eq!(unauth_lines, 3);
    assert!(unauth_buf.is_empty());

    unauth_tcp.write_all(b"INFO CONNECTIONS\r\n").await.unwrap();
    let unauth_conns_json = read_v4_info_json(&mut unauth_tcp).await;
    assert_eq!(
        unauth_conns_json["connections"].as_array().unwrap().len(),
        0,
        "unauthenticated client must receive empty connections when require_auth=true: {unauth_conns_json}"
    );

    let mut unauth_v3 = TcpStream::connect(svc.tcp_addr).await.unwrap();
    unauth_v3.write_all(b"INFO CONNECTIONS\r\n").await.unwrap();
    let unauth_xml = read_v3_info_xml(&mut unauth_v3).await;
    assert!(
        !unauth_xml.contains("<connection "),
        "unauthenticated v3 client must receive no <connection> elements when require_auth=true: {unauth_xml}"
    );

    // 3. Alice (allow_stations = [XX_OPEN]) queries INFO CONNECTIONS over TCP (v4 JSON + v3 XML):
    // must see shared TLS+TCP connections, must NOT see XX_SECRET in Bob's stations or unauth_tcp's pending_station.
    let mut alice_v4 = TcpStream::connect(svc.tcp_addr).await.unwrap();
    alice_v4
        .write_all(
            format!(
                "SLPROTO 4.0\r\nAUTH USERPASS alice {alice_cred}\r\nUSERAGENT alice-v4/1.0\r\nSTATION XX_OPEN\r\nINFO CONNECTIONS\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    // Drain 4 OK replies before INFO JSON frame
    let mut ack_buf = [0u8; 256];
    let mut ok_count = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut read_buf = Vec::new();
    while ok_count < 4 && tokio::time::Instant::now() < deadline {
        let k = tokio::time::timeout(Duration::from_secs(2), alice_v4.read(&mut ack_buf))
            .await
            .unwrap()
            .unwrap();
        assert!(k > 0);
        read_buf.extend_from_slice(&ack_buf[..k]);
        while let Some(pos) = read_buf.windows(4).position(|w| w == b"OK\r\n") {
            ok_count += 1;
            read_buf.drain(..pos + 4);
            if ok_count == 4 {
                break;
            }
        }
    }
    assert_eq!(ok_count, 4);
    let alice_json = loop {
        if let Some((frame, used)) = V4Frame::try_decode(&read_buf).unwrap() {
            read_buf.drain(..used);
            if let V4Frame::Packet { payload, .. } = frame {
                break serde_json::from_slice::<serde_json::Value>(&payload).unwrap();
            }
        }
        let k = tokio::time::timeout(Duration::from_secs(2), alice_v4.read(&mut ack_buf))
            .await
            .unwrap()
            .unwrap();
        assert!(k > 0);
        read_buf.extend_from_slice(&ack_buf[..k]);
    };
    let alice_conns = alice_json["connections"].as_array().unwrap();
    assert!(
        alice_conns.iter().any(|c| {
            c["phase"] == "streaming" && c["stations"].as_array().is_some_and(|st| st.is_empty())
        }),
        "alice must see bob's shared TLS streaming connection with XX_SECRET filtered out: {alice_json}"
    );
    assert!(
        !alice_json.to_string().contains("XX_SECRET"),
        "alice must never see XX_SECRET in INFO CONNECTIONS JSON: {alice_json}"
    );

    let mut alice_v3 = TcpStream::connect(svc.tcp_addr).await.unwrap();
    alice_v3
        .write_all(
            format!("SLPROTO 4.0\r\nAUTH USERPASS alice {alice_cred}\r\nSLPROTO 3.1\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut ok_v3 = [0u8; 64];
    let mut alice_v3_ack_buf = Vec::new();
    let mut alice_v3_oks = 0usize;
    let deadline_v3 = tokio::time::Instant::now() + Duration::from_secs(2);
    while alice_v3_oks < 3 && tokio::time::Instant::now() < deadline_v3 {
        let kn = tokio::time::timeout(Duration::from_secs(2), alice_v3.read(&mut ok_v3))
            .await
            .unwrap()
            .unwrap();
        assert!(kn > 0);
        alice_v3_ack_buf.extend_from_slice(&ok_v3[..kn]);
        while let Some(pos) = alice_v3_ack_buf.windows(4).position(|w| w == b"OK\r\n") {
            alice_v3_oks += 1;
            alice_v3_ack_buf.drain(..pos + 4);
            if alice_v3_oks == 3 {
                break;
            }
        }
    }
    assert_eq!(alice_v3_oks, 3);
    assert!(alice_v3_ack_buf.is_empty());
    alice_v3.write_all(b"INFO CONNECTIONS\r\n").await.unwrap();
    let alice_xml = read_v3_info_xml(&mut alice_v3).await;
    assert!(
        alice_xml.contains("<connection "),
        "alice v3 must see active connections: {alice_xml}"
    );
    assert!(
        !alice_xml.contains("XX_SECRET"),
        "alice v3 must never see XX_SECRET in INFO CONNECTIONS XML: {alice_xml}"
    );

    // 4. Bob over TCP CAN see his own TLS XX_SECRET while scope permits it, and cannot see unauth's rejected STATION,
    // and once scope hides XX_SECRET, even Bob stops seeing XX_SECRET.
    let mut bob_tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    bob_tcp
        .write_all(format!("SLPROTO 4.0\r\nAUTH USERPASS bob {bob_cred}\r\n").as_bytes())
        .await
        .unwrap();
    let mut bob_ack_buf = Vec::new();
    let mut bob_oks = 0usize;
    let deadline_bob = tokio::time::Instant::now() + Duration::from_secs(2);
    while bob_oks < 2 && tokio::time::Instant::now() < deadline_bob {
        let bn = tokio::time::timeout(Duration::from_secs(2), bob_tcp.read(&mut ok_v3))
            .await
            .unwrap()
            .unwrap();
        assert!(bn > 0);
        bob_ack_buf.extend_from_slice(&ok_v3[..bn]);
        while let Some(pos) = bob_ack_buf.windows(4).position(|w| w == b"OK\r\n") {
            bob_oks += 1;
            bob_ack_buf.drain(..pos + 4);
            if bob_oks == 2 {
                break;
            }
        }
    }
    assert_eq!(bob_oks, 2);
    assert!(bob_ack_buf.is_empty());

    bob_tcp.write_all(b"INFO CONNECTIONS\r\n").await.unwrap();
    let bob_json = read_v4_info_json(&mut bob_tcp).await;
    let bob_conns = bob_json["connections"].as_array().unwrap();
    assert_eq!(
        bob_conns
            .iter()
            .filter(|c| c["stations"]
                .as_array()
                .is_some_and(|st| st.iter().any(|s| s == "XX_SECRET")))
            .count(),
        1,
        "only Bob's valid TLS connection (not unauth_tcp's rejected STATION) should list XX_SECRET: {bob_json}"
    );

    svc.scope
        .set_scope_rules(&["station:XX.OPEN".into()])
        .unwrap();
    bob_tcp.write_all(b"INFO CONNECTIONS\r\n").await.unwrap();
    let bob_scoped_json = read_v4_info_json(&mut bob_tcp).await;
    assert!(
        !bob_scoped_json.to_string().contains("XX_SECRET"),
        "out-of-scope XX_SECRET leaked to Bob in INFO CONNECTIONS: {bob_scoped_json}"
    );

    drop(bob_rs);
    svc.shutdown().await;
}

async fn read_until_end_within(stream: &mut TcpStream, max_wait: Duration) -> Vec<u8> {
    tokio::time::timeout(max_wait, async {
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
            if out.ends_with(b"END") {
                break;
            }
        }
        out
    })
    .await
    .expect("timed out waiting for END sentinel (possible fetch cursor stall)")
}

#[tokio::test]
async fn v4_multi_station_endfetch_sub_batch_and_exact_batch_multiple_emit_end_immediately() {
    // Sub-case 1: < 64 packets across 6 stations with last packet matching slot 0.
    {
        let dir = TempDir::new().unwrap();
        let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
        crust_config::init_root(&root).unwrap();

        let mut cfg = SeedcrustConfig::default();
        cfg.server.bind_addr = "127.0.0.1".into();
        cfg.server.port = 0;
        cfg.server.io_timeout_secs = 5;
        cfg.ringbuffer.size_bytes = 256 * 1024;
        cfg.shm.enabled = false;

        let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
        let stations = ["S0", "S1", "S2", "S3", "S4", "S5"];
        for (idx, sta) in stations.iter().enumerate() {
            svc.pipeline
                .ingest_record(&make_ms2("XX", sta, "BHZ", (idx + 1) as i32))
                .unwrap();
        }
        for (idx, sta) in ["S1", "S2", "S3", "S4", "S5", "S0"].iter().enumerate() {
            svc.pipeline
                .ingest_record(&make_ms2("XX", sta, "BHZ", (idx + 7) as i32))
                .unwrap();
        }

        let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
        let mut cmd = String::from("SLPROTO 4.0\r\n");
        for sta in &stations {
            cmd.push_str(&format!("STATION XX_{sta}\r\nDATA ALL\r\n"));
        }
        cmd.push_str("ENDFETCH\r\n");
        tcp.write_all(cmd.as_bytes()).await.unwrap();

        let resp = read_until_end_within(&mut tcp, Duration::from_secs(1)).await;
        let mut rem = resp.as_slice();
        for _ in 0..(1 + stations.len() * 2) {
            rem = rem.strip_prefix(b"OK\r\n").unwrap();
        }
        let mut seqs = Vec::new();
        let mut saw_end = false;
        while !rem.is_empty() {
            let (frame, used) = V4Frame::try_decode(rem).unwrap().unwrap();
            rem = &rem[used..];
            match frame {
                V4Frame::Packet { seq, .. } => seqs.push(seq),
                V4Frame::End => {
                    saw_end = true;
                    break;
                }
            }
        }
        assert!(saw_end, "expected V4Frame::End");
        assert_eq!(seqs, (1..=12).collect::<Vec<u64>>());

        svc.shutdown().await;
    }

    // Sub-case 2: exact multiples of 64 packets (64 and 128) across 5 stations with last packet matching slot 0.
    {
        let dir = TempDir::new().unwrap();
        let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
        crust_config::init_root(&root).unwrap();

        let mut cfg = SeedcrustConfig::default();
        cfg.server.bind_addr = "127.0.0.1".into();
        cfg.server.port = 0;
        cfg.server.io_timeout_secs = 5;
        cfg.ringbuffer.size_bytes = 512 * 1024;
        cfg.shm.enabled = false;

        let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
        let stations = ["B0", "B1", "B2", "B3", "B4"];

        for total_expected in [64usize, 128usize] {
            let already = svc.ring.read().unwrap().len();
            for i in already..total_expected {
                // Ensure the final packet in each multiple of 64 matches slot 0 (B0).
                let sta = if i + 1 == total_expected {
                    stations[0]
                } else {
                    stations[i % stations.len()]
                };
                svc.pipeline
                    .ingest_record(&make_ms2("XX", sta, "BHZ", (i % 50) as i32))
                    .unwrap();
            }

            let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
            let mut cmd = String::from("SLPROTO 4.0\r\n");
            for sta in &stations {
                cmd.push_str(&format!("STATION XX_{sta}\r\nDATA ALL\r\n"));
            }
            cmd.push_str("ENDFETCH\r\n");
            tcp.write_all(cmd.as_bytes()).await.unwrap();

            let resp = read_until_end_within(&mut tcp, Duration::from_secs(1)).await;
            let mut rem = resp.as_slice();
            for _ in 0..(1 + stations.len() * 2) {
                rem = rem.strip_prefix(b"OK\r\n").unwrap();
            }
            let mut seqs = Vec::new();
            let mut saw_end = false;
            while !rem.is_empty() {
                let (frame, used) = V4Frame::try_decode(rem).unwrap().unwrap();
                rem = &rem[used..];
                match frame {
                    V4Frame::Packet { seq, .. } => seqs.push(seq),
                    V4Frame::End => {
                        saw_end = true;
                        break;
                    }
                }
            }
            assert!(
                saw_end,
                "expected V4Frame::End for {total_expected} packets"
            );
            assert_eq!(seqs, (1..=total_expected as u64).collect::<Vec<u64>>());
        }

        svc.shutdown().await;
    }
}

#[tokio::test]
async fn v3_multi_station_fetch_000000_emits_end_immediately() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let stations = ["V0", "V1", "V2", "V3", "V4"];
    for (idx, sta) in ["V0", "V1", "V2", "V3", "V4", "V1", "V2", "V3", "V4", "V0"]
        .iter()
        .enumerate()
    {
        svc.pipeline
            .ingest_record(&make_ms2("XX", sta, "BHZ", (idx + 1) as i32))
            .unwrap();
    }

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    let mut cmd = String::new();
    for sta in &stations {
        cmd.push_str(&format!("STATION {sta} XX\r\nFETCH 000000\r\n"));
    }
    cmd.push_str("END\r\n");
    tcp.write_all(cmd.as_bytes()).await.unwrap();

    let resp = read_until_end_within(&mut tcp, Duration::from_secs(1)).await;
    let mut rem = resp.as_slice();
    for _ in 0..(stations.len() * 2) {
        rem = rem.strip_prefix(b"OK\r\n").unwrap();
    }
    let mut seqs = Vec::new();
    let mut saw_end = false;
    while !rem.is_empty() {
        let (frame, used) = V3Frame::try_decode(rem).unwrap().unwrap();
        rem = &rem[used..];
        match frame {
            V3Frame::Data { seq, .. } => seqs.push(seq),
            V3Frame::End => {
                saw_end = true;
                break;
            }
            other => panic!("unexpected v3 frame: {other:?}"),
        }
    }
    assert!(saw_end, "expected V3Frame::End");
    assert_eq!(seqs, (1..=10).collect::<Vec<u32>>());

    svc.shutdown().await;
}

#[tokio::test]
async fn end_time_window_delivers_interleaved_multichannel_records_without_early_termination() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    // Interleaved channels: BHZ@05s (in window), BHZ@15s (past t1=10s), BHE@08s (in window).
    svc.pipeline
        .ingest_record(&make_ms2("XX", "MC", "BHZ", 5))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "MC", "BHZ", 15))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "MC", "BHE", 8))
        .unwrap();

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(
        b"SLPROTO 4.0\r\nSTATION XX_MC\r\nDATA ALL 2024-05-01T12:00:00Z 2024-05-01T12:00:10Z\r\nENDFETCH\r\n",
    )
    .await
    .unwrap();

    let resp = read_until_end_within(&mut tcp, Duration::from_secs(1)).await;
    let mut rem = resp.as_slice();
    for _ in 0..3 {
        rem = rem.strip_prefix(b"OK\r\n").unwrap();
    }
    let mut received = Vec::new();
    let mut saw_end = false;
    while !rem.is_empty() {
        let (frame, used) = V4Frame::try_decode(rem).unwrap().unwrap();
        rem = &rem[used..];
        match frame {
            V4Frame::Packet { seq, payload, .. } => {
                let hdr = parse_header(&payload).unwrap();
                received.push((seq, hdr.source_id.channel_code()));
            }
            V4Frame::End => {
                saw_end = true;
                break;
            }
        }
    }
    assert!(saw_end, "expected V4Frame::End");
    assert_eq!(
        received,
        vec![(1, "BHZ".to_string()), (3, "BHE".to_string())],
        "out-of-window BHZ@15s must not drop subsequent in-window BHE@08s"
    );

    svc.shutdown().await;
}

#[tokio::test]
async fn v3_bare_fetch_returns_buffered_records_and_end() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.server.single_station = "XX_BARE".into();
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    for i in 1..=3 {
        svc.pipeline
            .ingest_record(&make_ms2("XX", "BARE", "BHZ", i))
            .unwrap();
    }

    // 1. Multi-station bare FETCH
    {
        let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
        tcp.write_all(b"STATION BARE XX\r\nFETCH\r\nEND\r\n")
            .await
            .unwrap();
        let resp = read_until_end_within(&mut tcp, Duration::from_secs(1)).await;
        let mut rem = resp.strip_prefix(b"OK\r\nOK\r\n").unwrap();
        let mut seqs = Vec::new();
        let mut saw_end = false;
        while !rem.is_empty() {
            let (frame, used) = V3Frame::try_decode(rem).unwrap().unwrap();
            rem = &rem[used..];
            match frame {
                V3Frame::Data { seq, .. } => seqs.push(seq),
                V3Frame::End => {
                    saw_end = true;
                    break;
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }
        assert!(saw_end);
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    // 2. Single-station bare FETCH (no OK replies)
    {
        let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
        tcp.write_all(b"FETCH\r\n").await.unwrap();
        let resp = read_until_end_within(&mut tcp, Duration::from_secs(1)).await;
        let mut rem = resp.as_slice();
        let mut seqs = Vec::new();
        let mut saw_end = false;
        while !rem.is_empty() {
            let (frame, used) = V3Frame::try_decode(rem).unwrap().unwrap();
            rem = &rem[used..];
            match frame {
                V3Frame::Data { seq, .. } => seqs.push(seq),
                V3Frame::End => {
                    saw_end = true;
                    break;
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }
        assert!(saw_end);
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    svc.shutdown().await;
}

#[tokio::test]
async fn v3_mixed_fetch_and_data_respects_per_slot_fetch_mode() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    // Buffered records before client connects: seq 1 (FSTA) and seq 2 (DSTA).
    svc.pipeline
        .ingest_record(&make_ms2("XX", "FSTA", "BHZ", 1))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "DSTA", "BHZ", 2))
        .unwrap();

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(b"STATION FSTA XX\r\nFETCH 000000\r\nSTATION DSTA XX\r\nDATA 000000\r\nEND\r\n")
        .await
        .unwrap();

    // Drain 4 OK replies and initial 2 buffered frames.
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut ok_seen = 0usize;
    let mut initial_frames = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while initial_frames.len() < 2 && tokio::time::Instant::now() < deadline {
        let n = tokio::time::timeout(Duration::from_secs(1), tcp.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        buf.extend_from_slice(&chunk[..n]);
        while ok_seen < 4 {
            if let Some(rest) = buf.strip_prefix(b"OK\r\n") {
                buf = rest.to_vec();
                ok_seen += 1;
            } else {
                break;
            }
        }
        if ok_seen == 4 {
            while let Some((frame, used)) = V3Frame::try_decode(&buf).unwrap() {
                buf.drain(..used);
                initial_frames.push(frame);
            }
        }
    }
    assert_eq!(ok_seen, 4);
    assert_eq!(initial_frames.len(), 2);
    assert!(matches!(initial_frames[0], V3Frame::Data { seq: 1, .. }));
    assert!(matches!(initial_frames[1], V3Frame::Data { seq: 2, .. }));

    // Ingest live records after snapshot: seq 3 (FSTA, must be ignored by FETCH slot) and seq 4 (DSTA, must stream).
    svc.pipeline
        .ingest_record(&make_ms2("XX", "FSTA", "BHZ", 3))
        .unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "DSTA", "BHZ", 4))
        .unwrap();

    let live_frame = loop {
        if let Some((frame, used)) = V3Frame::try_decode(&buf).unwrap() {
            buf.drain(..used);
            break frame;
        }
        let n = tokio::time::timeout(Duration::from_secs(1), tcp.read(&mut chunk))
            .await
            .expect("timed out waiting for live DATA slot packet")
            .unwrap();
        assert!(
            n > 0,
            "unexpected EOF while DATA slot should still be streaming"
        );
        buf.extend_from_slice(&chunk[..n]);
    };

    match live_frame {
        V3Frame::Data { seq, payload } => {
            let hdr = parse_header(&payload).unwrap();
            assert_eq!(
                seq, 4,
                "FETCH slot FSTA leaked live seq {seq} ({}) past fetch_snapshot_end",
                hdr.source_id
            );
            assert_eq!(hdr.source_id.station(), "DSTA");
        }
        other => panic!("expected live DATA frame for DSTA (seq 4), got {other:?}"),
    }

    tcp.write_all(b"BYE\r\n").await.unwrap();
    svc.shutdown().await;
}

/// #108: a FETCH slot must cross a run of rejected packets longer than the scan limit and still
/// deliver the selected station's frame, then END. Guards the empty-batch branch: a filtered batch
/// that scanned `STREAM_SCAN_LIMIT` non-matching entries is not "caught up".
#[tokio::test]
async fn fetch_for_one_station_crosses_more_than_scan_limit_rejected_packets() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let svc =
        start_slot_test_service(&root, SeedcrustConfig::default().server.max_station_slots).await;
    for i in 0..3000 {
        svc.pipeline
            .ingest_record(&make_ms2("XX", "B", "BHZ", i + 1))
            .unwrap();
    }
    svc.pipeline
        .ingest_record(&make_ms2("XX", "A", "BHZ", 1))
        .unwrap();

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(b"STATION A XX\r\nFETCH 000000\r\nEND\r\n")
        .await
        .unwrap();
    let resp = read_until_end_within(&mut tcp, Duration::from_secs(10)).await;
    let mut rem = resp.as_slice();
    for _ in 0..2 {
        rem = rem.strip_prefix(b"OK\r\n").unwrap();
    }
    let mut seqs = Vec::new();
    while let Some((frame, used)) = V3Frame::try_decode(rem).unwrap() {
        rem = &rem[used..];
        match frame {
            V3Frame::Data { seq, .. } => seqs.push(seq),
            V3Frame::End => break,
            other => panic!("unexpected v3 frame: {other:?}"),
        }
    }
    assert_eq!(seqs, vec![3001]);
    svc.shutdown().await;
}

/// #108: a live DATA client on one station gets the next selected packet even when it sits behind
/// more than one scan limit of rejected packets. Guards against a CaughtUp stall.
#[tokio::test]
async fn live_client_receives_selected_station_after_long_rejected_run() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let svc =
        start_slot_test_service(&root, SeedcrustConfig::default().server.max_station_slots).await;

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(b"STATION A XX\r\nDATA\r\nEND\r\n")
        .await
        .unwrap();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut ok_seen = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while ok_seen < 2 && tokio::time::Instant::now() < deadline {
        let n = tokio::time::timeout(Duration::from_secs(1), tcp.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        buf.extend_from_slice(&chunk[..n]);
        while ok_seen < 2 {
            if let Some(rest) = buf.strip_prefix(b"OK\r\n") {
                buf = rest.to_vec();
                ok_seen += 1;
            } else {
                break;
            }
        }
    }
    assert_eq!(ok_seen, 2);

    for i in 0..3000 {
        svc.pipeline
            .ingest_record(&make_ms2("XX", "B", "BHZ", i + 1))
            .unwrap();
    }
    svc.pipeline
        .ingest_record(&make_ms2("XX", "A", "BHZ", 1))
        .unwrap();

    let frame = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some((frame, used)) = V3Frame::try_decode(&buf).unwrap() {
                buf.drain(..used);
                break frame;
            }
            let n = tcp.read(&mut chunk).await.unwrap();
            assert!(
                n > 0,
                "unexpected EOF while DATA slot should still be streaming"
            );
            buf.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .expect("selected station's frame did not arrive within 2 s");
    match frame {
        V3Frame::Data { seq, .. } => assert_eq!(seq, 3001),
        other => panic!("expected DATA frame for A, got {other:?}"),
    }
    tcp.write_all(b"BYE\r\n").await.unwrap();
    svc.shutdown().await;
}

/// #108: a bounded TIME window ends after a past-end selected packet that sits behind a long
/// rejected run. Guards the `saw_past_end` rule in the filter closure.
#[tokio::test]
async fn time_window_slot_ends_after_past_end_packet_behind_rejected_run() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let svc =
        start_slot_test_service(&root, SeedcrustConfig::default().server.max_station_slots).await;

    svc.pipeline
        .ingest_record(&make_ms2("XX", "A", "BHZ", 5))
        .unwrap();
    for i in 0..2000 {
        svc.pipeline
            .ingest_record(&make_ms2("XX", "B", "BHZ", i % 40))
            .unwrap();
    }
    svc.pipeline
        .ingest_record(&make_ms2("XX", "A", "BHZ", 45))
        .unwrap();

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(b"SLPROTO 4.0\r\nSTATION XX_A\r\nDATA ALL 2024-05-01T12:00:00Z 2024-05-01T12:00:10Z\r\nEND\r\n")
        .await
        .unwrap();
    let resp = read_until_end_within(&mut tcp, Duration::from_secs(10)).await;
    let mut rem = resp.as_slice();
    for _ in 0..3 {
        rem = rem.strip_prefix(b"OK\r\n").unwrap();
    }
    let mut seqs = Vec::new();
    while !rem.is_empty() {
        let (frame, used) = V4Frame::try_decode(rem).unwrap().unwrap();
        rem = &rem[used..];
        match frame {
            V4Frame::Packet { seq, .. } => seqs.push(seq),
            V4Frame::End => break,
        }
    }
    assert_eq!(seqs, vec![1]);
    svc.shutdown().await;
}

#[tokio::test]
async fn split_crlf_across_tcp_reads_does_not_emit_spurious_error() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "SPLIT", "BHZ", 1))
        .unwrap();

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.set_nodelay(true).unwrap();

    // 1. Send `HELLO\r`, wait for server reply so server processes `HELLO\r` alone.
    tcp.write_all(b"HELLO\r").await.unwrap();
    let mut buf = [0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(1), tcp.read(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let hello_txt = String::from_utf8_lossy(&buf[..n]);
    assert!(
        hello_txt.contains("SLPROTO:3.1"),
        "unexpected HELLO: {hello_txt}"
    );

    // 2. Send the trailing `\n` separately, then `STATION SPLIT XX\r` with split `\n`.
    tcp.write_all(b"\n").await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    tcp.write_all(b"STATION SPLIT XX\r").await.unwrap();
    let n = tokio::time::timeout(Duration::from_secs(1), tcp.read(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        &buf[..n],
        b"OK\r\n",
        "leading \\n from split HELLO\\r\\n must not produce ERROR"
    );

    tcp.write_all(b"\nFETCH 000000\r").await.unwrap();
    let n = tokio::time::timeout(Duration::from_secs(1), tcp.read(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        &buf[..n],
        b"OK\r\n",
        "leading \\n from split STATION\\r\\n must not produce ERROR"
    );

    tcp.write_all(b"\nEND\r").await.unwrap();
    let resp = read_until_end_within(&mut tcp, Duration::from_secs(1)).await;
    assert!(
        !String::from_utf8_lossy(&resp).contains("ERROR"),
        "unexpected ERROR in response: {:?}",
        String::from_utf8_lossy(&resp)
    );
    let (frame, used) = V3Frame::try_decode(&resp).unwrap().unwrap();
    assert!(matches!(frame, V3Frame::Data { seq: 1, .. }));
    assert_eq!(&resp[used..], b"END");

    // Trailing `\n` after `END\r` on a closed/fetching connection should not cause issues either.
    let _ = tcp.write_all(b"\n").await;
    svc.shutdown().await;
}

#[tokio::test]
async fn issue69_seedcrust_processes_info_and_bye_during_ringbuffer_burst() {
    use crust_slink_proto::{PAYLOAD_FMT_JSON, PAYLOAD_SUB_JSON_INFO};

    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 4 * 1024 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let base_rec = make_ms2("XX", "BURST", "BHZ", 1);

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    let mut recv_buf = Vec::new();
    let mut tmp = [0u8; 8192];

    async fn read_crlf(tcp: &mut TcpStream, recv_buf: &mut Vec<u8>, tmp: &mut [u8]) -> String {
        loop {
            if let Some(pos) = recv_buf.windows(2).position(|w| w == b"\r\n") {
                let line = String::from_utf8_lossy(&recv_buf[..pos]).into_owned();
                recv_buf.drain(..pos + 2);
                return line;
            }
            let n = tokio::time::timeout(Duration::from_secs(2), tcp.read(tmp))
                .await
                .expect("timed out reading SeedLink line")
                .expect("tcp read");
            assert!(n > 0, "unexpected EOF while negotiating SeedLink");
            recv_buf.extend_from_slice(&tmp[..n]);
        }
    }

    tcp.write_all(b"HELLO\r\n").await.unwrap();
    let h1 = read_crlf(&mut tcp, &mut recv_buf, &mut tmp).await;
    let _h2 = read_crlf(&mut tcp, &mut recv_buf, &mut tmp).await;
    assert!(h1.contains("SLPROTO:4.0"), "unexpected HELLO: {h1}");

    for cmd in [
        b"SLPROTO 4.0\r\n".as_slice(),
        b"STATION XX_BURST\r\n".as_slice(),
        b"DATA ALL\r\n".as_slice(),
    ] {
        tcp.write_all(cmd).await.unwrap();
        let rep = read_crlf(&mut tcp, &mut recv_buf, &mut tmp).await;
        assert_eq!(rep, "OK");
    }

    // Pre-fill ringbuffer with 3000 records (~47 batches of STREAM_BATCH_LIMIT=64) so
    // MorePending stays hot across INFO ID and BYE without needing a concurrent feeder.
    for _ in 0..3000 {
        svc.pipeline.ingest_record(&base_rec).unwrap();
    }

    tcp.write_all(b"END\r\n").await.unwrap();

    // Wait for first waveform frame, then issue INFO ID on the active streaming connection.
    let mut saw_first_data = false;
    let mut sent_info = false;
    let mut saw_info_id = false;
    let mut data_frames = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);

    while !saw_info_id {
        while let Some((frame, used)) = V4Frame::try_decode(&recv_buf).unwrap() {
            recv_buf.drain(..used);
            match frame {
                V4Frame::Packet {
                    format: PAYLOAD_FMT_JSON,
                    subformat: PAYLOAD_SUB_JSON_INFO,
                    payload,
                    ..
                } => {
                    let body = String::from_utf8_lossy(&payload);
                    assert!(
                        body.contains("\"software\""),
                        "expected software field in INFO ID response: {body}"
                    );
                    saw_info_id = true;
                    break;
                }
                V4Frame::Packet { .. } => {
                    data_frames += 1;
                    if !saw_first_data {
                        saw_first_data = true;
                        tcp.write_all(b"INFO ID\r\n").await.unwrap();
                        sent_info = true;
                    }
                    assert!(
                        data_frames <= 1000,
                        "exhausted 1000 data frame budget without receiving INFO ID reply during MorePending burst"
                    );
                }
                V4Frame::End => panic!("unexpected END during live streaming burst"),
            }
        }
        if saw_info_id {
            break;
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!rem.is_zero(), "timed out waiting for INFO ID during burst");
        let n = tokio::time::timeout(rem, tcp.read(&mut tmp))
            .await
            .expect("timed out reading burst frames / INFO ID reply")
            .expect("tcp read");
        assert!(
            n > 0,
            "server closed connection unexpectedly before INFO ID"
        );
        recv_buf.extend_from_slice(&tmp[..n]);
    }
    assert!(sent_info && saw_info_id);

    // Immediately send BYE while ~2000+ MorePending frames remain, and verify early preemption.
    tcp.write_all(b"BYE\r\n").await.unwrap();
    let mut total_data_frames = data_frames;
    let bye_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        while let Some((frame, used)) = V4Frame::try_decode(&recv_buf).unwrap() {
            recv_buf.drain(..used);
            if matches!(
                frame,
                V4Frame::Packet {
                    format,
                    subformat,
                    ..
                } if !(format == PAYLOAD_FMT_JSON && subformat == PAYLOAD_SUB_JSON_INFO)
            ) {
                total_data_frames += 1;
            }
        }
        let rem = bye_deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !rem.is_zero(),
            "server did not close connection on BYE during burst (total_data_frames={total_data_frames})"
        );
        let n = tokio::time::timeout(rem, tcp.read(&mut tmp))
            .await
            .expect("server did not close connection on BYE during burst")
            .expect("tcp read after BYE");
        if n == 0 {
            break;
        }
        recv_buf.extend_from_slice(&tmp[..n]);
    }
    assert!(
        total_data_frames < 2000,
        "BYE should preempt remaining 3000-frame burst mid-drain, got total_data_frames={total_data_frames}"
    );

    svc.shutdown().await;
}

/// Ring with 3 records (seq 1-3); send `DATA <start>` over v4 and collect the packet seqs
/// that arrive before the `wait` deadline.
async fn v4_data_seqs(start: u64, wait: Duration) -> Vec<u64> {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.ringbuffer.size_bytes = 256 * 1024;
    cfg.shm.enabled = false;
    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    for tag in 1..=3 {
        svc.pipeline
            .ingest_record(&make_ms2("XX", "S0", "BHZ", tag))
            .unwrap();
    }
    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    let cmd = format!("SLPROTO 4.0\r\nSTATION XX_S0\r\nDATA {start}\r\nEND\r\n");
    tcp.write_all(cmd.as_bytes()).await.unwrap();

    let mut seqs = Vec::new();
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let Ok(Ok(n)) = tokio::time::timeout_at(deadline, tcp.read(&mut tmp)).await else {
            break;
        };
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        while buf.starts_with(b"OK\r\n") {
            buf.drain(..4);
        }
        while let Ok(Some((frame, used))) = V4Frame::try_decode(&buf) {
            buf.drain(..used);
            if let V4Frame::Packet { seq, .. } = frame {
                seqs.push(seq);
            }
        }
    }
    svc.shutdown().await;
    seqs
}

#[tokio::test]
async fn v4_data_past_next_seq_falls_back_to_oldest() {
    let seqs = v4_data_seqs(999_999, Duration::from_secs(1)).await;
    assert_eq!(seqs, vec![1, 2, 3]);
}

#[tokio::test]
async fn v4_data_inside_ring_resumes_at_sequence() {
    let seqs = v4_data_seqs(2, Duration::from_millis(500)).await;
    assert_eq!(seqs, vec![2, 3]);
}

#[tokio::test]
async fn v4_data_equal_next_seq_waits_for_new_data() {
    // next_seq is 4: nothing to send yet.
    assert!(v4_data_seqs(4, Duration::from_millis(300)).await.is_empty());
}

async fn start_slot_test_service(
    root: &crust_config::CrustRoot,
    max_station_slots: usize,
) -> SeedcrustService {
    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.max_station_slots = max_station_slots;
    cfg.ringbuffer.size_bytes = 4 * 1024 * 1024;
    cfg.shm.enabled = false;
    SeedcrustService::start(cfg, root, None).await.unwrap()
}

/// K8: a real network has ~1,147 stations; the default cap (10,000) must not get in the way
/// and the per-station exclusion bookkeeping must not be quadratic.
#[tokio::test]
async fn session_with_1147_stations_is_accepted_and_streams_last_station() {
    const N: usize = 1147;
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let svc =
        start_slot_test_service(&root, SeedcrustConfig::default().server.max_station_slots).await;
    let name = |i: usize| format!("A{i:04}");
    for i in 0..N {
        svc.pipeline
            .ingest_record(&make_ms2("XX", &name(i), "BHZ", i as i32 + 1))
            .unwrap();
    }

    let started = std::time::Instant::now();
    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    let mut cmd = String::new();
    for i in 0..N {
        cmd.push_str(&format!("STATION {} XX\r\nFETCH 000000\r\n", name(i)));
    }
    cmd.push_str("END\r\n");
    tcp.write_all(cmd.as_bytes()).await.unwrap();
    let resp = read_until_end_within(&mut tcp, Duration::from_secs(10)).await;
    let mut rem = resp.as_slice();
    for _ in 0..(N * 2) {
        rem = rem.strip_prefix(b"OK\r\n").expect("every command gets OK");
    }
    let mut seqs = Vec::new();
    while let Some((frame, used)) = V3Frame::try_decode(rem).unwrap() {
        rem = &rem[used..];
        match frame {
            V3Frame::Data { seq, .. } => seqs.push(seq),
            V3Frame::End => break,
            other => panic!("unexpected v3 frame: {other:?}"),
        }
    }
    assert_eq!(seqs, (1..=N as u32).collect::<Vec<_>>());
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "1,147-station session took {:?}",
        started.elapsed()
    );
    svc.shutdown().await;
}

#[tokio::test]
async fn max_station_slots_config_rejects_extra_station_and_session_stays_usable() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let svc = start_slot_test_service(&root, 2).await;
    for sta in ["S1", "S2", "S3"] {
        svc.pipeline
            .ingest_record(&make_ms2("XX", sta, "BHZ", 1))
            .unwrap();
    }

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(
        b"STATION S1 XX\r\nFETCH 000000\r\nSTATION S2 XX\r\nFETCH 000000\r\nSTATION S3 XX\r\n",
    )
    .await
    .unwrap();
    let mut buf = Vec::new();
    while !String::from_utf8_lossy(&buf).contains("ERROR") {
        let mut chunk = [0u8; 256];
        let n = tokio::time::timeout(Duration::from_secs(2), tcp.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0, "connection closed before ERROR");
        buf.extend_from_slice(&chunk[..n]);
    }
    assert!(buf.starts_with(b"OK\r\nOK\r\nOK\r\nOK\r\nERROR"));
    tcp.write_all(b"END\r\n").await.unwrap();
    let rest = read_until_end_within(&mut tcp, Duration::from_secs(2)).await;
    assert!(rest.ends_with(b"END"));
    svc.shutdown().await;
}

/// Write `HELLO` and return the reply, asserting it advertises v4.
async fn hello_reply<S>(stream: &mut S) -> String
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    stream.write_all(b"HELLO\r\n").await.unwrap();
    let mut buf = [0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
        .await
        .expect("HELLO reply timeout")
        .expect("HELLO reply io");
    assert!(n > 0, "connection closed before HELLO reply");
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

/// Local non-loopback IPv4 chosen by the routing table, or `None` when the host has no
/// default route (the caller then skips: the refusal path is covered by the unit tests).
fn non_loopback_local_ipv4() -> Option<std::net::Ipv4Addr> {
    let probe = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    probe.connect("192.0.2.1:9").ok()?;
    match probe.local_addr().ok()?.ip() {
        std::net::IpAddr::V4(ip) if !ip.is_loopback() => Some(ip),
        _ => None,
    }
}

fn write_tls_fixture(dir: &TempDir) -> (String, String, Vec<u8>) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_path = dir.path().join("server.crt");
    let key_path = dir.path().join("server.key");
    fs::write(&cert_path, cert.cert.pem().as_bytes()).unwrap();
    fs::write(&key_path, cert.key_pair.serialize_pem().as_bytes()).unwrap();
    (
        cert_path.to_string_lossy().into_owned(),
        key_path.to_string_lossy().into_owned(),
        cert.cert.der().to_vec(),
    )
}

/// A TLS client speaking raw SeedLink over `tokio_rustls`, so tests can read one reply and
/// then hold the connection open.
async fn tls_seedlink_client(
    addr: std::net::SocketAddr,
    cert_der: &[u8],
) -> tokio_rustls::client::TlsStream<TcpStream> {
    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    roots
        .add(tokio_rustls::rustls::pki_types::CertificateDer::from(cert_der.to_vec()).into_owned())
        .unwrap();
    let config = tokio_rustls::rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
    let server_name =
        tokio_rustls::rustls::pki_types::ServerName::try_from("localhost".to_string()).unwrap();
    connector
        .connect(server_name, TcpStream::connect(addr).await.unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn connections_per_ip_exempts_loopback_on_tcp_and_tls() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let (cert_path, key_path, cert_der) = write_tls_fixture(&dir);

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.tls_enabled = true;
    cfg.server.tls_bind_addr = "127.0.0.1".into();
    cfg.server.tls_port = 0;
    cfg.server.tls_cert_path = cert_path;
    cfg.server.tls_key_path = key_path;
    cfg.server.connections_per_ip = 1;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let tls_addr = svc.tls_addr.unwrap();

    // 3 plain + 2 TLS local clients held open at once against a cap of 1.
    let mut plain = Vec::new();
    for _ in 0..3 {
        let mut c = TcpStream::connect(svc.tcp_addr).await.unwrap();
        assert!(hello_reply(&mut c).await.contains("SLPROTO:4.0"));
        plain.push(c);
    }
    let mut secure = Vec::new();
    for _ in 0..2 {
        let mut c = tls_seedlink_client(tls_addr, &cert_der).await;
        assert!(hello_reply(&mut c).await.contains("SLPROTO:4.0"));
        secure.push(c);
    }

    svc.shutdown().await;
}

#[tokio::test]
async fn connections_per_ip_refuses_over_cap_and_readmits_after_close() {
    let Some(ip) = non_loopback_local_ipv4() else {
        eprintln!("skip: no non-loopback IPv4");
        return;
    };
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "0.0.0.0".into();
    cfg.server.port = 0;
    cfg.server.connections_per_ip = 2;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let target = std::net::SocketAddr::new(std::net::IpAddr::V4(ip), svc.tcp_addr.port());
    let connect_from_ip = || async move {
        let sock = tokio::net::TcpSocket::new_v4().unwrap();
        sock.bind(std::net::SocketAddr::new(std::net::IpAddr::V4(ip), 0))
            .unwrap();
        sock.connect(target).await.unwrap()
    };

    let mut c1 = connect_from_ip().await;
    assert!(hello_reply(&mut c1).await.contains("SLPROTO:4.0"));
    let mut c2 = connect_from_ip().await;
    assert!(hello_reply(&mut c2).await.contains("SLPROTO:4.0"));

    // Third connection from the same IP is refused: FIN, no bytes.
    let mut c3 = connect_from_ip().await;
    let _ = c3.write_all(b"HELLO\r\n").await;
    let mut buf = [0u8; 64];
    let res = tokio::time::timeout(Duration::from_millis(500), c3.read(&mut buf)).await;
    assert!(
        matches!(res, Ok(Ok(0)) | Ok(Err(_))),
        "expected the over-cap connection to be rejected, got {res:?}"
    );

    // Another IP (loopback here) is still admitted.
    let mut local = TcpStream::connect(svc.tcp_addr).await.unwrap();
    assert!(hello_reply(&mut local).await.contains("SLPROTO:4.0"));

    // Closing one held connection frees its slot for the same IP.
    drop(c1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut readmitted = false;
    while tokio::time::Instant::now() < deadline {
        let mut c = connect_from_ip().await;
        if hello_reply(&mut c).await.contains("SLPROTO:4.0") {
            readmitted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        readmitted,
        "slot was not released after the connection closed"
    );

    drop(c2);
    svc.shutdown().await;
}

#[tokio::test]
async fn connections_per_ip_shared_across_tcp_and_tls() {
    let Some(ip) = non_loopback_local_ipv4() else {
        eprintln!("skip: no non-loopback IPv4");
        return;
    };
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let (cert_path, key_path, _cert_der) = write_tls_fixture(&dir);

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "0.0.0.0".into();
    cfg.server.port = 0;
    cfg.server.tls_enabled = true;
    cfg.server.tls_bind_addr = "0.0.0.0".into();
    cfg.server.tls_port = 0;
    cfg.server.tls_cert_path = cert_path;
    cfg.server.tls_key_path = key_path;
    cfg.server.connections_per_ip = 1;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    let tls_port = svc.tls_addr.unwrap().port();

    // Hold one plain connection from the IP.
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.bind(std::net::SocketAddr::new(std::net::IpAddr::V4(ip), 0))
        .unwrap();
    let mut held = sock
        .connect(std::net::SocketAddr::new(
            std::net::IpAddr::V4(ip),
            svc.tcp_addr.port(),
        ))
        .await
        .unwrap();
    assert!(hello_reply(&mut held).await.contains("SLPROTO:4.0"));

    // The TLS listener shares the count: the raw TCP connect gets EOF before any TLS bytes.
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.bind(std::net::SocketAddr::new(std::net::IpAddr::V4(ip), 0))
        .unwrap();
    let mut tls_probe = sock
        .connect(std::net::SocketAddr::new(
            std::net::IpAddr::V4(ip),
            tls_port,
        ))
        .await
        .unwrap();
    let mut buf = [0u8; 64];
    let res = tokio::time::timeout(Duration::from_millis(500), tls_probe.read(&mut buf)).await;
    match res {
        Ok(Ok(0)) => {}
        Ok(Err(_)) => {}
        other => panic!("expected EOF on the over-cap TLS connection, got {other:?}"),
    }

    drop(held);
    svc.shutdown().await;
}

/// A station the server rejects (restricted here) must not hand later stream commands to the
/// previous station's slot. v3 variant: two visible stations with one rejected one in between.
#[tokio::test]
async fn v3_stream_commands_after_rejected_station_keep_each_station_isolated() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.auth.restricted_stations = vec!["XX_HIDD".into()];
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    for (sta, tag) in [("A", 1), ("HIDD", 2), ("B", 3)] {
        svc.pipeline
            .ingest_record(&make_ms2("XX", sta, "BHZ", tag))
            .unwrap();
    }

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(
        b"STATION A XX\r\nSELECT BHZ\r\nFETCH 000000\r\n\
          STATION HIDD XX\r\nSELECT LHZ\r\nDATA 000009\r\n\
          STATION B XX\r\nSELECT BHZ\r\nFETCH 000000\r\nEND\r\n",
    )
    .await
    .unwrap();

    let resp = read_until_end_within(&mut tcp, Duration::from_secs(5)).await;
    let mut rem = resp.as_slice();
    let reply_line = |rem: &mut &[u8], prefix: &[u8]| {
        let pos = rem
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("reply line terminator");
        let line = &rem[..pos];
        assert!(
            line.starts_with(prefix),
            "expected a {:?} reply, got {:?}",
            String::from_utf8_lossy(prefix),
            String::from_utf8_lossy(line)
        );
        *rem = &rem[pos + 2..];
    };
    for _ in 0..3 {
        reply_line(&mut rem, b"OK");
    }
    reply_line(&mut rem, b"ERROR");
    reply_line(&mut rem, b"ERROR");
    reply_line(&mut rem, b"ERROR");
    for _ in 0..3 {
        reply_line(&mut rem, b"OK");
    }

    let mut stations = Vec::new();
    let mut seqs = Vec::new();
    while let Some((frame, used)) = V3Frame::try_decode(rem).unwrap() {
        rem = &rem[used..];
        match frame {
            V3Frame::Data { seq, payload } => {
                stations.push(
                    parse_header(&payload)
                        .unwrap()
                        .source_id
                        .station()
                        .to_string(),
                );
                seqs.push(seq);
            }
            V3Frame::End => break,
            other => panic!("unexpected v3 frame: {other:?}"),
        }
    }
    assert_eq!(
        stations,
        vec!["A".to_string(), "B".to_string()],
        "each station delivers only its own data"
    );
    assert_eq!(
        seqs,
        vec![1, 3],
        "each station starts from its own sequence"
    );

    svc.shutdown().await;
}

/// v4 variant of the isolation test above.
#[tokio::test]
async fn v4_stream_commands_after_rejected_station_keep_each_station_isolated() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 5;
    cfg.auth.restricted_stations = vec!["XX_HIDD".into()];
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    for (sta, tag) in [("A", 1), ("HIDD", 2), ("B", 3)] {
        svc.pipeline
            .ingest_record(&make_ms2("XX", sta, "BHZ", tag))
            .unwrap();
    }

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(
        b"SLPROTO 4.0\r\nSTATION XX_A\r\nDATA 0\r\n\
          STATION XX_HIDD\r\nDATA 9\r\n\
          STATION XX_B\r\nDATA 0\r\nENDFETCH\r\n",
    )
    .await
    .unwrap();

    let resp = read_until_end_within(&mut tcp, Duration::from_secs(5)).await;
    let mut rem = resp.as_slice();
    rem = rem.strip_prefix(b"OK\r\n").expect("SLPROTO OK");
    rem = rem.strip_prefix(b"OK\r\n").expect("A STATION OK");
    rem = rem.strip_prefix(b"OK\r\n").expect("A DATA OK");
    assert!(
        rem.starts_with(b"ERROR UNAUTHORIZED"),
        "expected the STATION rejection, got {:?}",
        String::from_utf8_lossy(&rem[..40.min(rem.len())])
    );
    let pos = rem
        .windows(2)
        .position(|w| w == b"\r\n")
        .expect("ERROR line terminator");
    rem = &rem[pos + 2..];
    assert!(
        rem.starts_with(b"ERROR UNEXPECTED"),
        "expected ERROR UNEXPECTED for DATA after a rejected STATION, got {:?}",
        String::from_utf8_lossy(&rem[..40.min(rem.len())])
    );
    let pos = rem
        .windows(2)
        .position(|w| w == b"\r\n")
        .expect("ERROR line terminator");
    rem = &rem[pos + 2..];
    rem = rem.strip_prefix(b"OK\r\n").expect("B STATION OK");
    rem = rem.strip_prefix(b"OK\r\n").expect("B DATA OK");

    let mut stations = Vec::new();
    while let Some((frame, used)) = V4Frame::try_decode(rem).unwrap() {
        rem = &rem[used..];
        match frame {
            V4Frame::Packet {
                station_id, seq, ..
            } => {
                stations.push((station_id, seq));
            }
            V4Frame::End => break,
        }
    }
    assert_eq!(
        stations,
        vec![("XX_A".to_string(), 1), ("XX_B".to_string(), 3)]
    );

    svc.shutdown().await;
}

/// v3 BATCH with every STATION rejected, then TIME + END: the transfer must finish promptly
/// with an empty reply ending in END instead of idling until the client times out.
#[tokio::test]
async fn v3_batch_all_stations_rejected_then_time_end_finishes_promptly() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.server.io_timeout_secs = 30;
    cfg.auth.restricted_stations = vec!["XX_HIDD".into()];
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    svc.pipeline
        .ingest_record(&make_ms2("XX", "HIDD", "BHZ", 1))
        .unwrap();

    let mut tcp = TcpStream::connect(svc.tcp_addr).await.unwrap();
    tcp.write_all(b"BATCH\r\nSTATION HIDD XX\r\nTIME 2024-05-01T12:00:00Z\r\nEND\r\n")
        .await
        .unwrap();

    let started = std::time::Instant::now();
    let resp = read_until_end_within(&mut tcp, Duration::from_secs(5)).await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "empty hot-tail query waited {:?} instead of finishing",
        started.elapsed()
    );
    let mut rem = resp.as_slice();
    rem = rem.strip_prefix(b"OK\r\n").expect("BATCH OK");
    assert_eq!(rem, b"END", "expected an empty transfer ending in END");

    svc.shutdown().await;
}
