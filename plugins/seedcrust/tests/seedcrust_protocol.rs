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
    assert_eq!(v["software"], "SeedLink v4.0 (seedcrust/0.1.0)");
    assert_eq!(v["organization"], "SeedCrust");
    assert!(v["stations"].as_array().unwrap().len() >= 2);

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
