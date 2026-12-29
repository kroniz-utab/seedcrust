use std::fs;
use std::net::SocketAddr;
use std::time::Duration;

use crust_config::{CrustRoot, ResolveRequest, init_root, resolve_config};
use crust_slink_proto::{PAYLOAD_FMT_JSON, PAYLOAD_SUB_JSON_INFO, V4Frame};
use seedcrust::SeedcrustService;
use seedcrust::config::{SeedcrustConfig, ServerConfig};
use seedcrust::server::SeedcrustRuntimeSnapshot;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[test]
fn empty_and_whitespace_software_falls_back_to_package_version() {
    let expected = format!("SeedLink v4.0 (seedcrust/{})", env!("CARGO_PKG_VERSION"));
    assert_eq!(ServerConfig::default().software, expected);

    for raw in [
        "[server]\nsoftware = \"\"\n",
        "[server]\nsoftware = \"   \t \"\n",
    ] {
        let cfg: SeedcrustConfig = toml::from_str(raw).expect("parse SeedcrustConfig TOML");
        let snapshot = SeedcrustRuntimeSnapshot::from_config(&cfg).expect("build runtime snapshot");
        let meta = snapshot.metadata("2026-01-01T00:00:00Z", true);
        assert_eq!(meta.software, expected);
    }
}

#[test]
fn layer1_defaults_toml_resolves_to_package_version() {
    let dir = TempDir::new().expect("tempdir");
    let root = CrustRoot::from_path(dir.path()).expect("crust root");
    init_root(&root).expect("init root");

    let plugin_dir = root.plugins_dir().join("seedcrust");
    fs::create_dir_all(&plugin_dir).expect("create plugin dir");
    fs::write(
        plugin_dir.join("defaults.toml"),
        include_str!("../defaults.toml"),
    )
    .expect("write Layer-1 defaults.toml");

    let resolved =
        resolve_config(&root, &ResolveRequest::new("seedcrust")).expect("resolve config");
    let cfg: SeedcrustConfig = resolved.deserialize().expect("deserialize SeedcrustConfig");

    assert!(
        cfg.server.software.trim().is_empty(),
        "Layer-1 defaults.toml must leave server.software empty so package version derives dynamically; got {:?}",
        cfg.server.software
    );

    let snapshot = SeedcrustRuntimeSnapshot::from_config(&cfg).expect("build runtime snapshot");
    let meta = snapshot.metadata("2026-01-01T00:00:00Z", true);
    assert_eq!(
        meta.software,
        format!("SeedLink v4.0 (seedcrust/{})", env!("CARGO_PKG_VERSION"))
    );
}

async fn read_line_crlf(stream: &mut TcpStream, buf: &mut Vec<u8>) -> String {
    loop {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let line = buf.drain(..=pos).collect::<Vec<u8>>();
            return String::from_utf8_lossy(&line)
                .trim_end_matches(['\r', '\n'])
                .to_string();
        }
        let mut chunk = [0u8; 512];
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("read line timeout")
            .expect("read line io");
        assert!(n > 0, "unexpected EOF while reading SeedLink reply line");
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn query_hello_and_v4_info_id(addr: SocketAddr) -> (String, String) {
    let mut tcp = TcpStream::connect(addr).await.expect("connect seedlink");
    let mut buf = Vec::new();

    tcp.write_all(b"HELLO\r\n").await.expect("write HELLO");
    let hello_line1 = read_line_crlf(&mut tcp, &mut buf).await;
    let _hello_org = read_line_crlf(&mut tcp, &mut buf).await;
    let hello_software = hello_line1
        .split_once("::")
        .map_or(hello_line1.as_str(), |(left, _)| left.trim_end())
        .to_string();

    tcp.write_all(b"SLPROTO 4.0\r\n")
        .await
        .expect("write SLPROTO 4.0");
    let slproto_reply = read_line_crlf(&mut tcp, &mut buf).await;
    assert_eq!(slproto_reply, "OK");

    tcp.write_all(b"INFO ID\r\n").await.expect("write INFO ID");
    loop {
        if let Some((
            V4Frame::Packet {
                format,
                subformat,
                payload,
                ..
            },
            _,
        )) = V4Frame::try_decode(&buf).expect("decode V4Frame")
        {
            assert_eq!(format, PAYLOAD_FMT_JSON);
            assert_eq!(subformat, PAYLOAD_SUB_JSON_INFO);
            let v: serde_json::Value =
                serde_json::from_slice(&payload).expect("parse v4 INFO ID JSON");
            let info_software = v["software"]
                .as_str()
                .expect("INFO ID JSON string field 'software'")
                .to_string();
            return (hello_software, info_software);
        }
        let mut chunk = [0u8; 1024];
        let n = tokio::time::timeout(Duration::from_secs(2), tcp.read(&mut chunk))
            .await
            .expect("read INFO ID timeout")
            .expect("read INFO ID io");
        assert!(n > 0, "unexpected EOF waiting for v4 INFO ID");
        buf.extend_from_slice(&chunk[..n]);
    }
}

#[tokio::test]
async fn seedlink_hello_and_info_advertise_package_version_and_respect_explicit_override() {
    let expected = format!("SeedLink v4.0 (seedcrust/{})", env!("CARGO_PKG_VERSION"));

    // 1. Default Layer-1 defaults.toml advertises SeedLink v4.0 (seedcrust/<CARGO_PKG_VERSION>)
    let dir_default = TempDir::new().expect("tempdir");
    let root_default = CrustRoot::from_path(dir_default.path()).expect("crust root");
    init_root(&root_default).expect("init root");
    let plugin_dir = root_default.plugins_dir().join("seedcrust");
    fs::create_dir_all(&plugin_dir).expect("create plugin dir");
    fs::write(
        plugin_dir.join("defaults.toml"),
        include_str!("../defaults.toml"),
    )
    .expect("write Layer-1 defaults.toml");

    let resolved =
        resolve_config(&root_default, &ResolveRequest::new("seedcrust")).expect("resolve config");
    let mut cfg_default: SeedcrustConfig =
        resolved.deserialize().expect("deserialize SeedcrustConfig");
    cfg_default.server.bind_addr = "127.0.0.1".into();
    cfg_default.server.port = 0;
    cfg_default.ringbuffer.size_bytes = 64 * 1024;
    cfg_default.shm.enabled = false;

    let svc_default = SeedcrustService::start(cfg_default, &root_default, None)
        .await
        .expect("start default seedcrust service");
    let (hello_sw, info_sw) = query_hello_and_v4_info_id(svc_default.tcp_addr).await;
    assert_eq!(hello_sw, expected);
    assert_eq!(info_sw, expected);
    svc_default.shutdown().await;

    // 2. Explicit non-empty server.software overrides the default verbatim
    let dir_custom = TempDir::new().expect("tempdir");
    let root_custom = CrustRoot::from_path(dir_custom.path()).expect("crust root");
    init_root(&root_custom).expect("init root");

    let cfg_custom: SeedcrustConfig = toml::from_str(
        r#"[server]
bind_addr = "127.0.0.1"
port = 0
software = "CustomLink v4.0 (myorg/9.9.9)"

[ringbuffer]
size_bytes = 65536

[shm]
enabled = false
"#,
    )
    .expect("parse custom SeedcrustConfig");

    let svc_custom = SeedcrustService::start(cfg_custom, &root_custom, None)
        .await
        .expect("start custom seedcrust service");
    let (custom_hello_sw, custom_info_sw) = query_hello_and_v4_info_id(svc_custom.tcp_addr).await;
    assert_eq!(custom_hello_sw, "CustomLink v4.0 (myorg/9.9.9)");
    assert_eq!(custom_info_sw, "CustomLink v4.0 (myorg/9.9.9)");
    svc_custom.shutdown().await;
}
