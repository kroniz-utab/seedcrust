use std::fs;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crust_config::{CrustRoot, init_root};
use crust_ipc::{ShmRingWriter, TOPIC_WAVEFORM};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::{ControlRequest, send_control_request};
use crust_recordstream::WaveformEnvelope;
use crust_slink_proto::{
    HelloResponse, ProtocolVersion, ServerAction, ServerSession, V3Frame, V4Frame, v3_wire_seq,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn take(&mut self) -> Child {
        self.0.take().expect("child already taken")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn build_ms2(net: &str, sta: &str, seq_tag: i32, hour: u8, min: u8, sec: u8) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 15, hour, min, sec, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(
        &opts,
        SampleSlice::I32(&[seq_tag, seq_tag + 1, seq_tag + 2]),
    )
    .unwrap()
    .0
    .pop()
    .unwrap()
}

async fn spawn_mock_seedlink_server(
    stored: Vec<(u64, String, Vec<u8>)>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let handle = tokio::spawn(async move {
        while let Ok((mut io, _)) = listener.accept().await {
            let stored = stored.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("XX_TEST");
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];

                loop {
                    while let Some((line_bytes, _, consumed)) =
                        crust_slink_proto::try_read_command_line(&buf)
                    {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        for act in session.handle_command(&line) {
                            match act {
                                ServerAction::SendHello => {
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (mock)".into(),
                                        organization: "CrustTest".into(),
                                        capabilities: vec![
                                            "SLPROTO:3.1".into(),
                                            "SLPROTO:4.0".into(),
                                            "CAP".into(),
                                        ],
                                    };
                                    if io.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    let wire = match session.protocol {
                                        ProtocolVersion::V3_1 => rep.to_wire_v3(),
                                        ProtocolVersion::V4_0 => rep.to_wire_v4(),
                                    };
                                    if io.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { fetch_only } => {
                                    let min_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    for (seq, sta, raw) in &stored {
                                        let include =
                                            if min_seq == crust_slink_proto::SL_ALL_DATA_SEQUENCE {
                                                true
                                            } else {
                                                *seq >= min_seq
                                            };
                                        if !include {
                                            continue;
                                        }
                                        let bytes = match session.protocol {
                                            ProtocolVersion::V3_1 => V3Frame::Data {
                                                seq: v3_wire_seq(*seq),
                                                payload: raw.clone(),
                                            }
                                            .encode()
                                            .unwrap(),
                                            ProtocolVersion::V4_0 => {
                                                V4Frame::mseed_data(2, *seq, sta, raw.clone())
                                                    .unwrap()
                                                    .encode()
                                                    .unwrap()
                                            }
                                        };
                                        if io.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                    }
                                    if fetch_only {
                                        let _ = io.write_all(b"END").await;
                                    }
                                }
                                ServerAction::SendInfo { .. } => {
                                    // The ring-epoch probe sends INFO ID before backfilling.
                                    let json = br#"{"software":"mock","organization":"CrustTest"}"#;
                                    if session.protocol == ProtocolVersion::V4_0
                                        && io
                                            .write_all(
                                                &V4Frame::json_info(1, json.to_vec())
                                                    .encode()
                                                    .unwrap(),
                                            )
                                            .await
                                            .is_err()
                                    {
                                        return;
                                    }
                                }
                                ServerAction::VerifyAuth(_) | ServerAction::SendCat => {}
                                ServerAction::Close => return,
                            }
                        }
                    }

                    match io.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });

    (port, handle)
}

#[test]
fn crustarc_version_and_help_skip_tracing_subscriber_init() {
    let bin = env!("CARGO_BIN_EXE_crustarc");

    let ver = Command::new(bin)
        .env_remove("RUST_LOG")
        .arg("-V")
        .output()
        .unwrap();
    assert!(ver.status.success());
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout),
        format!("crustarc version: {}\n", env!("CARGO_PKG_VERSION"))
    );
    assert!(
        ver.stderr.is_empty(),
        "expected clean stderr on -V, got: {}",
        String::from_utf8_lossy(&ver.stderr)
    );

    let help = Command::new(bin)
        .env_remove("RUST_LOG")
        .arg("-h")
        .output()
        .unwrap();
    assert!(help.status.success());
    assert!(
        help.stdout.is_empty(),
        "expected empty stdout on -h, got: {}",
        String::from_utf8_lossy(&help.stdout)
    );
    let help_err = String::from_utf8_lossy(&help.stderr);
    assert!(help_err.contains("Usage: crustarc"));
}

#[tokio::test]
async fn crustarc_standalone_print_packets_and_rust_log_emit_on_stderr() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let stored = vec![
        (
            1,
            "XX_TEST".to_string(),
            build_ms2("XX", "TEST", 1, 1, 0, 1),
        ),
        (
            2,
            "XX_TEST".to_string(),
            build_ms2("XX", "TEST", 2, 1, 0, 2),
        ),
    ];
    let (port, server) = spawn_mock_seedlink_server(stored).await;
    let bin = env!("CARGO_BIN_EXE_crustarc");

    // 1. `-p` without `-v` must emit `received waveform packet` at INFO level on stderr,
    //    keeping stdout completely empty.
    let out = tokio::task::spawn_blocking({
        let sds_dir = sds_dir.clone();
        move || {
            Command::new(bin)
                .env_remove("RUST_LOG")
                .args([
                    "-d",
                    "-p",
                    "-SDS",
                    sds_dir.to_str().unwrap(),
                    "-S",
                    "XX_TEST",
                    &format!("slink://127.0.0.1:{port}"),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "crustarc -p failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stdout.is_empty(),
        "standalone CLI stdout must remain empty, got: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stderr_str = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr_str.contains("received waveform packet"),
        "expected packet log on stderr with -p without -v, got: {stderr_str}"
    );
    assert!(
        stderr_str.contains("INFO"),
        "expected human-readable INFO level on stderr, got: {stderr_str}"
    );

    // 2. `RUST_LOG=warn` overrides default CLI info level and suppresses INFO events.
    let warn_out = tokio::task::spawn_blocking(move || {
        Command::new(bin)
            .env("RUST_LOG", "warn")
            .args([
                "-d",
                "-p",
                "-S",
                "XX_TEST",
                &format!("slink://127.0.0.1:{port}"),
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(warn_out.status.success());
    let warn_stderr = String::from_utf8_lossy(&warn_out.stderr);
    assert!(
        !warn_stderr.contains("received waveform packet"),
        "expected RUST_LOG=warn to suppress INFO packet logs, got: {warn_stderr}"
    );

    server.abort();
}

#[tokio::test]
async fn crustarc_daemon_overrun_gap_emits_warning_and_backfill_completion_on_stderr() {
    let dir = TempDir::new_in("/tmp").unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();

    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .unwrap();

    let mut stored = Vec::new();
    for seq in 0..10u64 {
        stored.push((
            seq,
            "XX_TEST".to_string(),
            build_ms2("XX", "TEST", seq as i32, 1, 0, seq as u8),
        ));
    }
    let (port, server) = spawn_mock_seedlink_server(stored.clone()).await;

    let shm_path = root.var_run_dir().join("waveforms.shm");
    let sds_dir = root.var_data_dir().join("sds_obs");
    let state_path = root.var_data_dir().join("crustarc/obs.state");
    fs::create_dir_all(state_path.parent().unwrap()).unwrap();

    let mut writer = ShmRingWriter::create(&shm_path, 4, 2048).unwrap();
    for (seq, _, raw) in stored.iter().take(2) {
        let frame = WaveformEnvelope::from_mseed_record(*seq, raw.clone())
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        assert_eq!(frame.topic_id, TOPIC_WAVEFORM);
        writer.write_frame(&frame).unwrap();
    }

    fs::write(
        root.plugin_override_path("crustarc"),
        format!(
            "source = \"shm\"\n\
             shm_path = \"{}\"\n\
             seedlink_url = \"slink://127.0.0.1:{port}\"\n\
             state_file = \"{}\"\n\
             state_interval = 1\n\
             sync_interval_secs = 1\n\
             idle_flush_secs = 1\n\
             streams = [\"XX_TEST\"]\n\
             [[archives]]\n\
             layout = \"sds\"\n\
             path = \"{}\"\n",
            shm_path.display(),
            state_path.display(),
            sds_dir.display()
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_crustarc");
    let child = Command::new(bin)
        .env_remove("RUST_LOG")
        .args([
            "--daemon",
            "--root",
            dir.path().to_str().unwrap(),
            "--set",
            "logging.level=info",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));

    let sds_file = sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167");
    let sock_path = root.var_run_dir().join("crustarc.sock");

    // Wait until initial 2 SHM packets (0 and 1) are persisted to disk (state_interval = 1 flushes immediately).
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 1024) && sock_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 1024),
        "timed out waiting for initial SHM packets"
    );

    // Overrun the 4-slot SHM ring with sequences 2..10 -> triggers ReadOutcome::OverrunGap.
    for (seq, _, raw) in stored.iter().skip(2) {
        let frame = WaveformEnvelope::from_mseed_record(*seq, raw.clone())
            .unwrap()
            .to_ipc_frame()
            .unwrap();
        writer.write_frame(&frame).unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        if fs::metadata(&sds_file).is_ok_and(|m| m.len() >= 10 * 512) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        fs::metadata(&sds_file).unwrap().len(),
        10 * 512,
        "expected all 10 records recovered via OverrunGap backfill + SHM"
    );

    let shutdown_resp = tokio::task::spawn_blocking(move || {
        send_control_request(&sock_path, "test", &ControlRequest::Shutdown).unwrap()
    })
    .await
    .unwrap();
    assert!(shutdown_resp.ok);

    let output = tokio::task::spawn_blocking(move || guard.take().wait_with_output().unwrap())
        .await
        .unwrap();
    server.abort();

    assert!(
        output.status.success(),
        "crustarc --daemon failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stderr_str = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr_str.contains("OverrunGap") && stderr_str.contains("WARN"),
        "expected OverrunGap WARN log on stderr, got: {stderr_str}"
    );
    assert!(
        stderr_str.contains("starting shm:// SeedLink backfill"),
        "expected backfill start log on stderr, got: {stderr_str}"
    );
    assert!(
        stderr_str.contains("completed shm:// SeedLink backfill"),
        "expected backfill completion log on stderr, got: {stderr_str}"
    );

    for line in stderr_str.lines().filter(|l| !l.trim().is_empty()) {
        let parsed: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|e| panic!("expected JSON line on daemon stderr, got {line:?}: {e}"));
        assert!(parsed.get("level").is_some());
    }
}

#[tokio::test]
async fn crustarc_daemon_invalid_logging_level_falls_back_to_info() {
    let dir = TempDir::new_in("/tmp").unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();

    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .unwrap();

    let shm_path = root.var_run_dir().join("waveforms.shm");
    let _writer = ShmRingWriter::create(&shm_path, 4, 2048).unwrap();
    fs::write(
        root.plugin_override_path("crustarc"),
        format!(
            "source = \"shm\"\nshm_path = \"{}\"\narchives = []\n",
            shm_path.display()
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_crustarc");
    let child = Command::new(bin)
        .env_remove("RUST_LOG")
        .args([
            "--daemon",
            "--root",
            dir.path().to_str().unwrap(),
            "--set",
            "logging.level=definitely_invalid_level",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));

    let sock_path = root.var_run_dir().join("crustarc.sock");
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if sock_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(sock_path.exists(), "timed out waiting for crustarc.sock");

    let shutdown_resp = tokio::task::spawn_blocking(move || {
        send_control_request(&sock_path, "test", &ControlRequest::Shutdown).unwrap()
    })
    .await
    .unwrap();
    assert!(shutdown_resp.ok);

    let output = tokio::task::spawn_blocking(move || guard.take().wait_with_output().unwrap())
        .await
        .unwrap();
    assert!(output.status.success());

    let stderr_str = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr_str.contains("\"level\":\"INFO\""),
        "expected fallback INFO JSON logs on stderr, got: {stderr_str}"
    );
}
