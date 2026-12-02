use std::fs;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use crust_config::{CrustRoot, init_root};
use crust_ipc::ShmRingWriter;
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
    fn child_mut(&mut self) -> &mut Child {
        self.0.as_mut().expect("child already taken")
    }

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

fn setup_daemon_root() -> (TempDir, CrustRoot) {
    let dir = TempDir::new_in("/tmp").expect("create /tmp tempdir");
    let root = CrustRoot::from_path(dir.path()).expect("CrustRoot from tempdir");
    init_root(&root).expect("init CrustRoot");
    fs::create_dir_all(root.plugins_dir().join("crustarc")).expect("create plugin dir");
    fs::copy(
        concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
        root.plugin_defaults_path("crustarc"),
    )
    .expect("copy defaults.toml");
    (dir, root)
}

fn spawn_crustarc_daemon(root_dir: &Path, extra_args: &[&str]) -> ChildGuard {
    let bin = env!("CARGO_BIN_EXE_crustarc");
    let mut cmd = Command::new(bin);
    cmd.env_remove("RUST_LOG")
        .arg("--daemon")
        .arg("--root")
        .arg(root_dir)
        .args(extra_args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    ChildGuard(Some(cmd.spawn().expect("spawn crustarc --daemon")))
}

async fn wait_for_healthy(sock_path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if sock_path.exists() {
            let sock = sock_path.to_path_buf();
            if let Ok(Some(resp)) = tokio::task::spawn_blocking(move || {
                send_control_request(&sock, "test", &ControlRequest::Health).ok()
            })
            .await
                && resp.ok
                && resp.status == "healthy"
            {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "timed out waiting for healthy control socket at {}",
        sock_path.display()
    );
}

async fn wait_for_exit_within(guard: &mut ChildGuard, timeout: Duration) -> Option<ExitStatus> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = guard.child_mut().try_wait().expect("try_wait child") {
            return Some(status);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    None
}

fn build_ms2_with_year(year: i32, net: &str, sta: &str, seq_tag: i32, sec: u8) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").expect("valid SourceId");
    let t = NsTime::from_ymd_hms_ns(year, 6, 15, 0, 0, sec, 0).expect("valid NsTime");
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(
        &opts,
        SampleSlice::I32(&[seq_tag, seq_tag + 1, seq_tag + 2]),
    )
    .expect("pack miniSEED v2")
    .0
    .pop()
    .expect("non-empty miniSEED record")
}

async fn assert_daemon_exited_with_cleaned_socket(
    mut guard: ChildGuard,
    sock_path: &Path,
    timeout: Duration,
    expect_success: bool,
) {
    let exit_status = wait_for_exit_within(&mut guard, timeout).await;
    assert!(
        exit_status.is_some(),
        "crustarc --daemon hung instead of exiting promptly"
    );

    let output =
        tokio::task::spawn_blocking(move || guard.take().wait_with_output().expect("reap"))
            .await
            .expect("join reap task");
    let stderr = String::from_utf8_lossy(&output.stderr);
    if expect_success {
        assert!(
            output.status.success(),
            "expected clean exit status, got {:?}; stderr: {stderr}",
            output.status
        );
    } else {
        assert!(
            !output.status.success(),
            "expected non-zero exit status when archiver failed, got {:?}",
            output.status
        );
        assert!(
            stderr.contains("crustarc error:"),
            "expected error diagnostic on stderr, got: {stderr}"
        );
    }
    assert!(
        !sock_path.exists(),
        "control socket {} should be removed on exit",
        sock_path.display()
    );
    let probe_sock = sock_path.to_path_buf();
    let probe = tokio::task::spawn_blocking(move || {
        send_control_request(&probe_sock, "test", &ControlRequest::Health)
            .map_err(|e| e.to_string())
    })
    .await
    .expect("join probe task");
    assert!(
        probe.is_err(),
        "expected health probe to fail after daemon exit, got {probe:?}"
    );
}

#[tokio::test]
async fn daemon_exits_and_stops_health_checks_when_archiver_write_fails() {
    let (dir, root) = setup_daemon_root();
    let shm_path = root.var_run_dir().join("waveforms.shm");
    let sds_dir = root.var_data_dir().join("sds_issue70");
    let state_path = root.var_data_dir().join("crustarc/issue70.state");
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("create state dir");

    let mut writer = ShmRingWriter::create(&shm_path, 8, 2048).expect("create SHM ring");

    fs::write(
        root.plugin_override_path("crustarc"),
        format!(
            "source = \"shm\"\n\
             shm_path = \"{}\"\n\
             state_file = \"{}\"\n\
             state_interval = 1\n\
             buffer_blocks = 1\n\
             sync_interval_secs = 0\n\
             idle_flush_secs = 0\n\
             [[archives]]\n\
             layout = \"sds\"\n\
             path = \"{}\"\n",
            shm_path.display(),
            state_path.display(),
            sds_dir.display(),
        ),
    )
    .expect("write crustarc override");

    let guard = spawn_crustarc_daemon(dir.path(), &[]);
    let sock_path = root.var_run_dir().join("crustarc.sock");
    wait_for_healthy(&sock_path, Duration::from_secs(5)).await;

    // 1. Archive one valid 2024 record so we prove the archiver loop is actively running.
    let ok_frame =
        WaveformEnvelope::from_mseed_record(0, build_ms2_with_year(2024, "XX", "OK", 1, 1))
            .expect("build ok envelope")
            .to_ipc_frame()
            .expect("encode ok frame");
    writer.write_frame(&ok_frame).expect("write ok frame");

    let ok_sds_file = sds_dir.join("2024/XX/OK/BHZ.D/XX.OK.00.BHZ.D.2024.167");
    let ok_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < ok_deadline {
        if fs::metadata(&ok_sds_file).is_ok_and(|m| m.len() >= 512) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        fs::metadata(&ok_sds_file).is_ok_and(|m| m.len() >= 512),
        "timed out waiting for initial 2024 record in {}",
        ok_sds_file.display()
    );

    // 2. Inject a deterministic, root-safe write error by placing a regular file where year 2025 dir goes.
    fs::write(sds_dir.join("2025"), b"not-a-directory").expect("place blocking regular file");

    let fail_frame =
        WaveformEnvelope::from_mseed_record(1, build_ms2_with_year(2025, "XX", "FAIL", 2, 2))
            .expect("build fail envelope")
            .to_ipc_frame()
            .expect("encode fail frame");
    writer.write_frame(&fail_frame).expect("write fail frame");

    assert_daemon_exited_with_cleaned_socket(guard, &sock_path, Duration::from_secs(3), false)
        .await;
}

async fn spawn_mock_seedlink_server(
    stored: Vec<(u64, String, Vec<u8>)>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock SeedLink listener");
    let port = listener.local_addr().expect("mock local_addr").port();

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
                                            .expect("encode v3 frame"),
                                            ProtocolVersion::V4_0 => {
                                                V4Frame::mseed_data(2, *seq, sta, raw.clone())
                                                    .expect("build v4 frame")
                                                    .encode()
                                                    .expect("encode v4 frame")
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
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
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

#[tokio::test]
async fn daemon_exits_promptly_when_archiver_fails_at_startup() {
    let (dir, root) = setup_daemon_root();
    let missing_shm = root.var_run_dir().join("missing-issue70.shm");
    let shm_arg = format!("shm_path={}", missing_shm.display());

    let guard = spawn_crustarc_daemon(dir.path(), &["--set", "source=shm", "--set", &shm_arg]);
    let sock_path = root.var_run_dir().join("crustarc.sock");

    assert_daemon_exited_with_cleaned_socket(guard, &sock_path, Duration::from_secs(3), false)
        .await;
}

#[tokio::test]
async fn daemon_exits_cleanly_when_archiver_completes_ok_in_dialup_mode() {
    let (dir, root) = setup_daemon_root();
    let sds_dir = root.var_data_dir().join("sds_dialup");

    let rec = build_ms2_with_year(2024, "XX", "TEST", 1, 1);
    let (port, server) = spawn_mock_seedlink_server(vec![(1, "XX_TEST".to_string(), rec)]).await;

    fs::write(
        root.plugin_override_path("crustarc"),
        format!(
            "source = \"slink\"\n\
             seedlink_url = \"slink://127.0.0.1:{port}\"\n\
             dialup = true\n\
             streams = [\"XX_TEST\"]\n\
             state_interval = 1\n\
             sync_interval_secs = 0\n\
             idle_flush_secs = 0\n\
             [[archives]]\n\
             layout = \"sds\"\n\
             path = \"{}\"\n",
            sds_dir.display(),
        ),
    )
    .expect("write dialup crustarc override");

    let guard = spawn_crustarc_daemon(dir.path(), &[]);
    let sock_path = root.var_run_dir().join("crustarc.sock");

    assert_daemon_exited_with_cleaned_socket(guard, &sock_path, Duration::from_secs(5), true).await;
    server.abort();

    let sds_file = sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.167");
    assert_eq!(
        fs::metadata(&sds_file)
            .expect("archived SDS file metadata")
            .len(),
        512
    );
}
