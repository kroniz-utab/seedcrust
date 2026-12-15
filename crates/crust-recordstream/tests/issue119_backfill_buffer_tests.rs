//! #119: SHM is buffered in order during a backfill and handed over at the buffer's front.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v3};
use crust_recordstream::{
    RecordStream, RecordStreamConfig, SeedLinkEndpoint, StateEntry, StateFile, StreamEndpoint,
    WaveformEnvelope,
};
use crust_slink_proto::{
    HelloResponse, SL_ALL_DATA_SEQUENCE, ServerAction, ServerReply, ServerSession, StreamConfig,
    V4ErrorCode, V4Frame,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

fn build_ms3(sid_str: &str, seq_tag: i32) -> Vec<u8> {
    let sid = SourceId::parse(sid_str).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    pack_v3(&opts, SampleSlice::I32(&[seq_tag, seq_tag + 1]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

/// Records `1..=stored_max` for `XX_TEST`, served over SeedLink v4.
fn stored_records(stored_max: u64) -> Vec<(u64, String, Vec<u8>)> {
    (1..=stored_max)
        .map(|seq| {
            (
                seq,
                "XX_TEST".to_string(),
                build_ms3("FDSN:XX_TEST_00_B_H_Z", seq as i32),
            )
        })
        .collect()
}

/// Knobs for [`spawn_gated_server`].
#[derive(Default)]
struct ServerOpts {
    /// Wait for the gate before sending this Sequence and everything after it.
    gate_after: Option<u64>,
    /// The first connection stops after this Sequence and sends `END`.
    first_conn_max: Option<u64>,
    /// Send this Sequence as a truncated miniSEED frame instead of the stored record.
    corrupt_at: Option<u64>,
    /// Advertised `ring_epoch` in `INFO` replies.
    ring_epoch: Option<&'static str>,
    /// Drop this many connections right after accept.
    fail_first_conns: usize,
    /// Wait for the gate before the first `StartTransfer` sends anything.
    gate_first_request: bool,
    /// Sequences the server's ring lost before it could send them.
    lapped: Option<std::ops::RangeInclusive<u64>>,
    /// Answer `ERROR` to the `STATION` of this id.
    reject_station: Option<&'static str>,
    /// Cut the first transfer after Sequence 5 and accept `reject_station` from then on.
    accept_after_first_transfer: bool,
}

/// A v4 mock that sends every stored record at or above the requested sequence.
///
/// While gated the client sits in a backfill with nothing to read from the server.
/// `requested` collects each connection's start sequence.
async fn spawn_gated_server(
    stored: Vec<(u64, String, Vec<u8>)>,
    opts: ServerOpts,
    gate: Arc<Notify>,
    requested: Arc<std::sync::Mutex<Vec<u64>>>,
) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let ServerOpts {
        gate_after,
        first_conn_max,
        corrupt_at,
        ring_epoch,
        fail_first_conns,
        gate_first_request,
        lapped,
        reject_station,
        accept_after_first_transfer,
    } = opts;
    let transfers = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);
    let handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            if conn_idx <= fail_first_conns {
                drop(tcp);
                continue;
            }
            let stored = stored.clone();
            let gate = Arc::clone(&gate);
            let requested = Arc::clone(&requested);
            let transfers = Arc::clone(&transfers);
            let lapped = lapped.clone();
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
                        let refused = line.starts_with("STATION")
                            && reject_station.is_some_and(|id| line.contains(id))
                            && !(accept_after_first_transfer
                                && !requested.lock().unwrap().is_empty());
                        let actions = if refused {
                            vec![ServerAction::SendReply(ServerReply::Error {
                                code: Some(V4ErrorCode::Arguments),
                                message: Some("unknown station".into()),
                                extended: None,
                            })]
                        } else {
                            session.handle_command(&line)
                        };
                        for act in actions {
                            match act {
                                ServerAction::SendHello => {
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (gated mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:4.0".into()],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if tcp.write_all(rep.to_wire_v4().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendInfo { level, .. } => {
                                    let epoch = ring_epoch
                                        .map(|e| format!(",\"ring_epoch\":\"{e}\""))
                                        .unwrap_or_default();
                                    let json = format!(
                                        "{{\"software\":\"mock/1.0\",\"organization\":\"Test\",\"item\":\"{level}\"{epoch}}}"
                                    );
                                    let bytes =
                                        V4Frame::json_info(1, json.into_bytes()).encode().unwrap();
                                    if tcp.write_all(&bytes).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { fetch_only } => {
                                    let min_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .filter(|s| *s != SL_ALL_DATA_SEQUENCE)
                                        .unwrap_or(0);
                                    let first_transfer = {
                                        let mut requested = requested.lock().unwrap();
                                        requested.push(min_seq);
                                        requested.len() == 1
                                    };
                                    if gate_first_request
                                        && transfers.fetch_add(1, Ordering::SeqCst) == 0
                                    {
                                        gate.notified().await;
                                    }
                                    for (seq, sta, raw) in &stored {
                                        if *seq < min_seq {
                                            continue;
                                        }
                                        if conn_idx == 1 && first_conn_max.is_some_and(|m| *seq > m)
                                        {
                                            continue;
                                        }
                                        if accept_after_first_transfer && first_transfer && *seq > 5
                                        {
                                            return;
                                        }
                                        if lapped.as_ref().is_some_and(|l| l.contains(seq)) {
                                            continue;
                                        }
                                        if gate_after == Some(*seq) {
                                            gate.notified().await;
                                        }
                                        let mut raw = raw.clone();
                                        if corrupt_at == Some(*seq) {
                                            // A header that claims more bytes than it carries.
                                            raw.truncate(8);
                                        }
                                        let bytes = V4Frame::mseed_data(3, *seq, sta, raw)
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        if tcp.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                    }
                                    if conn_idx == 1 && first_conn_max.is_some() {
                                        // An unexpected EOF: the client must retry after the last
                                        // yielded Sequence.
                                        return;
                                    }
                                    if fetch_only {
                                        let _ = tcp.write_all(b"END").await;
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_) | ServerAction::SendCat => {}
                            }
                        }
                    }
                    match tcp.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });
    (port, conns, handle)
}

fn shm_cfg(shm_path: &std::path::Path, port: u16) -> RecordStreamConfig {
    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.to_path_buf(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext("127.0.0.1", port))),
        },
        vec![StreamConfig {
            station_id: "XX_TEST".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    );
    cfg.shm_poll_interval = Duration::from_millis(5);
    cfg
}

fn write_frames(
    writer: &mut ShmRingWriter,
    records: &[(u64, String, Vec<u8>)],
    seqs: std::ops::RangeInclusive<u64>,
) {
    for (seq, _, raw) in records.iter().filter(|(s, _, _)| seqs.contains(s)) {
        let env = WaveformEnvelope::from_mseed_record(*seq, raw.clone()).unwrap();
        writer.write_frame(&env.to_ipc_frame().unwrap()).unwrap();
    }
}

/// `tracing` output captured for the lifetime of the returned guard's subscriber.
#[derive(Clone, Default)]
struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);

impl LogBuf {
    fn snapshot(&self) -> Vec<u8> {
        self.0.lock().unwrap().clone()
    }
}

impl std::io::Write for LogBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
    type Writer = LogBuf;
    fn make_writer(&'a self) -> LogBuf {
        self.clone()
    }
}

#[tokio::test]
async fn shm_is_read_while_backfill_is_waiting() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("buffer_while_gated.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    // The server holds 1..=30 only; SHM will carry up to 130.
    let all_records = stored_records(130);
    let server_records = stored_records(30);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (port, _conns, srv) = spawn_gated_server(
        server_records,
        ServerOpts {
            gate_after: Some(10),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut rs = RecordStream::connect(shm_cfg(&shm_path, port))
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, vec![1, 2]);

    // Overrun the 16-slot ring: SHM keeps 18..=30, so the backfill must fill 3..=17 and SHM the rest.
    write_frames(&mut writer, &all_records, 3..=30);

    // The server is now gated after seq 10. Keep the ring fed while it waits.
    for burst_start in (31..=130).step_by(8) {
        let burst_end = (burst_start + 7).min(130);
        write_frames(&mut writer, &all_records, burst_start..=burst_end);
        if let Ok(Ok(Some(rec))) =
            tokio::time::timeout(Duration::from_millis(30), rs.next_record()).await
        {
            got.push(rec.envelope.sequence);
        }
    }
    gate.notify_waiters();

    // Everything up to 130 must arrive, in order, with no duplicate.
    while got.len() < 130 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {:?}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=130).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 1);

    srv.abort();
}

#[tokio::test]
async fn overrun_while_buffering_is_backfilled_after_the_buffer_drains() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("overrun_while_buffering.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(60);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (port, _conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            gate_after: Some(10),
            first_conn_max: Some(30),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut rs = RecordStream::connect(shm_cfg(&shm_path, port))
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    // Overrun the ring so the backfill starts, then let it deliver 3..=9 and gate.
    write_frames(&mut writer, &all_records, 3..=30);
    while got.len() < 9 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=9).collect::<Vec<u64>>());

    // While the backfill waits, lap the 16-slot ring: the reader must keep the gap, stop
    // reading SHM, and backfill it once the buffer drains.
    write_frames(&mut writer, &all_records, 31..=60);
    let _ = tokio::time::timeout(Duration::from_millis(50), rs.next_record()).await;

    gate.notify_one();

    while got.len() < 60 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=60).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 2);

    srv.abort();
}

#[tokio::test]
async fn backfill_hands_over_at_first_buffered_record() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("handover.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(40);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    // The server sends 1..=40 but never END: only the handover can end the episode.
    let (port, _conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            gate_after: Some(40),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut rs = RecordStream::connect(shm_cfg(&shm_path, port))
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    // Overrun: SHM keeps 18..=30, so after the backfill reaches 18 it must hand over to the buffer.
    write_frames(&mut writer, &all_records, 3..=30);

    while got.len() < 30 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=30).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 1);

    srv.abort();
}

#[tokio::test]
async fn server_lapped_mid_backfill_keeps_buffered_records() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("lapped.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(30);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (port, _conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            gate_after: Some(5),
            lapped: Some(6..=24),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut rs = RecordStream::connect(shm_cfg(&shm_path, port))
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    // Overrun, then let the backfill deliver 3..=4 and gate (seq 5 waits at the gate).
    write_frames(&mut writer, &all_records, 3..=30);
    while got.len() < 4 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=4).collect::<Vec<u64>>());

    // The server's ring lapped 6..=24 while it waited. 6..=18 are gone everywhere; 19..=24 survive
    // only in the buffer and must still be delivered.
    gate.notify_one();
    while got.len() < 17 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=5).chain(19..=30).collect::<Vec<u64>>());

    srv.abort();
}

#[tokio::test]
async fn corrupt_backfill_record_past_the_front_does_not_skip_buffered_records() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("corrupt_past_front.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(40);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    // Seq 19 is the SHM front, so the first backfill packet to reach it is corrupt.
    let (port, _conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            corrupt_at: Some(19),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut rs = RecordStream::connect(shm_cfg(&shm_path, port))
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    write_frames(&mut writer, &all_records, 3..=30);
    while got.len() < 30 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(
        got,
        (1..=30).collect::<Vec<u64>>(),
        "a corrupt backfill record past the front must not skip buffered records"
    );

    srv.abort();
}

#[tokio::test]
async fn backfill_gap_counts_only_up_to_the_buffer_front() {
    let logs = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("gap_count.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(40);
    // The server holds only 25.., so its first delivered record (25) is where the gap check
    // runs, while SHM still holds 19..=24.
    let server_records: Vec<_> = all_records
        .iter()
        .filter(|(seq, _, _)| *seq >= 25)
        .cloned()
        .collect();
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (port, _conns, srv) = spawn_gated_server(
        server_records,
        ServerOpts::default(),
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    // The gap warning is only computed for the plain wildcard setup.
    let mut cfg = shm_cfg(&shm_path, port);
    cfg.streams = vec![StreamConfig {
        station_id: "*".into(),
        selectors: Vec::new(),
        last_seq: None,
        last_timestamp: None,
    }];
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    // Overrun into the buffer: SHM keeps 19..=30.
    write_frames(&mut writer, &all_records, 3..=30);
    // The backfill's first record is 25, past the front (19), so the handover happens then.
    while got.len() < 14 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    // 6..=18 were never written: the ring skipped them, and the server skipped them too.
    let expected: Vec<u64> = (1..=2).chain(19..=30).collect();
    assert_eq!(got, expected);
    let text = String::from_utf8(logs.snapshot()).unwrap();
    assert!(
        text.contains("backfill_gap"),
        "a real gap before the front must still be reported: {text}"
    );
    assert!(
        text.contains("skipped=16") && text.contains("first_seq=19"),
        "the gap must stop at the buffer front (3..=19 = 16), not run to the server's 25: {text}"
    );

    srv.abort();
}

#[tokio::test]
async fn full_buffer_pauses_shm_and_recovers() {
    let logs = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("full_buffer.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(200);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    // The server delivers 3..=198 then waits at 199, so the buffer has plenty of time to fill.
    let (port, _conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            gate_after: Some(199),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut cfg = shm_cfg(&shm_path, port);
    cfg.max_backfill_buffer_records = 8;
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    // One burst laps the 16-slot ring: the buffer takes what survives and then pauses, so the
    // ring is not read any further and nothing is lost.
    write_frames(&mut writer, &all_records, 3..=200);

    // Consume the backfill up to 50; by then the 8-record buffer is certainly full and paused.
    while got.len() < 50 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    gate.notify_one();

    while got.len() < 200 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=200).collect::<Vec<u64>>());
    let text = String::from_utf8(logs.snapshot()).unwrap();
    assert_eq!(
        text.matches("backfill_buffer_full").count(),
        1,
        "exactly one WARN per episode: {text}"
    );

    srv.abort();
}

#[tokio::test]
async fn buffer_is_bounded_by_bytes() {
    let logs = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("bounded_bytes.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(200);
    // One envelope's payload size bounds how many fit.
    let one_rec = WaveformEnvelope::from_mseed_record(1, all_records[0].2.clone()).unwrap();
    let payload = one_rec.record.len();
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (port, _conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            gate_after: Some(199),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut cfg = shm_cfg(&shm_path, port);
    cfg.max_backfill_buffer_records = 1_000_000;
    // Room for two records: a third must not be buffered.
    cfg.max_backfill_buffer_bytes = payload * 2;
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    write_frames(&mut writer, &all_records, 3..=200);

    while got.len() < 50 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    gate.notify_one();

    while got.len() < 200 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=200).collect::<Vec<u64>>());
    let text = String::from_utf8(logs.snapshot()).unwrap();
    assert!(
        text.contains("backfill_buffer_full"),
        "the byte limit must trigger the same pause: {text}"
    );

    srv.abort();
}

#[tokio::test]
async fn epoch_change_while_buffering_discards_old_ring_frames() {
    let logs = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("epoch_buffer.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    // The old ring holds Sequences around 5,000,000.
    let base = 5_000_000u64;
    let old_records: Vec<(u64, String, Vec<u8>)> = (0..=40u64)
        .map(|i| {
            (
                base + i,
                "XX_TEST".to_string(),
                build_ms3("FDSN:XX_TEST_00_B_H_Z", i as i32),
            )
        })
        .collect();
    write_frames(&mut writer, &old_records, base..=base + 2);

    // The backfill server gates its first transfer, so the backfill stays pending while SHM is
    // buffered. It advertises the new epoch and the first probe connection is dropped.
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (port, _conns, srv) = spawn_gated_server(
        old_records.clone(),
        ServerOpts {
            gate_first_request: true,
            ring_epoch: Some("e2e2e2e2e2e2e2e2"),
            fail_first_conns: 1,
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    let mut cfg = shm_cfg(&shm_path, port);
    cfg.check_ring_epoch = true;
    // Long enough that the failed probe is not retried before the ring is replaced.
    cfg.backoff.initial = Duration::from_secs(2);
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    // A checkpoint well below the ring makes the first read a startup gap: it buffers the frame
    // and starts a backfill, which then stays pending on the gate.
    let mut state = StateFile::new(vec![StateEntry {
        station_id: "XX_TEST".into(),
        sequence: Some(base - 10),
        timestamp: None,
    }]);
    state.ring_epoch = Some("e1e1e1e1e1e1e1e1".into());
    rs.apply_state_file(&state);

    // The backfill is pending from here on, so SHM frames are buffered rather than yielded.
    for _ in 0..3 {
        let _ = tokio::time::timeout(Duration::from_millis(20), rs.next_record()).await;
    }
    write_frames(&mut writer, &old_records, base + 3..=base + 40);
    for _ in 0..5 {
        let _ = tokio::time::timeout(Duration::from_millis(20), rs.next_record()).await;
    }

    // The ring is recreated at the same path; the epoch probe retry now sees the new epoch.
    let mut new_writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();
    let new_records = stored_records(5);
    write_frames(&mut new_writer, &new_records, 1..=5);

    // Once the probe retries, old-ring buffered frames must be discarded and only the recreated
    // ring's 1..=5 delivered.
    let mut tail = Vec::new();
    while tail.len() < 5 {
        let rec = tokio::time::timeout(Duration::from_secs(8), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out, tail {tail:?}"))
            .unwrap()
            .unwrap();
        tail.push(rec.envelope.sequence);
    }
    assert_eq!(tail, (1..=5).collect::<Vec<u64>>());

    // A live record of the recreated ring still arrives.
    let env =
        WaveformEnvelope::from_mseed_record(6, build_ms3("FDSN:XX_TEST_00_B_H_Z", 6)).unwrap();
    new_writer
        .write_frame(&env.to_ipc_frame().unwrap())
        .unwrap();
    let live = tokio::time::timeout(Duration::from_secs(8), rs.next_record())
        .await
        .expect("live record of the recreated ring must arrive")
        .unwrap()
        .unwrap();
    assert_eq!(live.envelope.sequence, 6);

    let text = String::from_utf8(logs.snapshot()).unwrap();
    let line = text
        .lines()
        .find(|l| l.contains("ring_reset"))
        .expect("WARN ring_loss kind=ring_reset");
    let dropped: usize = line
        .split("buffered_dropped=")
        .nth(1)
        .and_then(|rest| {
            rest.split(|c: char| !c.is_ascii_digit())
                .next()
                .and_then(|n| n.parse().ok())
        })
        .expect("ring_reset WARN must report buffered_dropped");
    assert!(
        dropped > 0,
        "frames buffered from the old ring must be discarded: {line}"
    );

    srv.abort();
    gate.notify_one();
}

#[tokio::test]
async fn disconnect_while_buffering_resumes_after_last_yielded() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("disconnect.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(40);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    // The first connection delivers 1..=4 then stops without END (an unexpected EOF); the
    // second must resume after the last yielded Sequence.
    let (port, _conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            first_conn_max: Some(4),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        Arc::clone(&requested),
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut rs = RecordStream::connect(shm_cfg(&shm_path, port))
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    // Overrun so the backfill starts, then buffer the surviving ring frames.
    write_frames(&mut writer, &all_records, 3..=30);
    while got.len() < 30 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=30).collect::<Vec<u64>>());

    // The retry resumed after the last yielded record, not from the buffer's front.
    let starts = requested.lock().unwrap().clone();
    assert!(
        starts.len() >= 2 && starts[1] > 4,
        "the retry must resume after the last yielded Sequence: {starts:?}"
    );

    srv.abort();
}

#[tokio::test]
async fn buffering_survives_select_cancellation() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("cancel.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();

    let all_records = stored_records(40);
    let gate = Arc::new(Notify::new());
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (port, conns, srv) = spawn_gated_server(
        all_records.clone(),
        ServerOpts {
            gate_after: Some(10),
            ..ServerOpts::default()
        },
        Arc::clone(&gate),
        requested,
    )
    .await;

    write_frames(&mut writer, &all_records, 1..=2);
    let mut rs = RecordStream::connect(shm_cfg(&shm_path, port))
        .await
        .unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(
            tokio::time::timeout(Duration::from_secs(2), rs.next_record())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .envelope
                .sequence,
        );
    }

    write_frames(&mut writer, &all_records, 3..=30);
    // Cancel next_record() every 5 ms while the backfill runs: no record may be lost or repeated.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
    while tokio::time::Instant::now() < deadline {
        if let Ok(res) = tokio::time::timeout(Duration::from_millis(5), rs.next_record()).await
            && let Some(rec) = res.unwrap()
        {
            got.push(rec.envelope.sequence);
        }
    }
    gate.notify_one();
    while got.len() < 30 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out at {}, got {got:?}", got.len() + 1))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=30).collect::<Vec<u64>>());
    assert_eq!(
        conns.load(Ordering::SeqCst),
        1,
        "cancellation must not reconnect"
    );

    srv.abort();
}

/// The reader is already on the recreated ring when the probe finds a new epoch, and the server's
/// own ring holds less than SHM: every frame SHM still has must be delivered.
#[tokio::test]
async fn epoch_change_at_startup_keeps_frames_only_shm_still_holds() {
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("epoch_startup.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();
    let records = stored_records(5);
    write_frames(&mut writer, &records, 1..=5);
    let (port, _conns, srv) = spawn_gated_server(
        records[3..].to_vec(),
        ServerOpts {
            ring_epoch: Some("e2e2e2e2e2e2e2e2"),
            ..ServerOpts::default()
        },
        Arc::new(Notify::new()),
        Arc::default(),
    )
    .await;

    let mut cfg = shm_cfg(&shm_path, port);
    cfg.check_ring_epoch = true;
    let mut rs = RecordStream::connect(cfg).await.unwrap();
    let mut state = StateFile::new(vec![StateEntry {
        station_id: "XX_TEST".into(),
        sequence: Some(5_000_000),
        timestamp: None,
    }]);
    state.ring_epoch = Some("e1e1e1e1e1e1e1e1".into());
    rs.apply_state_file(&state);

    let mut got = Vec::new();
    while got.len() < 5 {
        let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
            .await
            .unwrap_or_else(|_| panic!("timed out, got {got:?}"))
            .unwrap()
            .unwrap();
        got.push(rec.envelope.sequence);
    }
    assert_eq!(got, (1..=5).collect::<Vec<u64>>());

    srv.abort();
}

/// A station the backfill server refuses must not stall the others, and its hole must be reported
/// by every backfill, not only when the refusal is new.
#[tokio::test]
async fn every_backfill_reports_stations_it_could_not_recover() {
    let logs = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("rejected.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();
    let records = stored_records(60);
    let (port, _conns, srv) = spawn_gated_server(
        records.clone(),
        ServerOpts {
            reject_station: Some("XX_GONE"),
            ..ServerOpts::default()
        },
        Arc::new(Notify::new()),
        Arc::default(),
    )
    .await;

    let mut cfg = shm_cfg(&shm_path, port);
    let mut gone = cfg.streams[0].clone();
    gone.station_id = "XX_GONE".into();
    cfg.streams.push(gone);
    let mut rs = RecordStream::connect(cfg).await.unwrap();

    let mut got = Vec::new();
    for (burst, upto) in [(1..=2, 2), (3..=30, 30), (31..=60, 60)] {
        write_frames(&mut writer, &records, burst);
        while got.len() < upto {
            let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
                .await
                .unwrap_or_else(|_| panic!("timed out, got {got:?}"))
                .unwrap()
                .unwrap();
            got.push(rec.envelope.sequence);
        }
    }
    assert_eq!(got, (1..=60).collect::<Vec<u64>>());
    assert_eq!(rs.backfill_events(), 2);
    let text = String::from_utf8(logs.snapshot()).unwrap();
    assert_eq!(
        text.matches("backfill_station_rejected").count(),
        2,
        "one report per backfill: {text}"
    );

    srv.abort();
}

/// A station refused first and accepted on the retry resumes after the records the others already
/// passed, so the finished backfill must still report it.
#[tokio::test]
async fn station_accepted_only_on_a_backfill_retry_is_still_reported() {
    let logs = LogBuf::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("accepted_late.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 16, 4352).unwrap();
    let records = stored_records(30);
    let (port, _conns, srv) = spawn_gated_server(
        records.clone(),
        ServerOpts {
            reject_station: Some("XX_LATE"),
            accept_after_first_transfer: true,
            ..ServerOpts::default()
        },
        Arc::new(Notify::new()),
        Arc::default(),
    )
    .await;

    let mut cfg = shm_cfg(&shm_path, port);
    cfg.backoff.initial = Duration::from_millis(20);
    let mut late = cfg.streams[0].clone();
    late.station_id = "XX_LATE".into();
    cfg.streams.push(late);
    let mut rs = RecordStream::connect(cfg).await.unwrap();

    let mut got = Vec::new();
    for (burst, upto) in [(1..=2, 2), (3..=30, 30)] {
        write_frames(&mut writer, &records, burst);
        while got.len() < upto {
            let rec = tokio::time::timeout(Duration::from_secs(5), rs.next_record())
                .await
                .unwrap_or_else(|_| panic!("timed out, got {got:?}"))
                .unwrap()
                .unwrap();
            got.push(rec.envelope.sequence);
        }
    }
    assert_eq!(got, (1..=30).collect::<Vec<u64>>());
    assert!(
        rs.rejected_stations().is_empty(),
        "the retry accepted every station"
    );
    let text = String::from_utf8(logs.snapshot()).unwrap();
    assert!(
        text.contains("backfill_station_rejected") && text.contains("XX_LATE"),
        "the hole must be reported: {text}"
    );

    srv.abort();
}
