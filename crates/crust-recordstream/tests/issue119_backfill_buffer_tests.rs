//! #119: SHM is buffered in order during a backfill and handed over at the buffer's front.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v3};
use crust_recordstream::{
    RecordStream, RecordStreamConfig, SeedLinkEndpoint, StreamEndpoint, WaveformEnvelope,
};
use crust_slink_proto::{HelloResponse, ServerAction, ServerSession, StreamConfig, V4Frame};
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

/// A v4 mock that sends every stored record at or above the requested sequence.
///
/// After `gate_after` it waits for `gate` before sending the rest, so the client sits in a
/// backfill with nothing to read from the server. `requested` collects each connection's
/// start sequence.
async fn spawn_gated_server(
    stored: Vec<(u64, String, Vec<u8>)>,
    gate_after: Option<u64>,
    gate: Arc<Notify>,
    requested: Arc<std::sync::Mutex<Vec<u64>>>,
) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    spawn_gated_server_limited(stored, gate_after, None, None, gate, requested).await
}

/// As [`spawn_gated_server`], but the first connection stops after `first_conn_max` and sends
/// `END`, so a second backfill is needed for the rest. A `corrupt_at` Sequence is sent as a
/// truncated miniSEED frame instead of the stored record.
async fn spawn_gated_server_limited(
    stored: Vec<(u64, String, Vec<u8>)>,
    gate_after: Option<u64>,
    first_conn_max: Option<u64>,
    corrupt_at: Option<u64>,
    gate: Arc<Notify>,
    requested: Arc<std::sync::Mutex<Vec<u64>>>,
) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_bg = Arc::clone(&conns);
    let handle = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            let stored = stored.clone();
            let gate = Arc::clone(&gate);
            let requested = Arc::clone(&requested);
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
                                ServerAction::StartTransfer { fetch_only } => {
                                    let min_seq = session
                                        .slots
                                        .first()
                                        .and_then(|s| s.start_seq)
                                        .unwrap_or(0);
                                    requested.lock().unwrap().push(min_seq);
                                    for (seq, sta, raw) in &stored {
                                        if *seq < min_seq {
                                            continue;
                                        }
                                        if conn_idx == 1 && first_conn_max.is_some_and(|m| *seq > m)
                                        {
                                            continue;
                                        }
                                        if gate_after == Some(*seq) {
                                            gate.notified().await;
                                        }
                                        let bytes = V4Frame::mseed_data(3, *seq, sta, raw.clone())
                                            .unwrap()
                                            .encode()
                                            .unwrap();
                                        if tcp.write_all(&bytes).await.is_err() {
                                            return;
                                        }
                                        if corrupt_at == Some(*seq) {
                                            // A frame whose header claims more bytes than it carries.
                                            let mut bad = raw.clone();
                                            bad.truncate(8);
                                            let bytes = V4Frame::mseed_data(3, *seq, sta, bad)
                                                .unwrap()
                                                .encode()
                                                .unwrap();
                                            if tcp.write_all(&bytes).await.is_err() {
                                                return;
                                            }
                                        }
                                    }
                                    if fetch_only {
                                        let _ = tcp.write_all(b"END").await;
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_)
                                | ServerAction::SendInfo { .. }
                                | ServerAction::SendCat => {}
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
    let (port, _conns, srv) =
        spawn_gated_server(server_records, Some(10), Arc::clone(&gate), requested).await;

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
    let (port, _conns, srv) = spawn_gated_server_limited(
        all_records.clone(),
        Some(10),
        Some(30),
        None,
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
    let (port, _conns, srv) = spawn_gated_server_limited(
        all_records.clone(),
        Some(40),
        None,
        None,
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
    let (port, _conns, srv) =
        spawn_gated_server(all_records.clone(), Some(5), Arc::clone(&gate), requested).await;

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

    // The server's ring laps while it waits: the buffer stays and is delivered after the backfill.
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
    // Seq 25 is past the SHM front (18) and comes back corrupt.
    let (port, _conns, srv) = spawn_gated_server_limited(
        all_records.clone(),
        None,
        None,
        Some(25),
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
    let (port, _conns, srv) = spawn_gated_server_limited(
        server_records,
        None,
        None,
        None,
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
    let (port, _conns, srv) =
        spawn_gated_server(all_records.clone(), Some(199), Arc::clone(&gate), requested).await;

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
    let (port, _conns, srv) =
        spawn_gated_server(all_records.clone(), Some(199), Arc::clone(&gate), requested).await;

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
