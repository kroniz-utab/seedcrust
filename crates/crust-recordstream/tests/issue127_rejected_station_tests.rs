//! #127: a station the upstream does not carry must not take down the other stations.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_recordstream::{
    ProtocolPreference, RecordStream, RecordStreamConfig, RecordStreamError, SeedLinkEndpoint,
    StateFile, StateFileFormat, StreamEndpoint,
};
use crust_slink_proto::{StreamConfig, V3Frame, V4Frame};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(3);

/// What the server does with `SELECT`/`DATA` sent after a rejected `STATION`.
#[derive(Clone, Copy)]
enum AfterReject {
    /// SeisComP seedlink: `ERROR` until the next accepted `STATION`.
    Error,
    /// seedcrust: `OK`, applied to the previously accepted station.
    HitsPreviousStation,
}

/// Subscriptions in force when `END` arrived, as `(station, DATA line)`.
type Subscriptions = Vec<(String, String)>;

struct Mock {
    port: u16,
    /// One entry per connection that reached `END`.
    ended: Arc<Mutex<Vec<Subscriptions>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn record(station_id: &str) -> Vec<u8> {
    let (net, sta) = station_id.split_once('_').unwrap();
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let start = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, start, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    let (mut records, _) = pack_v2(&opts, SampleSlice::I32(&[1, 2, 3])).unwrap();
    records.pop().unwrap()
}

/// Upstream that serves one record per subscribed station after `END`. `known[n]` lists the
/// stations of the n-th connection that reaches `END`; the last one stays open, earlier ones close.
async fn spawn_mock(v4: bool, after_reject: AfterReject, known: &[&[&'static str]]) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let known: Vec<Vec<&'static str>> = known.iter().map(|k| k.to_vec()).collect();
    let ended: Arc<Mutex<Vec<Subscriptions>>> = Arc::default();
    let log = Arc::clone(&ended);
    let task = tokio::spawn(async move {
        let mut held_open = Vec::new();
        'connection: loop {
            let (socket, _) = listener.accept().await.unwrap();
            let round = log.lock().unwrap().len().min(known.len() - 1);
            let (reader, mut writer) = socket.into_split();
            let mut lines = BufReader::new(reader).lines();
            let mut subs: Subscriptions = Vec::new();
            let mut invalid = false;
            loop {
                let Ok(Some(line)) = lines.next_line().await else {
                    continue 'connection;
                };
                let mut words = line.split_ascii_whitespace();
                let accepted = match words.next().unwrap_or_default() {
                    "HELLO" => {
                        let hello: &[u8] = if v4 {
                            b"SeedLink v4.0 (mock) :: SLPROTO:4.0 SLPROTO:3.1\r\nmock\r\n"
                        } else {
                            b"SeedLink v3.3 (mock)\r\nmock\r\n"
                        };
                        let _ = writer.write_all(hello).await;
                        continue;
                    }
                    "STATION" => {
                        let first = words.next().unwrap();
                        let id = match words.next() {
                            Some(net) => format!("{net}_{first}"),
                            None => first.to_string(),
                        };
                        invalid = !known[round].contains(&id.as_str());
                        if !invalid {
                            subs.push((id, String::new()));
                        }
                        !invalid
                    }
                    "SELECT" | "DATA" | "FETCH" => {
                        let rejected = invalid && matches!(after_reject, AfterReject::Error);
                        if !rejected
                            && line.starts_with("DATA")
                            && let Some(last) = subs.last_mut()
                        {
                            last.1 = line.trim_end().to_string();
                        }
                        !rejected
                    }
                    "END" => break,
                    _ => true,
                };
                let reply: &[u8] = match (accepted, v4) {
                    (true, _) => b"OK\r\n",
                    (false, true) => b"ERROR ARGUMENTS unknown station\r\n",
                    (false, false) => b"ERROR\r\n",
                };
                if writer.write_all(reply).await.is_err() {
                    continue 'connection;
                }
            }
            for (seq, (station, _)) in (1000u32..).zip(&subs) {
                let raw = record(station);
                let frame = if v4 {
                    V4Frame::mseed_data(2, u64::from(seq), station, raw)
                        .unwrap()
                        .encode()
                } else {
                    V3Frame::Data { seq, payload: raw }.encode()
                };
                let _ = writer.write_all(&frame.unwrap()).await;
            }
            let last_round = round == known.len() - 1;
            log.lock().unwrap().push(subs);
            if last_round {
                held_open.push((lines, writer));
            }
        }
    });
    Mock { port, ended, task }
}

/// `stations` are `(id, last_seq)`; every one carries its own selector.
fn config(mock: &Mock, v4: bool, stations: &[(&str, u64)]) -> RecordStreamConfig {
    let mut endpoint = SeedLinkEndpoint::plaintext("127.0.0.1", mock.port);
    endpoint.protocol = if v4 {
        ProtocolPreference::PinV4
    } else {
        ProtocolPreference::PinV3
    };
    let streams = stations
        .iter()
        .map(|(id, seq)| StreamConfig {
            station_id: (*id).into(),
            selectors: vec!["BHZ".into()],
            last_seq: Some(*seq),
            last_timestamp: None,
        })
        .collect();
    let mut cfg = RecordStreamConfig::new(StreamEndpoint::SeedLink(endpoint), streams);
    cfg.io_timeout = Duration::from_secs(1);
    cfg.backoff.initial = Duration::from_millis(10);
    cfg.backoff.max = Duration::from_millis(20);
    cfg
}

async fn connect(cfg: RecordStreamConfig) -> Result<RecordStream, RecordStreamError> {
    timeout(LIMIT, RecordStream::connect(cfg))
        .await
        .expect("connect() retries forever instead of finishing")
}

async fn next_station(rs: &mut RecordStream) -> String {
    timeout(LIMIT, rs.next_record())
        .await
        .expect("no record from an accepted station")
        .unwrap()
        .expect("stream ended")
        .station_id
}

fn subs(expected: &[(&str, &str)]) -> Subscriptions {
    expected
        .iter()
        .map(|(id, data)| (id.to_string(), data.to_string()))
        .collect()
}

async fn known_unknown_known(v4: bool, after_reject: AfterReject, data: [&str; 2]) {
    let mock = spawn_mock(v4, after_reject, &[&["IA_AAA", "IA_CCC"]]).await;
    let stations = [("IA_AAA", 15), ("IA_BAD", 31), ("IA_CCC", 47)];
    let mut rs = connect(config(&mock, v4, &stations)).await.unwrap();

    assert_eq!(next_station(&mut rs).await, "IA_AAA");
    assert_eq!(next_station(&mut rs).await, "IA_CCC");
    // Each known station resumes from its own sequence, not from the rejected one's.
    assert_eq!(
        *mock.ended.lock().unwrap(),
        [subs(&[("IA_AAA", data[0]), ("IA_CCC", data[1])])]
    );
}

#[tokio::test]
async fn v3_unknown_station_is_skipped_and_known_stations_deliver() {
    for after_reject in [AfterReject::Error, AfterReject::HitsPreviousStation] {
        known_unknown_known(false, after_reject, ["DATA 000010", "DATA 000030"]).await;
    }
}

#[tokio::test]
async fn v4_unknown_station_is_skipped_and_known_stations_deliver() {
    for after_reject in [AfterReject::Error, AfterReject::HitsPreviousStation] {
        known_unknown_known(true, after_reject, ["DATA 16", "DATA 48"]).await;
    }
}

async fn all_rejected(v4: bool) {
    let mock = spawn_mock(v4, AfterReject::Error, &[&[]]).await;
    let stations = [("IA_BAD", 15), ("IA_WORSE", 31)];
    let err = connect(config(&mock, v4, &stations))
        .await
        .err()
        .expect("connect() must fail when every station is rejected")
        .to_string();

    for needle in ["station", "IA_BAD", "IA_WORSE"] {
        assert!(err.contains(needle), "'{needle}' missing in: {err}");
    }
    assert!(mock.ended.lock().unwrap().is_empty(), "END was sent");
}

#[tokio::test]
async fn v3_all_stations_rejected_is_a_clear_error() {
    all_rejected(false).await;
}

#[tokio::test]
async fn v4_all_stations_rejected_is_a_clear_error() {
    all_rejected(true).await;
}

#[derive(Clone, Default)]
struct LogBuf(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn v3_rejected_station_keeps_its_checkpoint_warns_once_and_rejoins() {
    let logs = LogBuf::default();
    let sink = logs.clone();
    // Global: a thread-local subscriber loses events when parallel tests register the callsite.
    // `IA_GONE` is used by this test only.
    tracing_subscriber::fmt()
        .with_writer(move || sink.clone())
        .with_ansi(false)
        .init();
    let mock = spawn_mock(
        false,
        AfterReject::Error,
        &[&["IA_AAA"], &["IA_AAA"], &["IA_AAA", "IA_GONE"]],
    )
    .await;
    let stations = [("IA_AAA", 15), ("IA_GONE", 31)];
    let mut rs = connect(config(&mock, false, &stations)).await.unwrap();

    assert_eq!(next_station(&mut rs).await, "IA_AAA");
    assert_eq!(rs.progress_entry("IA_GONE").unwrap().sequence, Some(31));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    rs.save_state(&path, StateFileFormat::V2).unwrap();
    let (saved, _) = StateFile::load(&path).unwrap().unwrap();
    let bad = saved.entries.iter().find(|e| e.station_id == "IA_GONE");
    assert_eq!(bad.unwrap().sequence, Some(31));

    // Second connection rejects it again; the third one knows it and resumes from the checkpoint.
    assert_eq!(next_station(&mut rs).await, "IA_AAA");
    assert_eq!(next_station(&mut rs).await, "IA_AAA");
    assert_eq!(next_station(&mut rs).await, "IA_GONE");
    assert_eq!(
        mock.ended.lock().unwrap()[2],
        subs(&[("IA_AAA", "DATA 0003E9"), ("IA_GONE", "DATA 000020")])
    );

    let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let warnings = text
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("IA_GONE"))
        .count();
    assert_eq!(warnings, 1, "one warning per rejected station:\n{text}");
}
