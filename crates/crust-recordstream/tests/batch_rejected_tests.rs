//! SeedLink v3 BATCH negotiation: a rejected BATCH must fall back to acknowledged mode.

use std::time::Duration;

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_recordstream::{
    ProtocolPreference, RecordStream, RecordStreamConfig, SeedLinkEndpoint, StreamEndpoint,
};
use crust_slink_proto::{HelloResponse, StreamConfig, V3Frame, v3_wire_seq};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn build_ms2(net: &str, sta: &str, seq_tag: i32) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", "BHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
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

/// Minimal v3.1 mock: when `batch_accepted` the server stays silent after
/// STATION/SELECT/DATA (batch mode), otherwise it acknowledges every command.
async fn spawn_v3_mock(batch_accepted: bool) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let handle = tokio::spawn(async move {
        let Ok((mut tcp, _)) = listener.accept().await else {
            return;
        };
        let mut buf = Vec::new();
        let mut tmp = [0u8; 2048];
        loop {
            while let Some((line_bytes, _, consumed)) =
                crust_slink_proto::try_read_command_line(&buf)
            {
                let line = String::from_utf8_lossy(line_bytes).into_owned();
                buf.drain(..consumed);
                let verb = line.split_ascii_whitespace().next().unwrap_or("");
                match verb {
                    "HELLO" => {
                        let hello = HelloResponse {
                            software: "SeedLink v3.1 (batch mock)".into(),
                            organization: "Test".into(),
                            capabilities: vec!["SLPROTO:3.1".into(), "CAP".into()],
                        };
                        if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                            return;
                        }
                    }
                    "CAPABILITIES" => {
                        let _ = tcp.write_all(b"OK\r\n").await;
                    }
                    "BATCH" => {
                        let reply: &[u8] = if batch_accepted {
                            b"OK\r\n"
                        } else {
                            b"ERROR\r\n"
                        };
                        let _ = tcp.write_all(reply).await;
                    }
                    "STATION" | "SELECT" | "DATA" => {
                        if !batch_accepted {
                            let _ = tcp.write_all(b"OK\r\n").await;
                        }
                    }
                    "END" => {
                        for (sta, seq) in [("A", 1u64), ("B", 2u64)] {
                            let frame = V3Frame::Data {
                                seq: v3_wire_seq(seq),
                                payload: build_ms2("XX", sta, seq as i32),
                            }
                            .encode()
                            .unwrap();
                            if tcp.write_all(&frame).await.is_err() {
                                return;
                            }
                        }
                        return;
                    }
                    _ => {}
                }
            }
            match tcp.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
        }
    });

    (port, handle)
}

async fn connect_two_stations(port: u16) -> RecordStream {
    let mut ep = SeedLinkEndpoint::plaintext("127.0.0.1", port);
    ep.protocol = ProtocolPreference::PinV3;
    let stream = |sta: &str| StreamConfig {
        station_id: sta.into(),
        selectors: vec!["00_B_H_Z".into()],
        last_seq: None,
        last_timestamp: None,
    };
    let mut cfg = RecordStreamConfig::new(
        StreamEndpoint::SeedLink(ep),
        vec![stream("XX_A"), stream("XX_B")],
    );
    cfg.batch_mode = true;
    cfg.io_timeout = Duration::from_millis(500);
    cfg.backoff.initial = Duration::from_millis(20);
    RecordStream::connect(cfg).await.unwrap()
}

async fn collect_two(rs: &mut RecordStream) -> Vec<(String, u64)> {
    let mut got = Vec::new();
    for _ in 0..2 {
        let rec = tokio::time::timeout(Duration::from_secs(2), rs.next_record())
            .await
            .expect("record must arrive without hanging")
            .unwrap()
            .unwrap();
        got.push((rec.station_id, rec.envelope.sequence));
    }
    got
}

#[tokio::test]
async fn v3_rejected_batch_keeps_acknowledged_mode_and_delivers_records() {
    let (port, srv) = spawn_v3_mock(false).await;
    let mut rs = connect_two_stations(port).await;
    let got = collect_two(&mut rs).await;
    assert_eq!(got, vec![("XX_A".to_string(), 1), ("XX_B".to_string(), 2)]);
    srv.abort();
}

#[tokio::test]
async fn v3_accepted_batch_sends_no_acks_and_still_delivers_records() {
    let (port, srv) = spawn_v3_mock(true).await;
    let mut rs = connect_two_stations(port).await;
    let got = collect_two(&mut rs).await;
    assert_eq!(got, vec![("XX_A".to_string(), 1), ("XX_B".to_string(), 2)]);
    srv.abort();
}
