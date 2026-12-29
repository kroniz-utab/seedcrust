use std::time::Duration;

use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3};
use crust_recordstream::{
    RecordStream, RecordStreamConfig, SeedLinkEndpoint, StreamEndpoint, StreamOrigin,
};
use crust_slink_proto::StreamConfig;
use seedcrust::SeedcrustService;
use seedcrust::config::SeedcrustConfig;
use seedcrust::ringbuffer::RingBuffer;
use tempfile::TempDir;

fn build_ms2(net: &str, sta: &str, cha: &str, val: i32) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", cha).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, val as u8 % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[val, val + 1, val + 2]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

fn build_ms3(sid_str: &str, val: i32) -> Vec<u8> {
    let sid = SourceId::parse(sid_str).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, val as u8 % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    pack_v3(&opts, SampleSlice::I32(&[val, val + 10]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

#[test]
fn ringbuffer_wraparound_graceful_reload_and_crash_recovery() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("ring.bin");

    // 16 KiB total -> 12 KiB data capacity -> ~21 512B slots per revolution.
    let size_bytes = 16 * 1024;

    // 1. Write 45 mixed v2 + v3 records (multiple revolutions) and shut down gracefully.
    let last_seq_before_restart;
    let oldest_seq_before_restart;
    {
        let mut rb = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
        for i in 1..=45i32 {
            let rec = if i % 3 == 0 {
                build_ms3("FDSN:IU_ANMO_00_B_H_Z", i)
            } else {
                build_ms2("XX", "TEST", "BHZ", i)
            };
            rb.append(&rec).unwrap();
        }
        oldest_seq_before_restart = rb.oldest_seq().unwrap();
        last_seq_before_restart = rb.newest_seq().unwrap();
        assert_eq!(last_seq_before_restart, 45);
        assert!(
            oldest_seq_before_restart > 1,
            "expected wraparound eviction"
        );
        rb.graceful_shutdown().unwrap();
    }

    // Reopen after graceful shutdown: fast walk succeeds without full scan.
    {
        let mut rb = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
        assert!(!rb.recovered_from_scan());
        assert_eq!(rb.oldest_seq(), Some(oldest_seq_before_restart));
        assert_eq!(rb.newest_seq(), Some(45));
        assert_eq!(rb.next_seq(), 46);

        // Append more records and drop WITHOUT calling graceful_shutdown() to simulate SIGKILL crash.
        for i in 46..=55i32 {
            rb.append(&build_ms2("XX", "TEST", "BHZ", i)).unwrap();
        }
        flush(&mut rb);
    }

    // 2. Reopen after ungraceful crash: scan rebuilds sequence and station indices cleanly.
    let rb = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
    assert!(rb.recovered_from_scan());
    assert_eq!(rb.newest_seq(), Some(55));
    assert_eq!(rb.next_seq(), 56);
    let oldest = rb.oldest_seq().unwrap();
    let (pkts, next_c) = rb.read_from(oldest, 100).unwrap();
    assert_eq!(next_c, 56);
    let seqs: Vec<u64> = pkts.iter().map(|p| p.seq).collect();
    assert_eq!(seqs, (oldest..=55).collect::<Vec<u64>>());
    assert!(rb.station_stats().contains_key("XX_TEST"));
    assert!(rb.station_stats().contains_key("IU_ANMO"));
}

#[tokio::test]
async fn crash_recovered_ringbuffer_serves_fetch_and_time_without_loss() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let ring_path = dir.path().join("var/data/seedcrust/ring.bin");

    // Simulate an ungracefully terminated ringbuffer with 5 records.
    {
        let mut rb = RingBuffer::open_or_create(&ring_path, 64 * 1024).unwrap();
        for sec in 1..=5u8 {
            let sid = SourceId::from_nslc("XX", "CRASH", "00", "BHZ").unwrap();
            let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 12, 0, sec, 0).unwrap();
            let mut opts = PackOptions::new(sid, t, 100.0);
            opts.encoding = Encoding::Steim2;
            opts.record_len = 512;
            let rec = pack_v2(&opts, SampleSlice::I32(&[i32::from(sec)]))
                .unwrap()
                .0
                .pop()
                .unwrap();
            rb.append(&rec).unwrap();
        }
        // Drop without graceful_shutdown()
    }

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".to_string();
    cfg.server.port = 0;
    cfg.ringbuffer.path = ring_path.to_string_lossy().into_owned();
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();
    {
        let rb = svc.ring.read().unwrap();
        assert!(rb.recovered_from_scan());
        assert_eq!(rb.newest_seq(), Some(5));
    }

    // Dial-up FETCH over SeedLink v4 (ENDFETCH) recovers all 5 packets.
    let mut rs_fetch = RecordStream::connect({
        let mut c = RecordStreamConfig::new(
            StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext(
                "127.0.0.1",
                svc.tcp_addr.port(),
            )),
            vec![StreamConfig {
                station_id: "XX_CRASH".into(),
                selectors: vec![],
                last_seq: Some(crust_slink_proto::SL_ALL_DATA_SEQUENCE),
                last_timestamp: None,
            }],
        );
        c.dialup = true;
        c
    })
    .await
    .unwrap();

    let mut got_fetch = Vec::new();
    while let Some(rec) = rs_fetch.next_record().await.unwrap() {
        got_fetch.push(rec.envelope.sequence);
    }
    assert_eq!(got_fetch, vec![1, 2, 3, 4, 5]);

    // Time window query recovers only records 2..=4.
    let mut rs_time = RecordStream::connect({
        let mut c = RecordStreamConfig::new(
            StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext(
                "127.0.0.1",
                svc.tcp_addr.port(),
            )),
            vec![StreamConfig {
                station_id: "XX_CRASH".into(),
                selectors: vec![],
                last_seq: None,
                last_timestamp: None,
            }],
        );
        c.dialup = true;
        c.start_time = Some("2024-06-01T12:00:02Z".to_string());
        c.end_time = Some("2024-06-01T12:00:04Z".to_string());
        c
    })
    .await
    .unwrap();

    let mut got_time = Vec::new();
    while let Some(rec) = rs_time.next_record().await.unwrap() {
        got_time.push(rec.envelope.sequence);
    }
    assert_eq!(got_time, vec![2, 3, 4]);

    svc.shutdown().await;
}

#[tokio::test]
async fn shm_egress_never_blocks_and_overrun_gap_backfills_from_seedlink() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let shm_path = dir.path().join("var/run/seedcrust-waveforms.shm");

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".to_string();
    cfg.server.port = 0;
    cfg.ringbuffer.size_bytes = 64 * 1024;
    cfg.shm.enabled = true;
    cfg.shm.path = shm_path.to_string_lossy().into_owned();
    // Tiny 4-slot ring so stalled readers immediately trigger OverrunGap without blocking writer.
    cfg.shm.slot_count = 4;
    cfg.shm.slot_data_capacity = 4352;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();

    // Stalled SHM reader never reads; writer must not block.
    let _stalled_reader = crust_ipc::ShmRingReader::open(&shm_path).unwrap();

    // Ingest records 1..=2 and read them via RecordStream(shm:// + backfill).
    svc.pipeline
        .ingest_record(&build_ms3("FDSN:XX_SHM_00_B_H_Z", 1))
        .unwrap();
    svc.pipeline
        .ingest_record(&build_ms3("FDSN:XX_SHM_00_B_H_Z", 2))
        .unwrap();

    let mut rs = RecordStream::connect(RecordStreamConfig::new(
        StreamEndpoint::Shm {
            path: shm_path.clone(),
            backfill: Some(Box::new(SeedLinkEndpoint::plaintext(
                "127.0.0.1",
                svc.tcp_addr.port(),
            ))),
        },
        vec![StreamConfig {
            station_id: "XX_SHM".into(),
            selectors: vec!["00_B_H_Z".into()],
            last_seq: None,
            last_timestamp: None,
        }],
    ))
    .await
    .unwrap();

    assert_eq!(rs.active_origin(), StreamOrigin::Shm);
    let r1 = rs.next_record().await.unwrap().unwrap();
    let r2 = rs.next_record().await.unwrap().unwrap();
    assert_eq!((r1.envelope.sequence, r2.envelope.sequence), (1, 2));

    // Overrun the 4-slot SHM ring with records 3..=12.
    for i in 3..=12i32 {
        svc.pipeline
            .ingest_record(&build_ms3("FDSN:XX_SHM_00_B_H_Z", i))
            .unwrap();
    }

    let mut seqs = vec![1, 2];
    for _ in 3..=12 {
        let rec = tokio::time::timeout(Duration::from_secs(3), rs.next_record())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        seqs.push(rec.envelope.sequence);
    }
    assert_eq!(seqs, (1..=12).collect::<Vec<u64>>());
    assert!(rs.backfill_events() >= 1);

    svc.shutdown().await;
}

fn build_ms2_with_reclen_and_sec(
    net: &str,
    sta: &str,
    cha: &str,
    reclen: usize,
    sec: u8,
) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, "00", cha).unwrap();
    let t = NsTime::from_ymd_hms_ns(2024, 6, 1, 0, 0, sec % 60, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = reclen;
    pack_v2(&opts, SampleSlice::I32(&[i32::from(sec), 2, 3]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

#[test]
fn ringbuffer_post_wrap_incremental_stats_and_full_eviction() {
    use std::collections::BTreeMap;

    // 1. Evicting whole segments must remove fully evicted stations cleanly.
    {
        let dir = TempDir::new().unwrap();
        let ring_path = dir.path().join("evict_all");
        // A segment holds one 8192 B record; the budget holds two segments.
        let mut rb = RingBuffer::open_with_segment_bytes(&ring_path, 2 * 8232, 8232).unwrap();
        for i in 0..10u8 {
            rb.append(&build_ms2_with_reclen_and_sec("XX", "OLD", "BHZ", 512, i))
                .unwrap();
        }
        rb.append(&build_ms2_with_reclen_and_sec("XX", "PAD", "BHZ", 4096, 11))
            .unwrap();
        for sec in [12, 13] {
            rb.append(&build_ms2_with_reclen_and_sec(
                "XX", "BIG", "BHZ", 8192, sec,
            ))
            .unwrap();
        }

        assert_eq!(rb.len(), 2);
        assert!(
            !rb.station_stats().contains_key("XX_OLD"),
            "fully evicted station XX_OLD remained in station_stats"
        );
        assert!(
            !rb.station_stats().contains_key("XX_PAD"),
            "fully evicted station XX_PAD remained in station_stats"
        );
        assert_eq!(rb.station_stats()["XX_BIG"].begin_seq, 12);
        assert_eq!(rb.station_stats()["XX_BIG"].end_seq, 13);
    }

    // 2. Write >2.5x ringbuffer capacity across mixed stations/streams/timestamps and verify
    //    incremental stats match ground-truth read_from() at every checkpoint.
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("wrap_stats.bin");
    // 64 KiB total -> four 16 KiB segments (~29 x 512B slots each).
    let mut rb = RingBuffer::open_or_create(&ring_path, 64 * 1024).unwrap();

    for i in 1..=350i32 {
        let sec = ((i * 7) % 60) as u8;
        let rec = if i <= 20 {
            build_ms2_with_reclen_and_sec("XX", "EARLY", "BHZ", 512, sec)
        } else if i % 5 == 0 {
            build_ms3("FDSN:IU_ANMO_00_B_H_Z", i)
        } else if i % 2 == 0 {
            build_ms2_with_reclen_and_sec("GE", "APE", "BHN", 512, sec)
        } else {
            build_ms2_with_reclen_and_sec("GE", "APE", "BHZ", 512, sec)
        };
        rb.append(&rec).unwrap();

        if i % 25 == 0 || i == 350 {
            let oldest = rb.oldest_seq().unwrap();
            let (pkts, _) = rb.read_from(oldest, usize::MAX).unwrap();

            type StreamKey = (String, String, String, char);
            type StreamAgg = (NsTime, NsTime, u64, u64, u64);
            let mut expected_station_bounds: BTreeMap<String, (u64, u64)> = BTreeMap::new();
            let mut expected_stream_stats: BTreeMap<StreamKey, StreamAgg> = BTreeMap::new();

            for p in &pkts {
                expected_station_bounds
                    .entry(p.station_id.clone())
                    .and_modify(|(b, e)| {
                        *b = (*b).min(p.seq);
                        *e = (*e).max(p.seq);
                    })
                    .or_insert((p.seq, p.seq));
                let skey = (
                    p.station_id.clone(),
                    p.source_id.location().to_string(),
                    p.source_id.channel_code(),
                    p.data_type,
                );
                expected_stream_stats
                    .entry(skey)
                    .and_modify(|(bt, et, bs, es, cnt)| {
                        *bt = (*bt).min(p.start_time);
                        *et = (*et).max(p.end_time);
                        *bs = (*bs).min(p.seq);
                        *es = (*es).max(p.seq);
                        *cnt += 1;
                    })
                    .or_insert((p.start_time, p.end_time, p.seq, p.seq, 1));
            }

            let actual = rb.station_stats();
            assert_eq!(
                actual.len(),
                expected_station_bounds.len(),
                "station count mismatch at i={i}"
            );
            for (sta, (exp_b, exp_e)) in &expected_station_bounds {
                let st = actual.get(sta).unwrap_or_else(|| panic!("missing {sta}"));
                assert_eq!((st.begin_seq, st.end_seq), (*exp_b, *exp_e), "sta={sta}");
                for ((loc, cha, dt), stream) in &st.streams {
                    let &(ebt, eet, ebs, ees, ecnt) = expected_stream_stats
                        .get(&(sta.clone(), loc.clone(), cha.clone(), *dt))
                        .unwrap();
                    assert_eq!(stream.begin_time, ebt);
                    assert_eq!(stream.end_time, eet);
                    assert_eq!(stream.begin_seq, ebs);
                    assert_eq!(stream.end_seq, ees);
                    assert_eq!(stream.packet_count, ecnt);
                }
            }
        }
    }

    assert!(!rb.station_stats().contains_key("XX_EARLY"));
}

/// Name and content of every file in the ring directory.
fn ring_files(path: &std::path::Path) -> std::collections::BTreeMap<std::ffi::OsString, Vec<u8>> {
    std::fs::read_dir(path)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (e.file_name(), std::fs::read(e.path()).unwrap())
        })
        .collect()
}

/// What the flush task does on a tick; returns how many ranges it submitted.
fn flush(rb: &mut RingBuffer) -> usize {
    let writebacks = rb.take_writeback();
    let count = writebacks.len();
    for writeback in writebacks {
        writeback.flush().unwrap();
    }
    count
}

#[test]
fn flush_never_rewrites_ring_files() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("idle_flush");

    let mut rb = RingBuffer::open_or_create(&ring_path, 32 * 1024).unwrap();
    let initial = ring_files(&ring_path);
    assert_eq!(flush(&mut rb), 0);
    assert_eq!(ring_files(&ring_path), initial);

    for i in 1..=3 {
        rb.append(&build_ms2("XX", "IDLE", "BHZ", i)).unwrap();
    }
    let appended = ring_files(&ring_path);
    assert_eq!(flush(&mut rb), 1);
    for _ in 0..4 {
        assert_eq!(flush(&mut rb), 0);
    }
    assert_eq!(ring_files(&ring_path), appended);

    rb.graceful_shutdown().unwrap();
    drop(rb);

    let mut reopened = RingBuffer::open_or_create(&ring_path, 32 * 1024).unwrap();
    assert!(!reopened.recovered_from_scan());
    let clean = ring_files(&ring_path);
    assert_eq!(flush(&mut reopened), 0);
    assert_eq!(ring_files(&ring_path), clean);
}

#[test]
fn crash_recovery_after_periodic_flush_recovers_all_records() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("crash_periodic_flush.bin");
    // 16 KiB total -> 12 KiB data capacity -> forces multiple wrap-arounds.
    let size_bytes = 16 * 1024;

    {
        let mut rb = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
        for i in 1..=15 {
            rb.append(&build_ms2("XX", "CRSH", "BHZ", i)).unwrap();
        }
        rb.graceful_shutdown().unwrap();
    }

    // Reopen cleanly, append across wrap-around boundaries with periodic flushes, then drop without graceful_shutdown().
    {
        let mut rb = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
        assert!(!rb.recovered_from_scan());
        for i in 16..=45 {
            rb.append(&build_ms2("XX", "CRSH", "BHZ", i)).unwrap();
            if i % 7 == 0 {
                flush(&mut rb);
            }
        }
        flush(&mut rb);
        // Drop without graceful_shutdown() to simulate crash after periodic flushes.
    }

    let mut recovered = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
    assert!(recovered.recovered_from_scan());
    assert_eq!(recovered.newest_seq(), Some(45));
    assert_eq!(recovered.next_seq(), 46);
    let oldest = recovered.oldest_seq().unwrap();
    let (pkts, next_c) = recovered.read_from(oldest, 100).unwrap();
    assert_eq!(next_c, 46);
    let seqs: Vec<u64> = pkts.iter().map(|p| p.seq).collect();
    assert_eq!(seqs, (oldest..=45).collect::<Vec<u64>>());

    // Also verify clean->dirty transition crashes safely even before the first flush() tick.
    recovered.graceful_shutdown().unwrap();
    drop(recovered);

    {
        let mut rb = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
        assert!(!rb.recovered_from_scan());
        for i in 46..=48 {
            rb.append(&build_ms2("XX", "CRSH", "BHZ", i)).unwrap();
        }
        // Drop without calling flush() or graceful_shutdown().
    }

    let recovered2 = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
    assert!(recovered2.recovered_from_scan());
    assert_eq!(recovered2.newest_seq(), Some(48));
    assert_eq!(recovered2.next_seq(), 49);
}

#[test]
fn graceful_shutdown_marks_the_ring_clean() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("graceful_clean");

    {
        let mut rb = RingBuffer::open_or_create(&ring_path, 32 * 1024).unwrap();
        for i in 1..=5 {
            rb.append(&build_ms2("XX", "GRAC", "BHZ", i)).unwrap();
        }
        flush(&mut rb);
        let before = ring_files(&ring_path)["meta".as_ref() as &std::ffi::OsStr].clone();
        rb.graceful_shutdown().unwrap();
        assert_ne!(
            ring_files(&ring_path)["meta".as_ref() as &std::ffi::OsStr],
            before
        );
    }

    let reopened = RingBuffer::open_or_create(&ring_path, 32 * 1024).unwrap();
    assert!(!reopened.recovered_from_scan());
    assert_eq!(reopened.len(), 5);
    assert_eq!(reopened.newest_seq(), Some(5));
}

#[tokio::test]
async fn concurrent_ingest_record_latency_does_not_stall_during_periodic_flush() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();
    let ring_path = dir.path().join("var/data/seedcrust/ring.bin");

    let mut cfg = SeedcrustConfig::default();
    cfg.server.bind_addr = "127.0.0.1".into();
    cfg.server.port = 0;
    cfg.ringbuffer.path = ring_path.to_string_lossy().into_owned();
    let cfg_size = 2 * 1024 * 1024;
    cfg.ringbuffer.size_bytes = cfg_size;
    cfg.ringbuffer.flush_interval_ms = 100;
    cfg.shm.enabled = false;

    let svc = SeedcrustService::start(cfg, &root, None).await.unwrap();

    // 1. Verify idle periodic flush ticks do not touch the ring.
    let idle_start = ring_files(&ring_path);
    tokio::time::sleep(Duration::from_millis(260)).await;
    assert_eq!(
        ring_files(&ring_path),
        idle_start,
        "periodic background flush task rewrote ring files while idle"
    );

    // 2. Continuously ingest records across multiple periodic flush ticks and bound per-record latency.
    let rec = build_ms2("XX", "LAT", "BHZ", 1);
    let mut max_ingest = Duration::ZERO;
    for i in 0..350 {
        let t0 = std::time::Instant::now();
        svc.pipeline.ingest_record(&rec).unwrap();
        let elapsed = t0.elapsed();
        if elapsed > max_ingest {
            max_ingest = elapsed;
        }
        if i % 50 == 0 {
            tokio::time::sleep(Duration::from_millis(45)).await;
        }
    }

    assert!(
        max_ingest < Duration::from_millis(50),
        "ingest_record stalled during periodic flush: max_ingest={max_ingest:?}"
    );
    assert_eq!(svc.ring.read().unwrap().newest_seq(), Some(350));

    // The periodic task hands every appended byte to writeback.
    tokio::time::sleep(Duration::from_millis(260)).await;
    assert!(svc.ring.write().unwrap().take_writeback().is_empty());

    svc.shutdown().await;
    assert!(
        !RingBuffer::open_or_create(&ring_path, cfg_size)
            .unwrap()
            .recovered_from_scan(),
        "shutdown must mark the ring clean"
    );
}

#[test]
fn shm_path_resolves_to_crust_root_shm_dir_and_honors_overrides() {
    let dir = TempDir::new().unwrap();
    let custom_shm = dir.path().join("custom_tmpfs_shm");
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    let mut cfg = SeedcrustConfig::default();
    assert_eq!(
        cfg.shm_path(&root),
        root.shm_dir().join("seedcrust-waveforms.shm")
    );

    cfg.shm.path = "wave.shm".to_string();
    assert_eq!(cfg.shm_path(&root), root.shm_dir().join("wave.shm"));

    cfg.shm.path = "shm://logical.shm".to_string();
    assert_eq!(cfg.shm_path(&root), root.shm_dir().join("logical.shm"));

    cfg.shm.path = "var/run/explicit.shm".to_string();
    assert_eq!(
        cfg.shm_path(&root),
        root.path().join("var/run/explicit.shm")
    );

    cfg.shm.path = "shm:///abs/explicit.shm".to_string();
    assert_eq!(
        cfg.shm_path(&root),
        std::path::PathBuf::from("/abs/explicit.shm")
    );

    // Override via [ipc].shm_dir in etc/global.toml (thread-safe across parallel tests).
    std::fs::write(
        root.global_config_path(),
        format!("[ipc]\nshm_dir = \"{}\"\n", custom_shm.display()),
    )
    .unwrap();
    cfg.shm.path.clear();
    assert_eq!(
        cfg.shm_path(&root),
        custom_shm.join("seedcrust-waveforms.shm")
    );
    let ensured = cfg.ensure_shm_path(&root).unwrap();
    assert_eq!(ensured, custom_shm.join("seedcrust-waveforms.shm"));
    assert!(custom_shm.is_dir());
}

#[cfg(target_os = "linux")]
#[test]
fn shm_egress_in_ensure_shm_dir_causes_zero_disk_write_amplification() {
    let dir = TempDir::new().unwrap();
    let root = crust_config::CrustRoot::from_path(dir.path()).unwrap();
    crust_config::init_root(&root).unwrap();

    // A shared CRUSTCOMP_SHM_DIR holds other people's rings: this test stays out of it.
    if std::env::var_os("CRUSTCOMP_SHM_DIR").is_some_and(|v| !v.is_empty()) {
        return;
    }
    let cfg = SeedcrustConfig::default();
    let shm_path = cfg.ensure_shm_path(&root).unwrap();
    let shm_parent = shm_path.parent().unwrap().to_path_buf();

    // Only assert zero block write_bytes when the environment mounted /dev/shm tmpfs.
    if !shm_path.starts_with("/dev/shm") {
        let _ = std::fs::remove_file(&shm_path);
        let _ = std::fs::remove_dir(&shm_parent);
        return;
    }

    let read_write_bytes = || -> u64 {
        let raw = std::fs::read_to_string("/proc/thread-self/io")
            .or_else(|_| std::fs::read_to_string("/proc/self/io"))
            .expect("read thread io stats");
        raw.lines()
            .find_map(|l| l.strip_prefix("write_bytes:"))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .expect("write_bytes in io stats")
    };

    let io_before = read_write_bytes();
    let egress = seedcrust::shm::ShmEgress::create(&shm_path, 4096, 4352).unwrap();
    let raw = build_ms2("XX", "SHMIO", "BHZ", 1);
    let hdr = crust_mseed::parse_header(&raw).unwrap();
    for seq in 1..=8192u64 {
        let pkt = seedcrust::ringbuffer::RingPacket {
            seq,
            mseed_version: hdr.format_version,
            data_type: 'D',
            source_id: hdr.source_id.clone(),
            station_id: "XX_SHMIO".to_string(),
            start_time: hdr.start_time,
            end_time: hdr.end_time(),
            raw: raw.clone(),
        };
        egress.publish(&pkt);
    }
    let io_after = read_write_bytes();
    let disk_written = io_after.saturating_sub(io_before);
    let _ = std::fs::remove_file(&shm_path);
    let _ = std::fs::remove_dir(&shm_parent);

    assert!(
        disk_written < 64 * 1024,
        "expected < 64 KiB disk writes for 2 full wraps of tmpfs SHM, got {disk_written} bytes"
    );
}

#[test]
fn wrapped_ringbuffer_graceful_shutdown_recovers_cleanly() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("wrapped_clean");
    // 32 KiB budget; 120 x 552B slots (~64.7 KiB) evicts more than a budget's worth.
    let size_bytes = 32 * 1024;
    let total = 120usize;

    {
        let mut rb = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
        for i in 1..=total {
            rb.append(&build_ms2("XX", "WRAP", "BHZ", i as i32))
                .unwrap();
        }
        rb.graceful_shutdown().unwrap();
    }

    let reopened = RingBuffer::open_or_create(&ring_path, size_bytes).unwrap();
    assert!(!reopened.recovered_from_scan());
    assert_eq!(reopened.newest_seq(), Some(total as u64));
    let oldest = reopened.oldest_seq().unwrap();
    assert!(oldest > 1);
    let (pkts, next_c) = reopened.read_from(oldest, total).unwrap();
    assert_eq!(next_c, (total + 1) as u64);
    let seqs: Vec<u64> = pkts.iter().map(|p| p.seq).collect();
    assert_eq!(seqs, (oldest..=total as u64).collect::<Vec<u64>>());
}

#[test]
fn evicted_since_reports_only_real_station_loss() {
    let dir = TempDir::new().unwrap();
    let mut rb = RingBuffer::open_or_create(dir.path().join("ring.bin"), 16 * 1024).unwrap();
    for i in 1..=45i32 {
        rb.append(&build_ms2("XX", "TEST", "BHZ", i)).unwrap();
    }
    let oldest = rb.oldest_seq().unwrap();
    assert!(oldest > 1, "expected wraparound eviction");
    // A station that never had packets evicted is not loss, however old its resume seq.
    assert_eq!(rb.evicted_since("ZZ_QUIET", 1), None);
    // Resuming at or after the ring's oldest packet loses nothing.
    assert_eq!(rb.evicted_since("XX_TEST", oldest), None);
    // Resuming from seq 1 lost every evicted packet: oldest - 1 of them.
    assert_eq!(rb.evicted_since("XX_TEST", 1), Some(oldest - 1));
    assert_eq!(rb.evicted_since("XX_TEST", oldest - 1), Some(1));
}

#[test]
fn second_open_of_locked_ring_fails_fast() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("ring.bin");
    let a = RingBuffer::open_or_create(&ring_path, 64 * 1024).unwrap();
    let err = RingBuffer::open_or_create(&ring_path, 64 * 1024)
        .err()
        .expect("second open must fail")
        .to_string();
    assert!(err.contains("already locked"), "{err}");
    assert!(err.contains("ring.bin"), "{err}");
    drop(a);
    RingBuffer::open_or_create(&ring_path, 64 * 1024).unwrap();
}

#[test]
fn second_shm_egress_on_same_path_fails_without_replacing_file() {
    use std::os::unix::fs::MetadataExt;
    let dir = TempDir::new().unwrap();
    let shm_path = dir.path().join("w.shm");
    let a = seedcrust::shm::ShmEgress::create(&shm_path, 4, 4352).unwrap();
    let ino = std::fs::metadata(&shm_path).unwrap().ino();
    let err = seedcrust::shm::ShmEgress::create(&shm_path, 4, 4352)
        .err()
        .expect("second create must fail")
        .to_string();
    assert!(err.contains("already locked"), "{err}");
    assert_eq!(std::fs::metadata(&shm_path).unwrap().ino(), ino);
    drop(a);
    seedcrust::shm::ShmEgress::create(&shm_path, 4, 4352).unwrap();
}

// ---------------------------------------------------------------------------
// R2 characterization tests: the slot format and station stats must not change
// when the ring index or its storage layout changes.
// ---------------------------------------------------------------------------

/// Deterministic mixed v2/v3 append sequence (2 stations, 3 streams, two qualities).
fn r2_fixed_sequence() -> Vec<Vec<u8>> {
    let mut recs = Vec::new();
    for i in 1..=30i32 {
        recs.push(match i % 4 {
            0 => build_ms3("FDSN:IU_ANMO_00_B_H_Z", i),
            1 => build_ms2("XX", "FIX", "BHZ", i),
            2 => build_ms2("XX", "FIX", "HHN", i),
            _ => build_ms2("GE", "APE", "BHZ", i),
        });
    }
    recs
}

#[test]
fn slot_bytes_unchanged_from_the_single_file_ring() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("golden");
    {
        let mut rb = RingBuffer::open_with_segment_bytes(&ring_path, 64 * 1024, 4096).unwrap();
        for rec in r2_fixed_sequence() {
            rb.append(&rec).unwrap();
        }
        rb.graceful_shutdown().unwrap();
    }
    let segments: Vec<u8> = ring_files(&ring_path)
        .into_iter()
        .filter(|(name, _)| name.to_string_lossy().ends_with(".seg"))
        .flat_map(|(_, bytes)| bytes)
        .collect();
    assert_eq!(segments.len(), R2_GOLDEN_SLOT_BYTES);
    assert_eq!(
        crust_mseed::crc32c(&segments, 0),
        R2_GOLDEN_SLOT_CRC,
        "slot layout changed: it must be byte-identical to the single-file ring"
    );
}

#[test]
fn station_and_stream_stats_unchanged() {
    let dir = TempDir::new().unwrap();
    let ring_path = dir.path().join("stats_golden.bin");
    // A segment holds one cycle of the sequence (3 x 552 + 168 B), and the budget forces out
    // exactly the first one.
    let mut rb = RingBuffer::open_with_segment_bytes(&ring_path, 13_000, 1824).unwrap();
    for rec in r2_fixed_sequence() {
        rb.append(&rec).unwrap();
    }
    let mut summary = String::new();
    for (sta, st) in rb.station_stats() {
        summary.push_str(&format!(
            "{} net={} sta={} seq={}..{}\n",
            sta, st.network, st.station, st.begin_seq, st.end_seq
        ));
        for ((loc, cha, dt), s) in &st.streams {
            summary.push_str(&format!(
                "  {loc} {cha} {dt} v{} seq={}..{} n={} t={}..{}\n",
                s.mseed_version,
                s.begin_seq,
                s.end_seq,
                s.packet_count,
                s.begin_time.0,
                s.end_time.0
            ));
        }
    }
    for sta in ["XX_FIX", "GE_APE", "IU_ANMO"] {
        summary.push_str(&format!(
            "evicted[{sta}] from 1 = {:?}\n",
            rb.evicted_since(sta, 1)
        ));
    }
    assert_eq!(summary, R2_GOLDEN_STATS);
}

/// Golden values captured on phase4/heap-ring @ a487da1, before R2 compaction.
/// The slot region of the single-file ring for the same sequence, captured at b78ef25.
const R2_GOLDEN_SLOT_CRC: u32 = 3825597459;
const R2_GOLDEN_SLOT_BYTES: usize = 13872;
const R2_GOLDEN_STATS: &str = concat!(
    "GE_APE net=GE sta=APE seq=7..27\n",
    "  00 BHZ D v2 seq=7..27 n=6 t=1717200007000000000..1717200027020000000\n",
    "IU_ANMO net=IU sta=ANMO seq=8..28\n",
    "  00 BHZ D v3 seq=8..28 n=6 t=1717200008000000000..1717200028010000000\n",
    "XX_FIX net=XX sta=FIX seq=5..30\n",
    "  00 BHZ D v2 seq=5..29 n=7 t=1717200005000000000..1717200029020000000\n",
    "  00 HHN D v2 seq=6..30 n=7 t=1717200006000000000..1717200030020000000\n",
    "evicted[XX_FIX] from 1 = Some(2)\n",
    "evicted[GE_APE] from 1 = Some(1)\n",
    "evicted[IU_ANMO] from 1 = Some(1)\n",
);
