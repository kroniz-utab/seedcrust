use std::fs;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::{Duration, Instant};

use crust_config::{CrustRoot, ResolveRequest, init_root, resolve_config};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::PluginContext;
use crustarc::archive::{ArchiveLayout, ArchiveSet, ArchiveTarget, OverlapFilterConfig};
use crustarc::cli::{CliMode, parse_args};
use crustarc::config::ArchiverRunConfig;
use crustarc::logging::extract_logging_level;
use tempfile::TempDir;

const CHILD_ENV: &str = "CRUSTARC_ISSUE51_CHILD";

fn run_child_under_rlimit(test_name: &str, nofile_limit: libc::rlim_t) {
    let exe = std::env::current_exe().expect("locate current test executable");
    let mut cmd = Command::new(exe);
    cmd.args(["--exact", test_name, "--ignored", "--nocapture"])
        .env(CHILD_ENV, "1");
    // SAFETY: `pre_exec` runs async-signal-safe `libc::setrlimit` only before `exec`.
    unsafe {
        cmd.pre_exec(move || {
            let rlim = libc::rlimit {
                rlim_cur: nofile_limit,
                rlim_max: nofile_limit,
            };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &rlim) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let output = cmd.output().expect("spawn RLIMIT_NOFILE child test");
    assert!(
        output.status.success(),
        "child test `{test_name}` failed under RLIMIT_NOFILE={nofile_limit}:\nstatus: {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn build_ms2_at(net: &str, sta: &str, loc: &str, cha: &str, start: NsTime) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).unwrap();
    let mut opts = PackOptions::new(sid, start, 10.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(&[1, 2, 3, 4]))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

fn build_v2_log_message(net: &str, sta: &str, loc: &str, cha: &str) -> Vec<u8> {
    let mut rec = vec![0u8; 512];
    rec[0..6].copy_from_slice(b"000001");
    rec[6] = b'D';
    rec[7] = b' ';

    let mut sta_b = [b' '; 5];
    for (i, b) in sta.bytes().take(5).enumerate() {
        sta_b[i] = b;
    }
    let mut loc_b = [b' '; 2];
    for (i, b) in loc.bytes().take(2).enumerate() {
        loc_b[i] = b;
    }
    let mut cha_b = [b' '; 3];
    for (i, b) in cha.bytes().take(3).enumerate() {
        cha_b[i] = b;
    }
    let mut net_b = [b' '; 2];
    for (i, b) in net.bytes().take(2).enumerate() {
        net_b[i] = b;
    }

    rec[8..13].copy_from_slice(&sta_b);
    rec[13..15].copy_from_slice(&loc_b);
    rec[15..18].copy_from_slice(&cha_b);
    rec[18..20].copy_from_slice(&net_b);

    // 2026-332 23:59:50.0000
    rec[20..22].copy_from_slice(&2026u16.to_be_bytes());
    rec[22..24].copy_from_slice(&332u16.to_be_bytes());
    rec[24] = 23;
    rec[25] = 59;
    rec[26] = 50;
    rec[27] = 0;
    rec[28..30].copy_from_slice(&0u16.to_be_bytes());
    rec[30..32].copy_from_slice(&10u16.to_be_bytes()); // num_samples > 0
    rec[32..34].copy_from_slice(&0i16.to_be_bytes()); // samprate_fact == 0 -> Message
    rec[34..36].copy_from_slice(&1i16.to_be_bytes());
    rec[39] = 1;
    rec[44..46].copy_from_slice(&64u16.to_be_bytes());
    rec[46..48].copy_from_slice(&48u16.to_be_bytes());
    rec[48..50].copy_from_slice(&1000u16.to_be_bytes());
    rec[50..52].copy_from_slice(&0u16.to_be_bytes());
    rec[52] = 0;
    rec[53] = 1;
    rec[54] = 9;
    rec
}

#[test]
fn defaults_toml_resolves_root_keys_outside_logging_table() {
    let dir = TempDir::new().unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::write(
        root.plugin_defaults_path("crustarc"),
        include_str!("../defaults.toml"),
    )
    .unwrap();

    let resolved = resolve_config(&root, &ResolveRequest::new("crustarc")).unwrap();
    let root_tbl = resolved
        .as_value()
        .as_table()
        .expect("resolved config must be a table");

    for key in [
        "source",
        "shm_path",
        "seedlink_url",
        "state_file",
        "state_format",
        "state_interval",
        "sync_mode",
        "sync_interval_secs",
        "idle_flush_secs",
        "buffer_blocks",
        "idle_timeout_secs",
        "network_timeout_secs",
        "reconnect_delay_secs",
        "keepalive_secs",
        "dialup",
        "batch_mode",
        "selectors",
        "streams",
        "signature_mode",
        "archives",
        "logging",
    ] {
        assert!(
            root_tbl.contains_key(key),
            "expected top-level key `{key}` at root of defaults.toml, found keys: {:?}",
            root_tbl.keys().collect::<Vec<_>>()
        );
    }

    let logging_tbl = root_tbl
        .get("logging")
        .and_then(|v| v.as_table())
        .expect("[logging] table must exist");
    assert_eq!(
        logging_tbl.len(),
        1,
        "expected [logging] to contain only `level`, got: {:?}",
        logging_tbl.keys().collect::<Vec<_>>()
    );
    assert!(logging_tbl.contains_key("level"));
    assert!(logging_tbl.get("source").is_none());
}

#[test]
fn plugin_config_parses_max_open_files_and_rejects_zero() {
    let dir = TempDir::new().unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::write(
        root.plugin_defaults_path("crustarc"),
        include_str!("../defaults.toml"),
    )
    .unwrap();

    let ctx_default = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    assert_eq!(
        extract_logging_level(ctx_default.config()).as_deref(),
        Some("info")
    );
    let cfg_default = ArchiverRunConfig::from_plugin_context(&ctx_default).unwrap();
    assert_eq!(cfg_default.max_open_files, None);

    fs::write(
        root.plugin_override_path("crustarc"),
        "max_open_files = 512\n",
    )
    .unwrap();
    let ctx_override = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg_override = ArchiverRunConfig::from_plugin_context(&ctx_override).unwrap();
    assert_eq!(cfg_override.max_open_files, Some(512));

    fs::write(
        root.plugin_override_path("crustarc"),
        "max_open_files = 0\n",
    )
    .unwrap();
    let ctx_zero = PluginContext::load_with_root(root, "crustarc").unwrap();
    assert!(ArchiverRunConfig::from_plugin_context(&ctx_zero).is_err());
}

#[test]
fn standalone_cli_parses_max_open_files_and_rejects_invalid_values() {
    let CliMode::Standalone(cli_cfg) =
        parse_args(["crustarc", "--max-open-files", "256", "127.0.0.1:18000"]).unwrap()
    else {
        panic!("expected standalone CLI mode");
    };
    assert_eq!(cli_cfg.max_open_files, Some(256));

    assert!(parse_args(["crustarc", "--max-open-files", "0", "127.0.0.1:18000"]).is_err());
    assert!(
        parse_args([
            "crustarc",
            "--max-open-files",
            "notanumber",
            "127.0.0.1:18000"
        ])
        .is_err()
    );
}

#[test]
fn archive_set_enforces_explicit_max_open_files_and_syncs_evicted_dirty_fds() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let mut archives = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        4,
        300,
        OverlapFilterConfig::default(),
    )
    .with_max_open_files(Some(3));
    assert_eq!(archives.max_open_files(), 3);

    let t0 = Instant::now();
    let ts = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 1, 0).unwrap();
    for i in 0..6usize {
        let sta = format!("STA{i}");
        let rec = build_ms2_at("XX", &sta, "00", "BHZ", ts);
        assert!(
            archives
                .archive_record_at(&rec, t0 + Duration::from_secs(i as u64))
                .unwrap()
        );
        assert!(
            archives.open_stream_count() <= 3,
            "open_stream_count exceeded explicit max_open_files=3"
        );
    }

    for i in 0..3usize {
        let p = sds_dir.join(format!("2026/XX/STA{i}/BHZ.D/XX.STA{i}.00.BHZ.D.2026.333"));
        assert_eq!(
            fs::metadata(&p).unwrap().len(),
            512,
            "expected oldest evicted STA{i} flushed to disk before shutdown"
        );
    }
    for i in 3..6usize {
        let p = sds_dir.join(format!("2026/XX/STA{i}/BHZ.D/XX.STA{i}.00.BHZ.D.2026.333"));
        assert_eq!(
            fs::metadata(&p).unwrap().len(),
            0,
            "expected active STA{i} buffered in RAM before shutdown"
        );
    }
    assert!(
        archives.total_sync_calls() >= 3,
        "expected evicted dirty FDs to call sync_data() before closing"
    );

    archives.shutdown().unwrap();

    for i in 0..6usize {
        let p = sds_dir.join(format!("2026/XX/STA{i}/BHZ.D/XX.STA{i}.00.BHZ.D.2026.333"));
        assert_eq!(fs::metadata(&p).unwrap().len(), 512);
    }
}

#[test]
fn archive_set_evicts_prior_day_handles_before_newer_day_and_handles_future_timestamps() {
    // Sub-case A: prior-day handles with newer mod_time are evicted before active-day handles.
    {
        let dir = TempDir::new().unwrap();
        let sds_dir = dir.path().join("sds");
        let mut archives = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            4,
            300,
            OverlapFilterConfig::default(),
        )
        .with_max_open_files(Some(4));

        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t2 = t0 + Duration::from_secs(2);
        let t3 = t0 + Duration::from_secs(3);
        let d332_a = NsTime::from_yday_hms_ns(2026, 332, 23, 59, 50, 0).unwrap();
        let d332_b = NsTime::from_yday_hms_ns(2026, 332, 23, 59, 55, 0).unwrap();
        let d333_a = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 1, 0).unwrap();
        let d333_b = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 2, 0).unwrap();

        for s in ["S0", "S1"] {
            assert!(
                archives
                    .archive_record_at(&build_ms2_at("XX", s, "00", "BHZ", d332_a), t0)
                    .unwrap()
            );
        }
        for s in ["S2", "S3"] {
            assert!(
                archives
                    .archive_record_at(&build_ms2_at("XX", s, "00", "BHZ", d333_a), t1)
                    .unwrap()
            );
        }
        // Touch S0/S1 on 2026.332 at t2 so their mod_time is NEWER than S2/S3 (t1).
        for s in ["S0", "S1"] {
            assert!(
                archives
                    .archive_record_at(&build_ms2_at("XX", s, "00", "BHZ", d332_b), t2)
                    .unwrap()
            );
        }
        // Opening S4/S5 on 2026.333 at t3 must evict prior-day S0/S1 rather than active-day S2/S3.
        for s in ["S4", "S5"] {
            assert!(
                archives
                    .archive_record_at(&build_ms2_at("XX", s, "00", "BHZ", d333_b), t3)
                    .unwrap()
            );
        }

        assert_eq!(archives.open_stream_count(), 4);
        for s in ["S0", "S1"] {
            let p = sds_dir.join(format!("2026/XX/{s}/BHZ.D/XX.{s}.00.BHZ.D.2026.332"));
            assert_eq!(
                fs::metadata(&p).unwrap().len(),
                1024,
                "expected prior-day {s}.332 to be evicted and flushed"
            );
        }
        for s in ["S2", "S3"] {
            let p = sds_dir.join(format!("2026/XX/{s}/BHZ.D/XX.{s}.00.BHZ.D.2026.333"));
            assert_eq!(
                fs::metadata(&p).unwrap().len(),
                0,
                "expected active-day {s}.333 to stay open and buffered in RAM"
            );
        }

        archives.shutdown().unwrap();

        for s in ["S0", "S1"] {
            let p = sds_dir.join(format!("2026/XX/{s}/BHZ.D/XX.{s}.00.BHZ.D.2026.332"));
            assert_eq!(fs::metadata(&p).unwrap().len(), 1024);
        }
        for s in ["S2", "S3", "S4", "S5"] {
            let p = sds_dir.join(format!("2026/XX/{s}/BHZ.D/XX.{s}.00.BHZ.D.2026.333"));
            assert_eq!(fs::metadata(&p).unwrap().len(), 512);
        }
    }

    // Sub-case B: rogue future timestamp does not pin FD or poison subsequent rollover eviction.
    {
        let dir = TempDir::new().unwrap();
        let sds_dir = dir.path().join("sds");
        let mut archives = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            4,
            300,
            OverlapFilterConfig::default(),
        )
        .with_max_open_files(Some(3));

        let t0 = Instant::now();
        let future_ts = NsTime::from_yday_hms_ns(2099, 1, 0, 0, 0, 0).unwrap();
        let d333 = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 1, 0).unwrap();
        let d334 = NsTime::from_yday_hms_ns(2026, 334, 0, 0, 1, 0).unwrap();

        assert!(
            archives
                .archive_record_at(&build_ms2_at("XX", "ROGUE", "00", "BHZ", future_ts), t0)
                .unwrap()
        );
        for (i, s) in ["S1", "S2", "S3"].iter().enumerate() {
            assert!(
                archives
                    .archive_record_at(
                        &build_ms2_at("XX", s, "00", "BHZ", d333),
                        t0 + Duration::from_secs((i + 1) as u64),
                    )
                    .unwrap()
            );
        }

        let rogue_path = sds_dir.join("2099/XX/ROGUE/BHZ.D/XX.ROGUE.00.BHZ.D.2099.001");
        assert_eq!(
            fs::metadata(&rogue_path).unwrap().len(),
            512,
            "expected oldest LRU ROGUE future-dated handle to be evicted and flushed"
        );
        assert_eq!(archives.open_stream_count(), 3);

        for (i, s) in ["S1", "S2", "S3"].iter().enumerate() {
            assert!(
                archives
                    .archive_record_at(
                        &build_ms2_at("XX", s, "00", "BHZ", d334),
                        t0 + Duration::from_secs((i + 4) as u64),
                    )
                    .unwrap()
            );
        }
        for s in ["S1", "S2", "S3"] {
            let p333 = sds_dir.join(format!("2026/XX/{s}/BHZ.D/XX.{s}.00.BHZ.D.2026.333"));
            assert_eq!(
                fs::metadata(&p333).unwrap().len(),
                512,
                "expected 2026.333 {s} to be evicted and flushed when 2026.334 arrived"
            );
        }
        assert_eq!(archives.open_stream_count(), 3);
        archives.shutdown().unwrap();
    }
}

#[test]
fn archive_set_preserves_control_socket_headroom_across_utc_rollover_under_rlimit_nofile() {
    run_child_under_rlimit("child_utc_day_rollover_under_rlimit_nofile", 96);
}

#[test]
#[ignore]
fn child_utc_day_rollover_under_rlimit_nofile() {
    assert!(
        std::env::var_os(CHILD_ENV).is_some(),
        "must be spawned by parent test with RLIMIT_NOFILE=96"
    );

    let sock_dir = TempDir::new_in("/tmp").unwrap();
    let sock_path = sock_dir.path().join("control.sock");
    let listener = UnixListener::bind(&sock_path).expect("bind UnixListener control socket");

    let clamped = ArchiveSet::new(vec![], 4, 300, OverlapFilterConfig::default())
        .with_max_open_files(Some(500));
    assert_eq!(
        clamped.max_open_files(),
        72,
        "explicit max_open_files=500 must clamp to 72 under RLIMIT_NOFILE=96"
    );

    let archive_dir = TempDir::new().unwrap();
    let sds_dir = archive_dir.path().join("sds");
    let mut archives = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        4,
        300,
        OverlapFilterConfig::default(),
    );
    assert_eq!(archives.max_open_files(), 72);

    let day1 = NsTime::from_yday_hms_ns(2026, 332, 23, 59, 50, 0).unwrap();
    let day2 = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 1, 0).unwrap();

    for i in 0..50usize {
        let sta = format!("S{i:03}");
        let rec = build_ms2_at("XX", &sta, "00", "BHZ", day1);
        assert!(archives.archive_record(&rec).unwrap());
        let client = UnixStream::connect(&sock_path).expect("control socket connect");
        let (srv, _) = listener.accept().expect("control socket accept");
        drop(srv);
        drop(client);
        let open = archives.open_stream_count();
        assert!(
            open <= 72,
            "archive FDs ({open}) exceeded proactive budget 72 (RLIMIT_NOFILE=96 - headroom 24)"
        );
    }

    for i in 0..50usize {
        let sta = format!("S{i:03}");
        let rec = build_ms2_at("XX", &sta, "00", "BHZ", day2);
        assert!(archives.archive_record(&rec).unwrap());
        let client = UnixStream::connect(&sock_path).expect("control socket connect");
        let (srv, _) = listener.accept().expect("control socket accept");
        drop(srv);
        drop(client);
        let open = archives.open_stream_count();
        assert!(
            open <= 72,
            "archive FDs ({open}) exceeded proactive budget 72 (RLIMIT_NOFILE=96 - headroom 24)"
        );
    }

    let open_after_rollover = archives.open_stream_count();
    assert!(
        open_after_rollover >= 50,
        "expected active day-2 handles (>= 50) preserved without mass-eviction, got {open_after_rollover}"
    );

    archives.shutdown().unwrap();

    for i in 0..50usize {
        let sta = format!("S{i:03}");
        let p1 = sds_dir.join(format!("2026/XX/{sta}/BHZ.D/XX.{sta}.00.BHZ.D.2026.332"));
        let p2 = sds_dir.join(format!("2026/XX/{sta}/BHZ.D/XX.{sta}.00.BHZ.D.2026.333"));
        assert_eq!(fs::metadata(&p1).unwrap().len(), 512);
        assert_eq!(fs::metadata(&p2).unwrap().len(), 512);
    }
}

#[test]
fn archive_set_reactive_emfile_evicts_idle_then_oldest_lru_at_zero_second_age() {
    let ts = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 0, 0).unwrap();
    let r1 = build_ms2_at("XX", "STA1", "00", "BHZ", ts);
    let r2 = build_ms2_at("XX", "STA2", "00", "BHZ", ts);
    let r3 = build_ms2_at("XX", "STA3", "00", "BHZ", ts);

    // Sub-case A: idle_timeout_secs = 1; STA1 has age_secs == 1, STA2 has age_secs == 0.
    // Timeout halving must step 1 -> 0 to evict ONLY STA1 and preserve active STA2.
    {
        let dir = TempDir::new().unwrap();
        let sds_dir = dir.path().join("sds");
        let mut archives = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            4,
            1,
            OverlapFilterConfig::default(),
        )
        .with_simulated_fd_limit(2);

        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        assert!(archives.archive_record_at(&r1, t0).unwrap());
        assert!(archives.archive_record_at(&r2, t1).unwrap());
        assert!(archives.archive_record_at(&r3, t1).unwrap());

        assert_eq!(archives.open_stream_count(), 2);
        assert!(archives.total_sync_calls() >= 1);
        let p1 = sds_dir.join("2026/XX/STA1/BHZ.D/XX.STA1.00.BHZ.D.2026.333");
        let p2 = sds_dir.join("2026/XX/STA2/BHZ.D/XX.STA2.00.BHZ.D.2026.333");
        assert_eq!(fs::metadata(&p1).unwrap().len(), 512);
        assert_eq!(fs::metadata(&p2).unwrap().len(), 0);
        archives.shutdown().unwrap();
        assert_eq!(fs::metadata(&p2).unwrap().len(), 512);
    }

    // Sub-case B: idle_timeout_secs = 300; all handles have age_secs == 0.
    // Targeted LRU fallback must evict ONLY oldest STA1, preserving STA2.
    {
        let dir = TempDir::new().unwrap();
        let sds_dir = dir.path().join("sds");
        let mut archives = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            4,
            300,
            OverlapFilterConfig::default(),
        )
        .with_simulated_fd_limit(2);

        let t0 = Instant::now();
        assert!(archives.archive_record_at(&r1, t0).unwrap());
        assert!(archives.archive_record_at(&r2, t0).unwrap());
        assert!(archives.archive_record_at(&r3, t0).unwrap());

        assert_eq!(archives.open_stream_count(), 2);
        assert!(archives.total_sync_calls() >= 1);
        let p1 = sds_dir.join("2026/XX/STA1/BHZ.D/XX.STA1.00.BHZ.D.2026.333");
        let p2 = sds_dir.join("2026/XX/STA2/BHZ.D/XX.STA2.00.BHZ.D.2026.333");
        assert_eq!(fs::metadata(&p1).unwrap().len(), 512);
        assert_eq!(fs::metadata(&p2).unwrap().len(), 0);
        archives.shutdown().unwrap();
        assert_eq!(fs::metadata(&p2).unwrap().len(), 512);
    }

    // Sub-case C: idle_timeout_secs = 0; all handles have age_secs == 0.
    // Must not loop infinitely and must evict ONLY oldest STA1, preserving STA2.
    {
        let dir = TempDir::new().unwrap();
        let sds_dir = dir.path().join("sds");
        let mut archives = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            4,
            0,
            OverlapFilterConfig::default(),
        )
        .with_simulated_fd_limit(2);

        let t0 = Instant::now();
        assert!(archives.archive_record_at(&r1, t0).unwrap());
        assert!(archives.archive_record_at(&r2, t0).unwrap());
        assert!(archives.archive_record_at(&r3, t0).unwrap());

        assert_eq!(archives.open_stream_count(), 2);
        assert!(archives.total_sync_calls() >= 1);
        let p1 = sds_dir.join("2026/XX/STA1/BHZ.D/XX.STA1.00.BHZ.D.2026.333");
        let p2 = sds_dir.join("2026/XX/STA2/BHZ.D/XX.STA2.00.BHZ.D.2026.333");
        assert_eq!(fs::metadata(&p1).unwrap().len(), 512);
        assert_eq!(fs::metadata(&p2).unwrap().len(), 0);
        archives.shutdown().unwrap();
        assert_eq!(fs::metadata(&p2).unwrap().len(), 512);
    }
}

#[test]
fn archive_set_reactive_emfile_evicts_across_sibling_targets() {
    let dir = TempDir::new().unwrap();
    let bud_dir = dir.path().join("bud");
    let sds_dir = dir.path().join("sds");
    let mut archives = ArchiveSet::new(
        vec![
            ArchiveTarget {
                layout: ArchiveLayout::Bud,
                path: bud_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
            ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
        ],
        4,
        300,
        OverlapFilterConfig::default(),
    )
    .with_simulated_fd_limit(4);

    let t0 = Instant::now();
    for i in 0..4usize {
        let sta = format!("M{i:03}");
        let msg = build_v2_log_message("XX", &sta, "00", "LOG");
        assert!(archives.archive_record_at(&msg, t0).unwrap());
    }
    assert_eq!(archives.streams()[0].open_stream_count(), 0);
    assert_eq!(archives.streams()[1].open_stream_count(), 4);

    // Data record opens Target 0 (BUD) first when simulated_fd_limit=4 is full on Target 1 (SDS).
    let ts = NsTime::from_yday_hms_ns(2026, 333, 0, 1, 0, 0).unwrap();
    let d0 = build_ms2_at("XX", "D000", "00", "BHZ", ts);
    assert!(archives.archive_record_at(&d0, t0).unwrap());

    assert!(archives.open_stream_count() <= 4);
    assert!(archives.total_sync_calls() >= 1);

    archives.shutdown().unwrap();

    for i in 0..4usize {
        let sta = format!("M{i:03}");
        let p = sds_dir.join(format!("2026/XX/{sta}/LOG.L/XX.{sta}.00.LOG.L.2026.332"));
        assert_eq!(fs::metadata(&p).unwrap().len(), 512);
    }
    assert_eq!(
        fs::metadata(bud_dir.join("XX/D000/D000.XX.00.BHZ.2026.333"))
            .unwrap()
            .len(),
        512
    );
    assert_eq!(
        fs::metadata(sds_dir.join("2026/XX/D000/BHZ.D/XX.D000.00.BHZ.D.2026.333"))
            .unwrap()
            .len(),
        512
    );
}

#[test]
fn archive_set_real_os_emfile_evicts_sibling_targets_and_creates_nested_dirs() {
    run_child_under_rlimit("child_real_os_emfile_cross_sibling_and_dir_creation", 64);
}

#[test]
#[ignore]
fn child_real_os_emfile_cross_sibling_and_dir_creation() {
    assert!(
        std::env::var_os(CHILD_ENV).is_some(),
        "must be spawned by parent test with RLIMIT_NOFILE=64"
    );

    let dir = TempDir::new().unwrap();
    let bud_dir = dir.path().join("bud");
    let sds_dir = dir.path().join("sds");
    let mut archives = ArchiveSet::new(
        vec![
            ArchiveTarget {
                layout: ArchiveLayout::Bud,
                path: bud_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
            ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
        ],
        4,
        300,
        OverlapFilterConfig::default(),
    );

    let t0 = Instant::now();
    for i in 0..20usize {
        let sta = format!("M{i:03}");
        let msg = build_v2_log_message("XX", &sta, "00", "LOG");
        assert!(archives.archive_record_at(&msg, t0).unwrap());
    }
    assert_eq!(archives.streams()[0].open_stream_count(), 0);
    assert_eq!(archives.streams()[1].open_stream_count(), 20);

    let ts = NsTime::from_yday_hms_ns(2026, 333, 0, 1, 0, 0).unwrap();
    let data_recs: Vec<Vec<u8>> = (0..5usize)
        .map(|i| build_ms2_at("XX", &format!("D{i:03}"), "00", "BHZ", ts))
        .collect();

    // Exhaust every remaining OS FD so 0 spare OS FDs remain while Target 0 (BUD) holds 0 FDs.
    let mut filler = Vec::new();
    while let Ok(f) = fs::File::open("/dev/null") {
        filler.push(f);
    }

    for rec in &data_recs {
        assert!(archives.archive_record_at(rec, t0).unwrap());
    }

    drop(filler);
    archives.shutdown().unwrap();

    for i in 0..20usize {
        let sta = format!("M{i:03}");
        let p = sds_dir.join(format!("2026/XX/{sta}/LOG.L/XX.{sta}.00.LOG.L.2026.332"));
        assert_eq!(fs::metadata(&p).unwrap().len(), 512);
    }
    for i in 0..5usize {
        let sta = format!("D{i:03}");
        assert_eq!(
            fs::metadata(bud_dir.join(format!("XX/{sta}/{sta}.XX.00.BHZ.2026.333")))
                .unwrap()
                .len(),
            512
        );
        assert_eq!(
            fs::metadata(sds_dir.join(format!("2026/XX/{sta}/BHZ.D/XX.{sta}.00.BHZ.D.2026.333")))
                .unwrap()
                .len(),
            512
        );
    }
}

#[test]
fn archive_set_overlap_filter_reuses_open_fd_under_single_free_fd() {
    run_child_under_rlimit("child_overlap_filter_reuses_fd_under_rlimit_nofile", 64);
}

#[test]
#[ignore]
fn child_overlap_filter_reuses_fd_under_rlimit_nofile() {
    assert!(
        std::env::var_os(CHILD_ENV).is_some(),
        "must be spawned by parent test with RLIMIT_NOFILE=64"
    );

    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let mut archives = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        }],
        4,
        1,
        OverlapFilterConfig {
            initial_overlap_secs: Some(2),
            continuous_overlap_secs: None,
        },
    );

    let t0 = Instant::now();
    let ts_init = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 20, 0).unwrap();
    let ts_overlap = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 10, 0).unwrap();
    let ts_next = NsTime::from_yday_hms_ns(2026, 333, 0, 0, 30, 0).unwrap();
    let r_init = build_ms2_at("XX", "STA1", "00", "BHZ", ts_init);
    let r_overlap = build_ms2_at("XX", "STA1", "00", "BHZ", ts_overlap);
    let r_next = build_ms2_at("XX", "STA1", "00", "BHZ", ts_next);

    assert!(archives.archive_record_at(&r_init, t0).unwrap());
    assert_eq!(
        archives.close_idle_at(t0 + Duration::from_secs(5)).unwrap(),
        1
    );
    assert_eq!(archives.open_stream_count(), 0);

    let sds_file = sds_dir.join("2026/XX/STA1/BHZ.D/XX.STA1.00.BHZ.D.2026.333");
    assert_eq!(fs::metadata(&sds_file).unwrap().len(), 512);

    // Fill all OS FDs, then free exactly 1 FD so reopening STA1 with -Fi cannot open a second FD.
    let mut filler = Vec::new();
    while let Ok(f) = fs::File::open("/dev/null") {
        filler.push(f);
    }
    assert!(filler.pop().is_some(), "expected at least one spare FD");

    assert!(
        !archives
            .archive_record_at(&r_overlap, t0 + Duration::from_secs(6))
            .unwrap(),
        "expected overlapping record to be suppressed by -Fi without EMFILE"
    );
    assert!(
        archives
            .archive_record_at(&r_next, t0 + Duration::from_secs(7))
            .unwrap()
    );

    drop(filler);
    archives.shutdown().unwrap();
    assert_eq!(fs::metadata(&sds_file).unwrap().len(), 1024);
}
