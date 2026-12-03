use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use crust_mseed::{
    Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3, parse_header,
};
use crustarc::archive::{
    ArchiveDataStream, ArchiveLayout, ArchiveSet, ArchiveTarget, OverlapFilterConfig, PacketType,
    classify_record, expand_layout_template, glob_existing_file, render_path_template,
};
use crustarc::cli::{CliMode, parse_args};
use crustarc::config::{
    SignatureMode, parse_slarchive_host_port, parse_stream_list_file, parse_stream_list_str,
};
use crustarc::error::CrustArcError;
use tempfile::TempDir;

fn build_ms2_at(
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    start: NsTime,
    samples: &[i32],
) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).unwrap();
    let mut opts = PackOptions::new(sid, start, 10.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    pack_v2(&opts, SampleSlice::I32(samples))
        .unwrap()
        .0
        .pop()
        .unwrap()
}

/// Build a synthetic 512-byte BE miniSEED v2 record with a specific marker blockette (200/300/500/2000)
/// or samprate=0 log/end-of-detection signature, matching `libslink`'s `sl_packettype`.
fn build_synthetic_v2_marker(
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    blkt_type: Option<u16>,
    samprate_fact: i16,
    num_samples: u16,
) -> Vec<u8> {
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

    // 2024-032 12:34:56.7890
    rec[20..22].copy_from_slice(&2024u16.to_be_bytes());
    rec[22..24].copy_from_slice(&32u16.to_be_bytes());
    rec[24] = 12;
    rec[25] = 34;
    rec[26] = 56;
    rec[27] = 0;
    rec[28..30].copy_from_slice(&7890u16.to_be_bytes());
    rec[30..32].copy_from_slice(&num_samples.to_be_bytes());
    rec[32..34].copy_from_slice(&samprate_fact.to_be_bytes());
    rec[34..36].copy_from_slice(&1i16.to_be_bytes());

    if let Some(bt) = blkt_type {
        rec[39] = 2; // 2 blockettes: marker + B1000
        rec[44..46].copy_from_slice(&128u16.to_be_bytes());
        rec[46..48].copy_from_slice(&48u16.to_be_bytes());

        // Marker blockette at 48, next at 88
        rec[48..50].copy_from_slice(&bt.to_be_bytes());
        rec[50..52].copy_from_slice(&88u16.to_be_bytes());
        if bt == 2000 {
            rec[52..54].copy_from_slice(&16u16.to_be_bytes()); // total_len
            rec[54..56].copy_from_slice(&15u16.to_be_bytes()); // data_offset
        }

        // B1000 at 88
        rec[88..90].copy_from_slice(&1000u16.to_be_bytes());
        rec[90..92].copy_from_slice(&0u16.to_be_bytes());
        rec[92] = 0; // Text/ASCII
        rec[93] = 1; // BE
        rec[94] = 9; // 512 bytes
    } else {
        rec[39] = 1;
        rec[44..46].copy_from_slice(&64u16.to_be_bytes());
        rec[46..48].copy_from_slice(&48u16.to_be_bytes());
        rec[48..50].copy_from_slice(&1000u16.to_be_bytes());
        rec[50..52].copy_from_slice(&0u16.to_be_bytes());
        rec[52] = 0;
        rec[53] = 1;
        rec[54] = 9;
    }

    rec
}

#[test]
fn differential_sds_bud_dlog_and_custom_layouts_match_slarchive() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let bud_dir = dir.path().join("bud");
    let dlog_dir = dir.path().join("dlog");
    let custom_tmpl = format!(
        "{}/%Y/%y/%j/%n_%s_%l_%c_%t_%H%M%S_%F.mseed",
        dir.path().join("custom").display()
    );

    let targets = vec![
        ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        },
        ArchiveTarget {
            layout: ArchiveLayout::Bud,
            path: bud_dir.to_string_lossy().into_owned(),
            retention_days: None,
        },
        ArchiveTarget {
            layout: ArchiveLayout::Dlog,
            path: dlog_dir.to_string_lossy().into_owned(),
            retention_days: None,
        },
        ArchiveTarget {
            layout: ArchiveLayout::Custom,
            path: custom_tmpl,
            retention_days: None,
        },
    ];

    let mut set = ArchiveSet::new(targets, 0, 300, OverlapFilterConfig::default());

    let t1 = NsTime::from_yday_hms_ns(2024, 32, 12, 34, 56, 789_000_000).unwrap();
    let data_rec = build_ms2_at("XX", "TEST", "00", "BHZ", t1, &[10, 20, 30, 40]);
    let data_noloc = build_ms2_at("IU", "ANMO", "", "LHZ", t1, &[1, 2]);
    let det_rec = build_synthetic_v2_marker("XX", "TEST", "00", "BHZ", Some(200), 10, 0);
    let cal_rec = build_synthetic_v2_marker("XX", "TEST", "00", "BHZ", Some(300), 10, 0);
    let tim_rec = build_synthetic_v2_marker("XX", "TEST", "00", "BHZ", Some(500), 10, 0);
    let msg_rec = build_synthetic_v2_marker("XX", "TEST", "00", "LOG", None, 0, 12);
    let blk_rec = build_synthetic_v2_marker("XX", "TEST", "00", "ACE", Some(2000), 0, 0);
    let eod_rec = build_synthetic_v2_marker("XX", "TEST", "00", "BHZ", None, 0, 0);

    assert!(set.archive_record(&data_rec).unwrap());
    assert!(set.archive_record(&data_noloc).unwrap());
    assert!(set.archive_record(&det_rec).unwrap());
    assert!(set.archive_record(&cal_rec).unwrap());
    assert!(set.archive_record(&tim_rec).unwrap());
    assert!(set.archive_record(&msg_rec).unwrap());
    assert!(set.archive_record(&blk_rec).unwrap());
    // End-of-detection record (samprate == 0 && samples == 0 without B2000) must be skipped
    assert!(!set.archive_record(&eod_rec).unwrap());

    set.shutdown().unwrap();

    // 1. SDS accepts all record types
    assert_eq!(
        fs::read(sds_dir.join("2024/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2024.032")).unwrap(),
        data_rec
    );
    assert_eq!(
        fs::read(sds_dir.join("2024/IU/ANMO/LHZ.D/IU.ANMO..LHZ.D.2024.032")).unwrap(),
        data_noloc
    );
    assert!(
        sds_dir
            .join("2024/XX/TEST/BHZ.E/XX.TEST.00.BHZ.E.2024.032")
            .exists()
    );
    assert!(
        sds_dir
            .join("2024/XX/TEST/BHZ.C/XX.TEST.00.BHZ.C.2024.032")
            .exists()
    );
    assert!(
        sds_dir
            .join("2024/XX/TEST/BHZ.T/XX.TEST.00.BHZ.T.2024.032")
            .exists()
    );
    assert!(
        sds_dir
            .join("2024/XX/TEST/LOG.L/XX.TEST.00.LOG.L.2024.032")
            .exists()
    );
    assert!(
        sds_dir
            .join("2024/XX/TEST/ACE.O/XX.TEST.00.ACE.O.2024.032")
            .exists()
    );

    // 2. BUD accepts ONLY waveform Data ('D') records
    assert_eq!(
        fs::read(bud_dir.join("XX/TEST/TEST.XX.00.BHZ.2024.032")).unwrap(),
        data_rec
    );
    assert_eq!(
        fs::read(bud_dir.join("IU/ANMO/ANMO.IU..LHZ.2024.032")).unwrap(),
        data_noloc
    );
    assert!(!bud_dir.join("XX/TEST/TEST.XX.00.LOG.2024.032").exists());
    assert!(!bud_dir.join("XX/TEST/TEST.XX.00.ACE.2024.032").exists());

    // 3. DLOG omits location prefix directory when location is empty, includes it when present
    assert!(
        dlog_dir
            .join("TEST/00.BHZ.D/TEST.XX.BHZ.D.2024.032.1234")
            .exists()
    );
    assert!(
        dlog_dir
            .join("ANMO/LHZ.D/ANMO.IU.LHZ.D.2024.032.1234")
            .exists()
    );

    // 4. Custom template specifiers (%Y %y %j %n %s %l %c %t %H %M %S %F)
    let custom_file = dir
        .path()
        .join("custom/2024/24/032/XX_TEST_00_BHZ_D_123456_7890.mseed");
    assert_eq!(fs::read(custom_file).unwrap(), data_rec);
}

#[test]
fn differential_non_defining_glob_resurrection_and_escapes() {
    let dir = TempDir::new().unwrap();
    let dlog_dir = dir.path().join("dlog");

    let t1 = NsTime::from_yday_hms_ns(2024, 100, 10, 15, 0, 0).unwrap();
    let rec1 = build_ms2_at("GE", "APE", "00", "BHZ", t1, &[1, 2, 3]);

    // First session writes at 10:15
    {
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Dlog,
                path: dlog_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig::default(),
        );
        assert!(set.archive_record(&rec1).unwrap());
        set.shutdown().unwrap();
    }

    let first_path = dlog_dir.join("APE/00.BHZ.D/APE.GE.BHZ.D.2024.100.1015");
    assert!(first_path.exists());

    // Second session (or post-eviction) arrives at 10:25 on same day -> glob resurrection appends to .1015
    let t2 = NsTime::from_yday_hms_ns(2024, 100, 10, 25, 0, 0).unwrap();
    let rec2 = build_ms2_at("GE", "APE", "00", "BHZ", t2, &[4, 5, 6]);
    {
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Dlog,
                path: dlog_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig::default(),
        );
        assert!(set.archive_record(&rec2).unwrap());
        set.shutdown().unwrap();
    }

    assert!(
        !dlog_dir
            .join("APE/00.BHZ.D/APE.GE.BHZ.D.2024.100.1025")
            .exists()
    );
    let contents = fs::read(&first_path).unwrap();
    assert_eq!(contents.len(), 1024);
    assert_eq!(&contents[..512], rec1.as_slice());
    assert_eq!(&contents[512..], rec2.as_slice());

    // Escapes %% and ## plus non-defining glob pattern generation
    let hdr = parse_header(&rec1).unwrap();
    let tmpl = format!("{}/%%lit_##hash/%n.%s.#H#M", dir.path().display());
    let rendered = render_path_template(&tmpl, &hdr, PacketType::Data).unwrap();
    assert_eq!(rendered.path, dir.path().join("%lit_#hash/GE.APE.1015"));
    assert_eq!(rendered.non_def_count, 2);
    assert_eq!(
        rendered.glob_pattern.as_deref(),
        Some(
            format!(
                "{}/%lit_#hash/GE.APE.[0-9][0-9][0-9][0-9]",
                dir.path().display()
            )
            .as_str()
        )
    );
    assert!(glob_existing_file("/nonexistent/path/file.[0-9][0-9]").is_none());
}

#[test]
fn differential_overlap_filters_fi_and_fc() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");

    // 10 Hz, 100 samples => duration = 9.9s (last sample at start + 9.9s)
    let samples: Vec<i32> = (0..100).collect();
    let t0 = NsTime::from_yday_hms_ns(2024, 50, 12, 0, 0, 0).unwrap();
    let r0 = build_ms2_at("XX", "OVER", "00", "BHZ", t0, &samples);

    // Overlap by 5.0s (> default 2s) -> should be skipped by -Fc
    let t_overlap_5s = NsTime::from_yday_hms_ns(2024, 50, 12, 0, 4, 900_000_000).unwrap();
    let r_overlap_5s = build_ms2_at("XX", "OVER", "00", "BHZ", t_overlap_5s, &samples);

    // Overlap by 2.5s -> in C `(int)(9.9 - 7.4)` == 2, which is NOT > 2 -> accepted!
    let t_overlap_2_5s = NsTime::from_yday_hms_ns(2024, 50, 12, 0, 7, 400_000_000).unwrap();
    let r_overlap_2_5s = build_ms2_at("XX", "OVER", "00", "BHZ", t_overlap_2_5s, &samples);

    // Run 1 with -Fc:2
    {
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig {
                initial_overlap_secs: None,
                continuous_overlap_secs: Some(2),
            },
        );
        assert!(set.archive_record(&r0).unwrap());
        assert!(!set.archive_record(&r_overlap_5s).unwrap());
        assert_eq!(set.streams()[0].skipped_overlap, 1);
        assert!(set.archive_record(&r_overlap_2_5s).unwrap());
        set.shutdown().unwrap();
    }

    let archive_file = sds_dir.join("2024/XX/OVER/BHZ.D/XX.OVER.00.BHZ.D.2024.050");
    assert_eq!(fs::read(&archive_file).unwrap().len(), 1024);

    // Run 2 with -Fi:2 against the existing file on disk (last sample at 12:00:17.3)
    let t_init_skip = NsTime::from_yday_hms_ns(2024, 50, 12, 0, 10, 0).unwrap();
    let r_init_skip = build_ms2_at("XX", "OVER", "00", "BHZ", t_init_skip, &samples);

    let t_init_ok = NsTime::from_yday_hms_ns(2024, 50, 12, 0, 18, 0).unwrap();
    let r_init_ok = build_ms2_at("XX", "OVER", "00", "BHZ", t_init_ok, &samples);

    {
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig {
                initial_overlap_secs: Some(2),
                continuous_overlap_secs: Some(2),
            },
        );
        assert!(!set.archive_record(&r_init_skip).unwrap());
        assert!(set.archive_record(&r_init_ok).unwrap());
        set.shutdown().unwrap();
    }

    assert_eq!(fs::read(&archive_file).unwrap().len(), 1536);
}

#[test]
fn differential_write_buffering_and_idle_fd_halving_eviction() {
    let dir = TempDir::new().unwrap();
    let target = ArchiveTarget {
        layout: ArchiveLayout::Sds,
        path: dir.path().to_string_lossy().into_owned(),
        retention_days: None,
    };

    // Buffer size = 2 * 512 = 1024 bytes; first 2 records stay buffered in RAM until 3rd forces flush
    let mut ds = ArchiveDataStream::new(target, 1024, 300, OverlapFilterConfig::default())
        .with_simulated_fd_limit(2);

    let t0 = Instant::now();
    let ts = NsTime::from_yday_hms_ns(2024, 1, 1, 0, 0, 0).unwrap();

    let r_a1 = build_ms2_at("XX", "STA1", "00", "BHZ", ts, &[1, 2]);
    let r_a2 = build_ms2_at("XX", "STA1", "00", "BHZ", ts, &[3, 4]);
    let r_a3 = build_ms2_at("XX", "STA1", "00", "BHZ", ts, &[5, 6]);
    let h_a1 = parse_header(&r_a1).unwrap();
    let h_a2 = parse_header(&r_a2).unwrap();
    let h_a3 = parse_header(&r_a3).unwrap();

    ds.write_record_at(&r_a1, &h_a1, PacketType::Data, t0)
        .unwrap();
    ds.write_record_at(&r_a2, &h_a2, PacketType::Data, t0)
        .unwrap();

    let p1 = dir
        .path()
        .join("2024/XX/STA1/BHZ.D/XX.STA1.00.BHZ.D.2024.001");
    // Still buffered in RAM (0 bytes on disk)
    assert_eq!(fs::metadata(&p1).unwrap().len(), 0);

    // 3rd record overflows 1024-byte buffer -> flushes first 1024 bytes, buffers 3rd
    ds.write_record_at(&r_a3, &h_a3, PacketType::Data, t0)
        .unwrap();
    assert_eq!(fs::metadata(&p1).unwrap().len(), 1024);

    // Open a 2nd stream (reaches simulated_fd_limit = 2)
    let r_b1 = build_ms2_at("XX", "STA2", "00", "BHZ", ts, &[7, 8]);
    let h_b1 = parse_header(&r_b1).unwrap();
    ds.write_record_at(&r_b1, &h_b1, PacketType::Data, t0 + Duration::from_secs(5))
        .unwrap();
    assert_eq!(ds.open_stream_count(), 2);

    // Opening 3rd stream at t0 + 10s hits simulated EMFILE:
    // idle_timeout halving loop (300 -> 149 -> 73 -> 35 -> 16 -> 7 -> 2) closes STA1 (age 10s > 2s)
    // while keeping STA2 (age 5s), or closes both if needed, and flushes STA1's buffered r_a3!
    let r_c1 = build_ms2_at("XX", "STA3", "00", "BHZ", ts, &[9, 10]);
    let h_c1 = parse_header(&r_c1).unwrap();
    ds.write_record_at(&r_c1, &h_c1, PacketType::Data, t0 + Duration::from_secs(10))
        .unwrap();

    assert!(ds.eviction_events >= 1);
    assert!(ds.open_stream_count() <= 2);
    // STA1 buffer (r_a3) was flushed before eviction!
    assert_eq!(fs::metadata(&p1).unwrap().len(), 1536);

    ds.shutdown(t0 + Duration::from_secs(10)).unwrap();
    assert_eq!(ds.open_stream_count(), 0);
}

#[test]
fn differential_miniseed_v3_layout_and_cli_parsing_parity() {
    let dir = TempDir::new().unwrap();
    let sid = SourceId::parse("FDSN:IU_KONO_00_B_H_Z").unwrap();
    let ts = NsTime::from_yday_hms_ns(2025, 42, 6, 7, 8, 900_000_000).unwrap();
    let mut opts = PackOptions::new(sid, ts, 20.0);
    opts.encoding = Encoding::Steim2;
    let ms3 = pack_v3(&opts, SampleSlice::I32(&[11, 22, 33]))
        .unwrap()
        .0
        .pop()
        .unwrap();

    let mut set = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: dir.path().to_string_lossy().into_owned(),
            retention_days: None,
        }],
        0,
        300,
        OverlapFilterConfig::default(),
    );
    assert!(set.archive_record(&ms3).unwrap());
    set.shutdown().unwrap();

    let expected = dir
        .path()
        .join("2025/IU/KONO/BHZ.D/IU.KONO.00.BHZ.D.2025.042");
    assert_eq!(fs::read(expected).unwrap(), ms3);
    assert_eq!(
        classify_record(&ms3, &parse_header(&ms3).unwrap()),
        Some(PacketType::Data)
    );
    assert_eq!(
        expand_layout_template(
            &ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: "/tmp/sds/".into(),
                retention_days: None,
            },
            &parse_header(&ms3).unwrap()
        ),
        "/tmp/sds/%Y/%n/%s/%c.%t/%n.%s.%l.%c.%t.%Y.%j"
    );

    // -S and -l stream selectors parity
    let parsed_s =
        parse_stream_list_str("IU_KONO:BHE BHN,GE_WLF,MN_AQU:HH?.D", &["LHZ".into()]).unwrap();
    assert_eq!(parsed_s.len(), 3);
    assert_eq!(parsed_s[0].station_id, "IU_KONO");
    assert_eq!(parsed_s[0].selectors, vec!["BHE", "BHN"]);
    assert_eq!(parsed_s[1].station_id, "GE_WLF");
    assert_eq!(parsed_s[1].selectors, vec!["LHZ"]);
    assert_eq!(parsed_s[2].selectors, vec!["HH?.D"]);

    let list_path = dir.path().join("streams.lst");
    fs::write(
        &list_path,
        "# comment\n* star comment\nGE ISP  BH?.D\nNL HGN\n",
    )
    .unwrap();
    let parsed_l = parse_stream_list_file(&list_path, &["HH?".into()]).unwrap();
    assert_eq!(parsed_l.len(), 2);
    assert_eq!(parsed_l[0].station_id, "GE_ISP");
    assert_eq!(parsed_l[0].selectors, vec!["BH?.D"]);
    assert_eq!(parsed_l[1].station_id, "NL_HGN");
    assert_eq!(parsed_l[1].selectors, vec!["HH?"]);

    // -Cs validation
    assert!(SignatureMode::parse("ignore").is_ok());
    assert!(matches!(
        SignatureMode::parse("warning"),
        Err(CrustArcError::UnsupportedSignatureCheck { .. })
    ));
    assert!(matches!(
        SignatureMode::parse("skip"),
        Err(CrustArcError::UnsupportedSignatureCheck { .. })
    ));

    // Host/port parsing
    assert_eq!(
        parse_slarchive_host_port(":18000").unwrap(),
        ("localhost".to_string(), 18000)
    );
    assert_eq!(
        parse_slarchive_host_port("geofon.gfz-potsdam.de").unwrap(),
        ("geofon.gfz-potsdam.de".to_string(), 18000)
    );

    // Full slarchive CLI flag set
    let mode = parse_args([
        "crustarc",
        "-vv",
        "-p",
        "-d",
        "-b",
        "-nt",
        "120",
        "-nd",
        "10",
        "-k",
        "30",
        "-i",
        "60",
        "-B",
        "16",
        "-Fi:5",
        "-Fc",
        "-SDS",
        Path::new("/tmp/sds").to_str().unwrap(),
        "-BUD",
        Path::new("/tmp/bud").to_str().unwrap(),
        "-x",
        "/tmp/sl.state:50",
        "-s",
        "BH?",
        "-S",
        "XX_TEST:HHZ",
        "-tw",
        "2024,01,01,00,00,00:2024,01,01,01,00,00",
        "-Cs",
        "ignore",
        "127.0.0.1:18000",
    ])
    .unwrap();
    let CliMode::Standalone(cfg) = mode else {
        panic!("expected standalone mode");
    };
    assert_eq!(cfg.archives.len(), 2);
    assert_eq!(cfg.buffer_blocks, 16);
    assert_eq!(cfg.idle_timeout_secs, 60);
    assert_eq!(cfg.overlap.initial_overlap_secs, Some(5));
    assert_eq!(cfg.overlap.continuous_overlap_secs, Some(2));
    assert_eq!(cfg.state_interval, 50);
    assert!(cfg.stream_config.dialup);
    assert!(cfg.stream_config.batch_mode);
}

/// Build a raw miniSEED v3 record directly without going through `SourceId::parse`
/// so tests can exercise hostile upstream packets containing traversal/glob bytes.
fn build_raw_v3_with_sid(sid_str: &str, start: NsTime, text_payload: &[u8]) -> Vec<u8> {
    let sid_bytes = sid_str.as_bytes();
    assert!(sid_bytes.len() <= u8::MAX as usize);
    let ymd = start.to_yday_hms_ns().unwrap();
    let total_len = 40 + sid_bytes.len() + text_payload.len();
    let mut rec = vec![0u8; total_len];
    rec[0..3].copy_from_slice(b"MS\x03");
    rec[3] = 0; // flags
    rec[4..8].copy_from_slice(&ymd.5.to_le_bytes()); // nsec
    rec[8..10].copy_from_slice(&(ymd.0 as u16).to_le_bytes()); // year
    rec[10..12].copy_from_slice(&ymd.1.to_le_bytes()); // yday
    rec[12] = ymd.2; // hour
    rec[13] = ymd.3; // min
    rec[14] = ymd.4; // sec
    rec[15] = Encoding::Text.as_u8();
    rec[16..24].copy_from_slice(&0.0f64.to_le_bytes()); // samprate = 0 (LOG/TEXT)
    rec[24..28].copy_from_slice(&(text_payload.len() as u32).to_le_bytes());
    // CRC at 28..32 left 0 while computing
    rec[32] = 2; // pub_version
    rec[33] = sid_bytes.len() as u8;
    rec[34..36].copy_from_slice(&0u16.to_le_bytes()); // extra_len
    rec[36..40].copy_from_slice(&(text_payload.len() as u32).to_le_bytes());
    rec[40..40 + sid_bytes.len()].copy_from_slice(sid_bytes);
    rec[40 + sid_bytes.len()..].copy_from_slice(text_payload);
    let crc = crust_mseed::crc32c(&rec, 0);
    rec[28..32].copy_from_slice(&crc.to_le_bytes());
    rec
}

/// Build a raw 512-byte BE miniSEED v2 record with arbitrary NSLC header bytes.
fn build_raw_v2_bytes(net: &[u8; 2], sta: &[u8; 5], loc: &[u8; 2], cha: &[u8; 3]) -> Vec<u8> {
    let mut rec = build_synthetic_v2_marker("XX", "TEST", "00", "BHZ", None, 10, 0);
    rec[8..13].copy_from_slice(sta);
    rec[13..15].copy_from_slice(loc);
    rec[15..18].copy_from_slice(cha);
    rec[18..20].copy_from_slice(net);
    rec
}

#[test]
fn regression_rejects_source_id_path_traversal_and_glob_injection() {
    let dir = TempDir::new().unwrap();
    let archive_parent = dir.path().join("sandbox");
    let sds_dir = archive_parent.join("sds");
    let bud_dir = archive_parent.join("bud");
    let dlog_dir = archive_parent.join("dlog");
    let custom_dir = archive_parent.join("custom");
    let custom_tmpl = format!("{}/%n/%s.%l.%c.%Y.%j.#H#M", custom_dir.display());

    // Pre-seed a legitimate DLOG file for network ZZ to prove glob injection cannot hijack it
    let ts = NsTime::from_yday_hms_ns(2024, 100, 10, 15, 0, 0).unwrap();
    let legit_rec = build_ms2_at("ZZ", "APE", "00", "BHZ", ts, &[1, 2, 3]);
    {
        let mut seed_set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Dlog,
                path: dlog_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig::default(),
        );
        assert!(seed_set.archive_record(&legit_rec).unwrap());
        seed_set.shutdown().unwrap();
    }
    let legit_dlog_file = dlog_dir.join("APE/00.BHZ.D/APE.ZZ.BHZ.D.2024.100.1015");
    let legit_before = fs::read(&legit_dlog_file).unwrap();

    // Sentinel path outside the archive directories (inside dir.path(), outside archive_parent)
    let outside_target = dir.path().join("pwned");
    assert!(!outside_target.exists());

    let hostile_v3_sids = [
        "FDSN:XX_../../pwned_00_B_H_Z",
        "FDSN:../XX_TEST_00_B_H_Z",
        "FDSN:XX_STA/SUB_00_B_H_Z",
        "FDSN:XX_STA\\SUB_00_B_H_Z",
        "FDSN:XX_._00_B_H_Z",
        "FDSN:XX_.._00_B_H_Z",
        "FDSN:*_APE_00_B_H_Z",
        "FDSN:XX_STA*_00_B_H_Z",
        "FDSN:XX_STA?_00_B_H_Z",
        "FDSN:XX_STA[0-9]_00_B_H_Z",
        "FDSN:XX_STA]_00_B_H_Z",
    ];

    let hostile_v2_records = [
        build_raw_v2_bytes(b"..", b"TEST ", b"00", b"BHZ"),
        build_raw_v2_bytes(b"XX", b"..   ", b"00", b"BHZ"),
        build_raw_v2_bytes(b"XX", b"A/B  ", b"00", b"BHZ"),
        build_raw_v2_bytes(b"XX", b"A\\B  ", b"00", b"BHZ"),
        build_raw_v2_bytes(b"* ", b"APE  ", b"00", b"BHZ"),
        build_raw_v2_bytes(b"XX", b"APE? ", b"00", b"BHZ"),
        build_raw_v2_bytes(b"XX", b"APE[A", b"00", b"BHZ"),
        build_raw_v2_bytes(b"XX", b"APE] ", b"00", b"BHZ"),
    ];

    let targets = vec![
        ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: sds_dir.to_string_lossy().into_owned(),
            retention_days: None,
        },
        ArchiveTarget {
            layout: ArchiveLayout::Bud,
            path: bud_dir.to_string_lossy().into_owned(),
            retention_days: None,
        },
        ArchiveTarget {
            layout: ArchiveLayout::Dlog,
            path: dlog_dir.to_string_lossy().into_owned(),
            retention_days: None,
        },
        ArchiveTarget {
            layout: ArchiveLayout::Custom,
            path: custom_tmpl,
            retention_days: None,
        },
    ];

    let mut set = ArchiveSet::new(targets, 0, 300, OverlapFilterConfig::default());

    for sid in hostile_v3_sids {
        let raw = build_raw_v3_with_sid(sid, ts, b"ATTACKER_PAYLOAD");
        let res = set.archive_record(&raw);
        assert!(
            res.is_err(),
            "expected Err for hostile v3 SourceId {sid:?}, got {res:?}"
        );
    }

    for (idx, raw) in hostile_v2_records.iter().enumerate() {
        let res = set.archive_record(raw);
        assert!(
            res.is_err(),
            "expected Err for hostile v2 record #{idx}, got {res:?}"
        );
    }

    set.shutdown().unwrap();

    // Zero files or directories created outside the archive roots
    assert!(!outside_target.exists());
    let outside_entries: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(outside_entries, vec!["sandbox".to_string()]);

    // Pre-seeded DLOG file was NOT hijacked/appended
    assert_eq!(fs::read(&legit_dlog_file).unwrap(), legit_before);

    // glob_existing_file rejects parent traversal segments
    let escape_glob = format!("{}/APE/../../outside/*", dlog_dir.display());
    assert!(glob_existing_file(&escape_glob).is_none());

    // Custom -A template containing traversal after base prefix is rejected by containment check
    let mut bad_custom = ArchiveSet::new(
        vec![ArchiveTarget {
            layout: ArchiveLayout::Custom,
            path: format!("{}/%Y/../escaped_%n_%s.mseed", custom_dir.display()),
            retention_days: None,
        }],
        0,
        300,
        OverlapFilterConfig::default(),
    );
    let err = bad_custom.archive_record(&legit_rec);
    assert!(
        err.is_err(),
        "expected containment error for custom template with '..'"
    );
    assert!(!custom_dir.join("escaped_ZZ_APE.mseed").exists());

    // Symlink inside archive root pointing outside must be rejected before create_dir_all/open
    #[cfg(unix)]
    {
        let outside_dir = dir.path().join("outside_existing");
        fs::create_dir_all(&outside_dir).unwrap();
        fs::create_dir_all(&sds_dir).unwrap();
        let symlink_year = sds_dir.join("2024");
        std::os::unix::fs::symlink(&outside_dir, &symlink_year).unwrap();
        let mut sym_set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig::default(),
        );
        let sym_err = sym_set.archive_record(&legit_rec);
        assert!(
            matches!(sym_err, Err(CrustArcError::InvalidTemplate(_))),
            "expected symlink escape to be rejected with InvalidTemplate: {sym_err:?}"
        );
        assert_eq!(fs::read_dir(&outside_dir).unwrap().count(), 0);
        fs::remove_dir(&outside_dir).unwrap();
    }
}

#[test]
fn regression_fi_initial_overlap_works_across_variable_length_v3_records() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let sid = SourceId::parse("FDSN:IU_KONO_00_B_H_Z").unwrap();

    // 10 Hz -> 50 samples = 4.9s, 140 samples = 13.9s
    let samples_50: Vec<i32> = (0..50).collect();
    let samples_140: Vec<i32> = (0..140).map(|i| i * 3).collect();
    let samples_30: Vec<i32> = (0..30).collect();

    let t0 = NsTime::from_yday_hms_ns(2025, 60, 12, 0, 0, 0).unwrap();
    let mut opts0 = PackOptions::new(sid.clone(), t0, 10.0);
    opts0.encoding = Encoding::Steim2;
    let r0 = pack_v3(&opts0, SampleSlice::I32(&samples_50))
        .unwrap()
        .0
        .pop()
        .unwrap();

    // Second record has different payload size AND extra JSON headers -> different record length!
    // Start 12:00:05.0, 140 samples @ 10 Hz => end_time = 12:00:18.9
    let t1 = NsTime::from_yday_hms_ns(2025, 60, 12, 0, 5, 0).unwrap();
    let mut opts1 = PackOptions::new(sid.clone(), t1, 10.0);
    opts1.encoding = Encoding::Steim2;
    opts1.extra_json = Some(serde_json::json!({
        "FDSN": { "Time": { "Quality": 99 }, "Flags": { "MassPosition": "OK" } }
    }));
    let r1 = pack_v3(&opts1, SampleSlice::I32(&samples_140))
        .unwrap()
        .0
        .pop()
        .unwrap();
    assert_ne!(r0.len(), r1.len());

    // Write r0 then r1 in session 1
    {
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig::default(),
        );
        assert!(set.archive_record(&r0).unwrap());
        assert!(set.archive_record(&r1).unwrap());
        set.shutdown().unwrap();
    }

    let archive_file = sds_dir.join("2025/IU/KONO/BHZ.D/IU.KONO.00.BHZ.D.2025.060");
    let before_len = fs::read(&archive_file).unwrap().len();
    assert_eq!(before_len, r0.len() + r1.len());

    // Restart session 2 with -Fi:2 and send a shorter variable-length v3 record overlapping by 8.9s
    let t_overlap = NsTime::from_yday_hms_ns(2025, 60, 12, 0, 10, 0).unwrap();
    let mut opts_overlap = PackOptions::new(sid.clone(), t_overlap, 10.0);
    opts_overlap.encoding = Encoding::Steim2;
    let r_overlap = pack_v3(&opts_overlap, SampleSlice::I32(&samples_30))
        .unwrap()
        .0
        .pop()
        .unwrap();
    assert_ne!(r_overlap.len(), r1.len());

    // Also send a non-overlapping restart record at 12:00:20.0 (different length from r1)
    let t_fresh = NsTime::from_yday_hms_ns(2025, 60, 12, 0, 20, 0).unwrap();
    let mut opts_fresh = PackOptions::new(sid, t_fresh, 10.0);
    opts_fresh.encoding = Encoding::Steim2;
    let r_fresh = pack_v3(&opts_fresh, SampleSlice::I32(&samples_30))
        .unwrap()
        .0
        .pop()
        .unwrap();
    assert_ne!(r_fresh.len(), r1.len());

    {
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: None,
            }],
            0,
            300,
            OverlapFilterConfig {
                initial_overlap_secs: Some(2),
                continuous_overlap_secs: Some(2),
            },
        );
        assert!(
            !set.archive_record(&r_overlap).unwrap(),
            "overlapping variable-length v3 restart record must be suppressed by -Fi"
        );
        assert_eq!(set.streams()[0].skipped_overlap, 1);
        assert!(set.archive_record(&r_fresh).unwrap());
        set.shutdown().unwrap();
    }

    let final_bytes = fs::read(&archive_file).unwrap();
    assert_eq!(final_bytes.len(), r0.len() + r1.len() + r_fresh.len());
    assert_eq!(&final_bytes[r0.len() + r1.len()..], r_fresh.as_slice());
}

struct CurrentDirGuard(std::path::PathBuf);

impl Drop for CurrentDirGuard {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.0);
    }
}

#[test]
fn regression_relative_dlog_and_dot_slash_dlog_reopen_on_restart() {
    let dir = TempDir::new().unwrap();
    let orig_cwd = std::env::current_dir().unwrap();
    std::env::set_current_dir(dir.path()).unwrap();
    let _cwd_guard = CurrentDirGuard(orig_cwd);

    let t1 = NsTime::from_yday_hms_ns(2025, 60, 12, 0, 0, 0).unwrap();
    let t2 = NsTime::from_yday_hms_ns(2025, 60, 12, 5, 0, 0).unwrap();
    let r1 = build_ms2_at("IU", "KONO", "00", "BHZ", t1, &[1, 2, 3, 4]);
    let r2 = build_ms2_at("IU", "KONO", "00", "BHZ", t2, &[5, 6, 7, 8]);

    // 1. Relative DLOG path without "./" prefix ("dlog")
    for rel_base in ["dlog", "./dlog_dot"] {
        {
            let mut set = ArchiveSet::new(
                vec![ArchiveTarget {
                    layout: ArchiveLayout::Dlog,
                    path: rel_base.to_string(),
                    retention_days: None,
                }],
                0,
                300,
                OverlapFilterConfig::default(),
            );
            assert!(set.archive_record(&r1).unwrap());
            set.shutdown().unwrap();
        }
        {
            let mut set = ArchiveSet::new(
                vec![ArchiveTarget {
                    layout: ArchiveLayout::Dlog,
                    path: rel_base.to_string(),
                    retention_days: None,
                }],
                0,
                300,
                OverlapFilterConfig::default(),
            );
            assert!(
                set.archive_record(&r2).unwrap(),
                "restart archive_record failed for relative DLOG target '{rel_base}'"
            );
            set.shutdown().unwrap();
        }

        let clean_base = rel_base.trim_start_matches("./");
        let existing_1200 = Path::new(clean_base).join("KONO/00.BHZ.D/KONO.IU.BHZ.D.2025.060.1200");
        let split_1205 = Path::new(clean_base).join("KONO/00.BHZ.D/KONO.IU.BHZ.D.2025.060.1205");
        assert!(
            existing_1200.exists(),
            "missing initial DLOG file for '{rel_base}'"
        );
        assert!(
            !split_1205.exists(),
            "relative DLOG restart failed to match #H#M glob and created new file for '{rel_base}'"
        );
        assert_eq!(
            fs::read(&existing_1200).unwrap().len(),
            r1.len() + r2.len(),
            "expected reopened DLOG file to contain both records for '{rel_base}'"
        );
    }

    assert!(glob_existing_file("dlog/KONO/../../outside/*").is_none());
}
