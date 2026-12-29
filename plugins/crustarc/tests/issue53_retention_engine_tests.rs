use std::collections::HashSet;
use std::fs::{self, FileTimes};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, SystemTime};

use crustarc::archive::ArchiveLayout;
use crustarc::retention::{
    ParsedArchiveFile, PurgeReport, PurgeTarget, RetentionPolicy, cutoff_yday, days_in_year,
    epoch_day_to_yday, is_leap_year, parse_archive_filename, purge_archive_target, utc_today_yday,
    yday_to_epoch_day,
};
use tempfile::TempDir;

#[test]
fn calendar_leap_year_and_days_in_year_follow_gregorian_rules() {
    assert!(!is_leap_year(1900));
    assert!(is_leap_year(2000));
    assert!(is_leap_year(2024));
    assert!(!is_leap_year(2026));
    assert!(!is_leap_year(2100));
    assert!(is_leap_year(0));
    assert!(!is_leap_year(-1));
    assert!(is_leap_year(-4));

    assert_eq!(days_in_year(1900), 365);
    assert_eq!(days_in_year(2000), 366);
    assert_eq!(days_in_year(2024), 366);
    assert_eq!(days_in_year(2026), 365);
}

#[test]
fn calendar_yday_epoch_roundtrip_and_bounds() {
    assert_eq!(yday_to_epoch_day(1970, 0), None);
    assert_eq!(yday_to_epoch_day(2026, 366), None);
    assert_eq!(yday_to_epoch_day(2024, 367), None);

    assert_eq!(yday_to_epoch_day(1970, 1), Some(0));
    assert_eq!(yday_to_epoch_day(1970, 365), Some(364));
    assert_eq!(yday_to_epoch_day(1971, 1), Some(365));
    assert_eq!(yday_to_epoch_day(1969, 365), Some(-1));

    // Leap-day continuity: 2024-02-29 is yday 60, 2024-03-01 is yday 61, 2024-12-31 is yday 366.
    let dec31_2024 = yday_to_epoch_day(2024, 366).unwrap();
    let jan01_2025 = yday_to_epoch_day(2025, 1).unwrap();
    assert_eq!(jan01_2025 - dec31_2024, 1);

    // Exhaustively round-trip every day across 1968..=2102 (covers 2000 and 2100 century boundaries).
    let mut prev_day: Option<i64> = None;
    for year in 1968..=2102 {
        for yday in 1..=days_in_year(year) {
            let day = yday_to_epoch_day(year, yday).unwrap();
            if let Some(prev) = prev_day {
                assert_eq!(day, prev + 1, "non-contiguous day at ({year}, {yday})");
            }
            prev_day = Some(day);
            assert_eq!(epoch_day_to_yday(day), (year, yday));
        }
    }
}

#[test]
fn utc_today_yday_returns_valid_date() {
    let (year, yday) = utc_today_yday();
    assert!(year >= 2024);
    assert!((1..=days_in_year(year)).contains(&yday));
}

#[test]
fn cutoff_yday_handles_zero_boundaries_leap_years_and_saturation() {
    assert_eq!(cutoff_yday((2026, 100), 0), None);
    assert_eq!(cutoff_yday((2026, 0), 7), None);
    assert_eq!(cutoff_yday((2026, 366), 7), None);

    assert_eq!(cutoff_yday((2026, 100), 1), Some((2026, 99)));
    assert_eq!(cutoff_yday((2026, 1), 1), Some((2025, 365)));
    assert_eq!(cutoff_yday((2025, 1), 1), Some((2024, 366)));
    assert_eq!(cutoff_yday((2024, 366), 366), Some((2023, 365)));
    assert_eq!(cutoff_yday((2025, 60), 365), Some((2024, 61)));

    // Huge retention_days saturates cleanly without overflow or panic.
    let huge = cutoff_yday((2026, 100), u64::MAX);
    assert!(huge.is_some());
    let (sat_year, sat_yday) = huge.unwrap();
    assert!(sat_year < 2026);
    assert!((1..=days_in_year(sat_year)).contains(&sat_yday));
}

#[test]
fn parse_archive_filename_sds_validates_strictly() {
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Sds, "IU.ANMO.00.BHZ.D.2026.050"),
        Some(ParsedArchiveFile {
            network: "IU".into(),
            station: "ANMO".into(),
            year: 2026,
            yday: 50,
        })
    );
    // Empty location code is valid in SDS.
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Sds, "IU.ANMO..BHZ.D.2024.366"),
        Some(ParsedArchiveFile {
            network: "IU".into(),
            station: "ANMO".into(),
            year: 2024,
            yday: 366,
        })
    );
    // All valid PacketType codes.
    for code in ['D', 'E', 'C', 'T', 'L', 'O', 'U', 'I'] {
        let name = format!("XX.STA.00.BHZ.{code}.2026.001");
        assert!(parse_archive_filename(&ArchiveLayout::Sds, &name).is_some());
    }

    // Invalid cases.
    for bad in [
        "IU.ANMO.00.BHZ.X.2026.050",
        "IU.ANMO.00.BHZ.d.2026.050",
        "IU.ANMO.00.BHZ.DD.2026.050",
        ".ANMO.00.BHZ.D.2026.050",
        "IU..00.BHZ.D.2026.050",
        "IU.ANMO.00..D.2026.050",
        "IU.ANMO.00.BHZ.D.26.050",
        "IU.ANMO.00.BHZ.D.2026.50",
        "IU.ANMO.00.BHZ.D.2026.000",
        "IU.ANMO.00.BHZ.D.2026.366", // 2026 is not a leap year
        "IU.ANMO.00.BHZ.D.2026.050.tmp",
        "IU.ANMO.00.BHZ.2026.050",
    ] {
        assert_eq!(
            parse_archive_filename(&ArchiveLayout::Sds, bad),
            None,
            "expected None for {bad}"
        );
    }
}

#[test]
fn parse_archive_filename_bud_validates_strictly() {
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Bud, "ANMO.IU.00.BHZ.2026.050"),
        Some(ParsedArchiveFile {
            network: "IU".into(),
            station: "ANMO".into(),
            year: 2026,
            yday: 50,
        })
    );
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Bud, "ANMO.IU..BHZ.2024.366"),
        Some(ParsedArchiveFile {
            network: "IU".into(),
            station: "ANMO".into(),
            year: 2024,
            yday: 366,
        })
    );
    for bad in [
        ".IU.00.BHZ.2026.050",
        "ANMO..00.BHZ.2026.050",
        "ANMO.IU.00..2026.050",
        "ANMO.IU.00.BHZ.2026.366",
        "ANMO.IU.00.BHZ.2026.000",
        "ANMO.IU.00.BHZ.D.2026.050",
        "ANMO.IU.00.BHZ.2026.050.tmp",
    ] {
        assert_eq!(parse_archive_filename(&ArchiveLayout::Bud, bad), None);
    }
}

#[test]
fn parse_archive_filename_dlog_and_custom_validate_strictly() {
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Dlog, "ANMO.IU.BHZ.D.2026.050.0000"),
        Some(ParsedArchiveFile {
            network: "IU".into(),
            station: "ANMO".into(),
            year: 2026,
            yday: 50,
        })
    );
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Dlog, "ANMO.IU.BHZ.I.2024.366.2359"),
        Some(ParsedArchiveFile {
            network: "IU".into(),
            station: "ANMO".into(),
            year: 2024,
            yday: 366,
        })
    );
    for bad in [
        "ANMO.IU.BHZ.D.2026.050.2400",
        "ANMO.IU.BHZ.D.2026.050.2360",
        "ANMO.IU.BHZ.D.2026.050.123",
        "ANMO.IU.BHZ.D.2026.050.12a0",
        "ANMO.IU.BHZ.X.2026.050.1200",
        ".IU.BHZ.D.2026.050.1200",
        "ANMO..BHZ.D.2026.050.1200",
        "ANMO.IU..D.2026.050.1200",
        "ANMO.IU.BHZ.D.2026.366.1200",
        "ANMO.IU.BHZ.D.2026.050",
    ] {
        assert_eq!(parse_archive_filename(&ArchiveLayout::Dlog, bad), None);
    }

    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Custom, "IU.ANMO.00.BHZ.D.2026.050"),
        None
    );
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Custom, "ANMO.IU.00.BHZ.2026.050"),
        None
    );
    assert_eq!(
        parse_archive_filename(&ArchiveLayout::Custom, "ANMO.IU.BHZ.D.2026.050.1200"),
        None
    );
}

#[test]
fn retention_policy_resolves_defaults_and_station_overrides() {
    let disabled = RetentionPolicy::new(0);
    assert!(!disabled.is_enabled());
    assert_eq!(disabled.effective_days_for("IU", "ANMO"), 0);

    let mut zero_override_only = RetentionPolicy::new(0);
    zero_override_only
        .station_overrides
        .insert("IU_ANMO".into(), 0);
    assert!(!zero_override_only.is_enabled());

    let mut override_enabled = RetentionPolicy::new(0);
    override_enabled
        .station_overrides
        .insert("IU_ANMO".into(), 5);
    assert!(override_enabled.is_enabled());
    assert_eq!(override_enabled.effective_days_for("IU", "ANMO"), 5);
    assert_eq!(override_enabled.effective_days_for("IU", "HRV"), 0);

    let mut default_with_exempt = RetentionPolicy::new(30);
    default_with_exempt
        .station_overrides
        .insert("IU_ANMO".into(), 0);
    default_with_exempt
        .station_overrides
        .insert("XX_TEST".into(), 3);
    assert!(default_with_exempt.is_enabled());
    assert_eq!(default_with_exempt.effective_days_for("IU", "ANMO"), 0);
    assert_eq!(default_with_exempt.effective_days_for("XX", "TEST"), 3);
    assert_eq!(default_with_exempt.effective_days_for("IU", "HRV"), 30);
}

fn write_file_bytes(root: &Path, rel: &str, bytes: &[u8]) -> PathBuf {
    let p = root.join(rel);
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&p, bytes).unwrap();
    p
}

#[test]
fn purge_returns_clean_noop_when_disabled_missing_or_custom() {
    let dir = TempDir::new().unwrap();
    let old_file = write_file_bytes(
        dir.path(),
        "2020/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2020.001",
        b"12345",
    );
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();

    let disabled = PurgeTarget {
        layout: ArchiveLayout::Sds,
        base_dir: dir.path().to_path_buf(),
        policy: RetentionPolicy::new(0),
    };
    let report = purge_archive_target(&disabled, (2026, 100), &open, &cancel);
    assert_eq!(
        report,
        PurgeReport {
            archive_path: dir.path().to_path_buf(),
            layout: ArchiveLayout::Sds,
            cutoff_date: None,
            files_removed: 0,
            dirs_removed: 0,
            bytes_freed: 0,
            errors: 0,
            duration_ms: report.duration_ms,
            cancelled: false,
        }
    );
    assert!(old_file.exists());

    let missing_dir = dir.path().join("does-not-exist");
    let missing = PurgeTarget {
        layout: ArchiveLayout::Sds,
        base_dir: missing_dir.clone(),
        policy: RetentionPolicy::new(7),
    };
    let report = purge_archive_target(&missing, (2026, 100), &open, &cancel);
    assert_eq!(report.archive_path, missing_dir);
    assert_eq!(report.files_removed, 0);
    assert_eq!(report.dirs_removed, 0);
    assert_eq!(report.errors, 0);
    assert!(!report.cancelled);

    let custom = PurgeTarget {
        layout: ArchiveLayout::Custom,
        base_dir: dir.path().to_path_buf(),
        policy: RetentionPolicy::new(7),
    };
    let report = purge_archive_target(&custom, (2026, 100), &open, &cancel);
    assert_eq!(report.files_removed, 0);
    assert_eq!(report.dirs_removed, 0);
    assert_eq!(report.errors, 0);
    assert!(old_file.exists());
}

#[test]
fn purge_prunes_strictly_by_utc_date_across_layouts_and_ignores_mtime() {
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();
    let today = (2026, 100);

    // SDS: retention 7 days -> cutoff (2026, 93). Only < 93 is pruned; 93..=100 & future kept.
    let sds_dir = TempDir::new().unwrap();
    let sds_old = write_file_bytes(
        sds_dir.path(),
        "2026/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2026.092",
        b"old-sds",
    );
    let sds_cutoff = write_file_bytes(
        sds_dir.path(),
        "2026/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2026.093",
        b"cut-sds",
    );
    let sds_today = write_file_bytes(
        sds_dir.path(),
        "2026/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2026.100",
        b"today-sds",
    );
    // Make sds_today's mtime very old (1990) to verify mtime is ignored.
    let ancient = SystemTime::UNIX_EPOCH + Duration::from_secs(631_152_000);
    let f = fs::File::options().write(true).open(&sds_today).unwrap();
    f.set_times(FileTimes::new().set_modified(ancient)).unwrap();
    drop(f);

    let sds_future = write_file_bytes(
        sds_dir.path(),
        "2026/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2026.105",
        b"future-sds",
    );
    let sds_unrecognized =
        write_file_bytes(sds_dir.path(), "2026/IU/ANMO/BHZ.D/.DS_Store", b"junk");
    let sds_bad_type = write_file_bytes(
        sds_dir.path(),
        "2026/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.X.2026.001",
        b"bad-type",
    );

    let sds_report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: sds_dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(sds_report.cutoff_date, Some((2026, 93)));
    assert_eq!(sds_report.files_removed, 1);
    assert_eq!(sds_report.bytes_freed, 7);
    assert_eq!(sds_report.errors, 0);
    assert!(!sds_old.exists());
    assert!(sds_cutoff.exists());
    assert!(sds_today.exists());
    assert!(sds_future.exists());
    assert!(sds_unrecognized.exists());
    assert!(sds_bad_type.exists());

    // BUD
    let bud_dir = TempDir::new().unwrap();
    let bud_old = write_file_bytes(
        bud_dir.path(),
        "IU/ANMO/ANMO.IU.00.BHZ.2026.092",
        b"old-bud",
    );
    let bud_keep = write_file_bytes(
        bud_dir.path(),
        "IU/ANMO/ANMO.IU.00.BHZ.2026.093",
        b"keep-bud",
    );
    let bud_report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Bud,
            base_dir: bud_dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(bud_report.files_removed, 1);
    assert_eq!(bud_report.bytes_freed, 7);
    assert!(!bud_old.exists());
    assert!(bud_keep.exists());

    // DLOG
    let dlog_dir = TempDir::new().unwrap();
    let dlog_old = write_file_bytes(
        dlog_dir.path(),
        "ANMO/BHZ.D/ANMO.IU.BHZ.D.2026.092.2359",
        b"old-dlog",
    );
    let dlog_keep = write_file_bytes(
        dlog_dir.path(),
        "ANMO/BHZ.D/ANMO.IU.BHZ.D.2026.093.0000",
        b"keep-dlog",
    );
    let dlog_report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Dlog,
            base_dir: dlog_dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(dlog_report.files_removed, 1);
    assert_eq!(dlog_report.bytes_freed, 8);
    assert!(!dlog_old.exists());
    assert!(dlog_keep.exists());
}

#[test]
fn purge_respects_per_station_overrides_and_never_prunes_today_or_future() {
    let dir = TempDir::new().unwrap();
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();
    let today = (2026, 100);

    // IU_ANMO exempt (0), XX_TEST short (2 -> cutoff 98), default 7 (cutoff 93).
    let anmo_old = write_file_bytes(
        dir.path(),
        "2025/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2025.001",
        b"anmo",
    );
    let test_pruned = write_file_bytes(
        dir.path(),
        "2026/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2026.097",
        b"xx97",
    );
    let test_kept = write_file_bytes(
        dir.path(),
        "2026/XX/TEST/BHZ.D/XX.TEST.00.BHZ.D.2026.098",
        b"xx98",
    );
    let hrv_pruned = write_file_bytes(
        dir.path(),
        "2026/IU/HRV/BHZ.D/IU.HRV.00.BHZ.D.2026.092",
        b"hrv92",
    );
    let hrv_kept = write_file_bytes(
        dir.path(),
        "2026/IU/HRV/BHZ.D/IU.HRV.00.BHZ.D.2026.093",
        b"hrv93",
    );

    let mut policy = RetentionPolicy::new(7);
    policy.station_overrides.insert("IU_ANMO".into(), 0);
    policy.station_overrides.insert("XX_TEST".into(), 2);

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy,
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(report.files_removed, 2);
    assert!(anmo_old.exists());
    assert!(!test_pruned.exists());
    assert!(test_kept.exists());
    assert!(!hrv_pruned.exists());
    assert!(hrv_kept.exists());
}

#[test]
fn purge_protects_open_paths_including_non_normalized_paths_and_keeps_parent_dirs() {
    let dir = TempDir::new().unwrap();
    let cancel = AtomicBool::new(false);
    let today = (2026, 100);

    let open_file = write_file_bytes(
        dir.path(),
        "2025/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2025.001",
        b"still-open",
    );
    let closed_file = write_file_bytes(
        dir.path(),
        "2025/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2025.002",
        b"closed",
    );

    // Register via a non-normalized path containing `.` and `..`.
    let non_normalized = dir
        .path()
        .join("2025/./IU/../IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2025.001");
    let mut open = HashSet::new();
    open.insert(non_normalized);

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(report.files_removed, 1);
    assert_eq!(report.dirs_removed, 0);
    assert_eq!(report.errors, 0);
    assert!(open_file.exists());
    assert!(!closed_file.exists());
}

#[test]
fn purge_removes_empty_subdirs_bottom_up_and_preserves_base_dir() {
    let dir = TempDir::new().unwrap();
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();
    let today = (2026, 100);

    // 4 nested dirs under base_dir: 2025 / IU / ANMO / BHZ.D
    let old_file = write_file_bytes(
        dir.path(),
        "2025/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2025.010",
        b"1234",
    );
    // Keep-year branch with unrecognized file so its dirs stay.
    let kept_junk = write_file_bytes(dir.path(), "2025/IU/HRV/BHZ.D/README.md", b"keep");

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );

    assert_eq!(report.files_removed, 1);
    // ANMO/BHZ.D and ANMO are removed (2 dirs); 2025/IU and 2025 remain because of HRV/BHZ.D/README.md.
    assert_eq!(report.dirs_removed, 2);
    assert_eq!(report.errors, 0);
    assert!(!old_file.exists());
    assert!(!dir.path().join("2025/IU/ANMO").exists());
    assert!(kept_junk.exists());
    assert!(dir.path().exists());

    // Now remove README.md and sweep again; remaining empty dirs under base_dir vanish, base_dir stays.
    fs::remove_file(&kept_junk).unwrap();
    let report2 = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(report2.files_removed, 0);
    assert_eq!(report2.dirs_removed, 4); // HRV/BHZ.D, HRV, IU, 2025
    assert!(!dir.path().join("2025").exists());
    assert!(dir.path().exists());
}

#[test]
fn purge_sds_fast_path_skips_year_dirs_above_cutoff_year() {
    let dir = TempDir::new().unwrap();
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();
    let today = (2026, 100);

    // Anomalously placed 2020-named file inside top-level `2027` directory:
    // SDS fast-path (station_overrides empty) must skip descending into `2027/` altogether.
    let inside_future_year = write_file_bytes(
        dir.path(),
        "2027/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2020.001",
        b"untouched",
    );
    let inside_past_year = write_file_bytes(
        dir.path(),
        "2025/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2025.001",
        b"pruned",
    );

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(report.files_removed, 1);
    assert!(!inside_past_year.exists());
    assert!(inside_future_year.exists());
}

#[cfg(unix)]
#[test]
fn purge_never_follows_or_deletes_symlinks() {
    use std::os::unix::fs::symlink;

    let archive = TempDir::new().unwrap();
    let external = TempDir::new().unwrap();
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();
    let today = (2026, 100);

    let ext_old_via_dir_link = write_file_bytes(
        external.path(),
        "IU.ANMO.00.BHZ.D.2020.001",
        b"ext-dir-target",
    );
    let ext_old_via_file_link = write_file_bytes(
        external.path(),
        "IU.ANMO.00.BHZ.D.2020.002",
        b"ext-file-target",
    );

    let sds_sub = archive.path().join("2025/IU/ANMO/BHZ.D");
    fs::create_dir_all(&sds_sub).unwrap();
    let file_link = sds_sub.join("IU.ANMO.00.BHZ.D.2020.002");
    symlink(&ext_old_via_file_link, &file_link).unwrap();

    let dir_link = archive.path().join("2024");
    symlink(external.path(), &dir_link).unwrap();

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: archive.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );

    assert_eq!(report.files_removed, 0);
    assert_eq!(report.dirs_removed, 0);
    assert_eq!(report.errors, 0);
    assert!(ext_old_via_dir_link.exists());
    assert!(ext_old_via_file_link.exists());
    assert!(fs::symlink_metadata(&file_link).is_ok());
    assert!(fs::symlink_metadata(&dir_link).is_ok());
}

#[test]
fn purge_sds_fast_path_does_not_skip_when_station_overrides_are_present() {
    let dir = TempDir::new().unwrap();
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();
    let today = (2026, 100);

    // Default retention is 3650 days (cutoff year 2016), but IU_ANMO override is 1 day.
    // The 2026 directory is > 2016, so fast-path must NOT skip it.
    let anmo_old = write_file_bytes(
        dir.path(),
        "2026/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2026.098",
        b"prune-me",
    );

    let mut policy = RetentionPolicy::new(3650);
    policy.station_overrides.insert("IU_ANMO".into(), 1);

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy,
        },
        today,
        &open,
        &cancel,
    );
    assert_eq!(report.files_removed, 1);
    assert!(!anmo_old.exists());
}

#[test]
fn purge_stops_immediately_when_cancelled() {
    let dir = TempDir::new().unwrap();
    let open = HashSet::new();
    let today = (2026, 100);

    let old_file = write_file_bytes(
        dir.path(),
        "2025/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2025.001",
        b"keep-on-cancel",
    );
    let cancel = AtomicBool::new(true);

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );

    assert!(report.cancelled);
    assert_eq!(report.files_removed, 0);
    assert_eq!(report.dirs_removed, 0);
    assert_eq!(report.bytes_freed, 0);
    assert!(old_file.exists());
}

#[cfg(unix)]
#[test]
fn purge_counts_non_fatal_io_errors_and_continues_sweep() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let cancel = AtomicBool::new(false);
    let open = HashSet::new();
    let today = (2026, 100);

    let blocked_file = write_file_bytes(
        dir.path(),
        "2024/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2024.001",
        b"blocked",
    );
    let blocked_dir = blocked_file.parent().unwrap().to_path_buf();

    let writable_file = write_file_bytes(
        dir.path(),
        "2025/IU/HRV/BHZ.D/IU.HRV.00.BHZ.D.2025.001",
        b"writable",
    );

    fs::set_permissions(&blocked_dir, fs::Permissions::from_mode(0o555)).unwrap();
    // Skip only if running with root privileges where 0o555 still allows unlink.
    if fs::write(blocked_dir.join("probe"), b"x").is_ok() {
        let _ = fs::remove_file(blocked_dir.join("probe"));
        fs::set_permissions(&blocked_dir, fs::Permissions::from_mode(0o755)).unwrap();
        return;
    }

    let report = purge_archive_target(
        &PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        },
        today,
        &open,
        &cancel,
    );

    // Restore permissions before TempDir drops.
    fs::set_permissions(&blocked_dir, fs::Permissions::from_mode(0o755)).unwrap();

    assert!(report.errors >= 1);
    assert_eq!(report.files_removed, 1);
    assert!(blocked_file.exists());
    assert!(!writable_file.exists());
}
