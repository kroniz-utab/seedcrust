use std::collections::HashSet;
use std::fs;
use std::time::{Duration, Instant};

use crust_config::{CrustRoot, init_root};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::PluginContext;
use crustarc::archive::{
    ArchiveDataStream, ArchiveLayout, ArchiveSet, ArchiveTarget, OverlapFilterConfig,
    same_writer_targets,
};
use crustarc::config::{
    ArchiverRunConfig, CrustArcTomlConfig, DEFAULT_PURGE_INTERVAL_SECS, DEFAULT_RETENTION_DAYS,
};
use crustarc::error::CrustArcError;
use crustarc::retention::{PurgeTarget, RetentionPolicy};
use tempfile::TempDir;

fn setup_crust_root(dir: &TempDir) -> CrustRoot {
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();
    fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
    fs::write(
        root.plugin_defaults_path("crustarc"),
        include_str!("../defaults.toml"),
    )
    .unwrap();
    root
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

#[test]
fn same_writer_targets_ignores_retention_days_and_detects_layout_or_path_changes() {
    let sds_a = ArchiveTarget {
        layout: ArchiveLayout::Sds,
        path: "/tmp/sds".to_string(),
        retention_days: None,
    };
    let sds_b = ArchiveTarget {
        layout: ArchiveLayout::Sds,
        path: "/tmp/sds".to_string(),
        retention_days: Some(30),
    };
    let bud_a = ArchiveTarget {
        layout: ArchiveLayout::Bud,
        path: "/tmp/bud".to_string(),
        retention_days: Some(7),
    };

    assert!(sds_a.same_writer_target(&sds_b));
    assert!(same_writer_targets(
        &[sds_a.clone(), bud_a.clone()],
        &[
            sds_b.clone(),
            ArchiveTarget {
                retention_days: Some(0),
                ..bud_a.clone()
            }
        ],
    ));

    // Layout change -> false
    assert!(!same_writer_targets(
        std::slice::from_ref(&sds_a),
        &[ArchiveTarget {
            layout: ArchiveLayout::Bud,
            path: "/tmp/sds".to_string(),
            retention_days: None,
        }],
    ));

    // Path change -> false
    assert!(!same_writer_targets(
        std::slice::from_ref(&sds_a),
        &[ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: "/tmp/sds2".to_string(),
            retention_days: None,
        }],
    ));

    // Length change -> false
    assert!(!same_writer_targets(&[sds_a, bud_a], &[sds_b]));
}

#[test]
fn archive_target_base_dir_matches_stream_archive_base_dir() {
    let target = ArchiveTarget {
        layout: ArchiveLayout::Sds,
        path: "/tmp/sds/".to_string(),
        retention_days: Some(14),
    };
    let stream = ArchiveDataStream::new(target.clone(), 4096, 300, OverlapFilterConfig::default());
    assert_eq!(target.base_dir(), stream.archive_base_dir());
    assert_eq!(target.base_dir(), std::path::PathBuf::from("/tmp/sds"));

    let custom = ArchiveTarget {
        layout: ArchiveLayout::Custom,
        path: "/tmp/custom/%Y/%n/%s.mseed".to_string(),
        retention_days: None,
    };
    let custom_stream =
        ArchiveDataStream::new(custom.clone(), 4096, 300, OverlapFilterConfig::default());
    assert_eq!(custom.base_dir(), custom_stream.archive_base_dir());
    assert_eq!(custom.base_dir(), std::path::PathBuf::from("/tmp/custom"));
}

#[test]
fn archive_set_open_file_paths_tracks_multi_target_open_fds_and_drops_on_close() {
    let dir = TempDir::new().unwrap();
    let sds_dir = dir.path().join("sds");
    let bud_dir = dir.path().join("bud");

    let mut archives = ArchiveSet::new(
        vec![
            ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: sds_dir.to_string_lossy().into_owned(),
                retention_days: Some(30),
            },
            ArchiveTarget {
                layout: ArchiveLayout::Bud,
                path: bud_dir.to_string_lossy().into_owned(),
                retention_days: None,
            },
        ],
        4,
        10,
        OverlapFilterConfig::default(),
    );

    assert!(archives.open_file_paths().is_empty());

    let t0 = Instant::now();
    let ts1 = NsTime::from_yday_hms_ns(2026, 100, 12, 0, 0, 0).unwrap();
    let ts2 = NsTime::from_yday_hms_ns(2026, 100, 12, 1, 0, 0).unwrap();
    let rec1 = build_ms2_at("XX", "STA1", "00", "BHZ", ts1);
    let rec2 = build_ms2_at("XX", "STA2", "00", "BHZ", ts2);

    assert!(archives.archive_record_at(&rec1, t0).unwrap());
    let t_mid = t0 + Duration::from_secs(5);
    assert!(archives.archive_record_at(&rec2, t_mid).unwrap());

    let expected_sds_1 = sds_dir.join("2026/XX/STA1/BHZ.D/XX.STA1.00.BHZ.D.2026.100");
    let expected_bud_1 = bud_dir.join("XX/STA1/STA1.XX.00.BHZ.2026.100");
    let expected_sds_2 = sds_dir.join("2026/XX/STA2/BHZ.D/XX.STA2.00.BHZ.D.2026.100");
    let expected_bud_2 = bud_dir.join("XX/STA2/STA2.XX.00.BHZ.2026.100");

    let open = archives.open_file_paths();
    assert_eq!(
        open,
        HashSet::from([
            expected_sds_1.clone(),
            expected_bud_1.clone(),
            expected_sds_2.clone(),
            expected_bud_2.clone(),
        ])
    );

    // close_idle_at closes STA1 (age 11s > 10s) while keeping STA2 (age 6s <= 10s).
    let closed = archives
        .close_idle_at(t0 + Duration::from_secs(11))
        .unwrap();
    assert_eq!(closed, 2);
    assert_eq!(
        archives.open_file_paths(),
        HashSet::from([expected_sds_2, expected_bud_2])
    );

    // shutdown drops all remaining open file paths.
    archives.shutdown().unwrap();
    assert!(archives.open_file_paths().is_empty());
}

#[test]
fn defaults_toml_loads_with_retention_disabled_and_default_purge_interval() {
    assert_eq!(DEFAULT_RETENTION_DAYS, 0);
    assert_eq!(DEFAULT_PURGE_INTERVAL_SECS, 3600);

    let toml_default = CrustArcTomlConfig::default();
    assert_eq!(toml_default.retention_days, 0);
    assert_eq!(toml_default.purge_interval_secs, 3600);

    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);
    let ctx = PluginContext::load_with_root(root, "crustarc").unwrap();
    let cfg = ArchiverRunConfig::from_plugin_context(&ctx).unwrap();

    assert_eq!(cfg.retention_days, 0);
    assert_eq!(cfg.purge_interval_secs, 3600);
    assert!(!cfg.has_retention_enabled());
    assert!(cfg.purge_targets().is_empty());
    assert_eq!(cfg.archives.len(), 1);
    assert_eq!(cfg.archives[0].retention_days, None);
    assert_eq!(cfg.effective_retention_days(&cfg.archives[0]), 0);
}

#[test]
fn global_retention_days_is_inherited_and_produces_matching_purge_targets() {
    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);
    fs::write(
        root.plugin_override_path("crustarc"),
        r#"
retention_days = 30
purge_interval_secs = 900

[[archives]]
layout = "sds"
path = "var/data/sds"

[[archives]]
layout = "bud"
path = "var/data/bud"
"#,
    )
    .unwrap();

    let ctx = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg = ArchiverRunConfig::from_plugin_context(&ctx).unwrap();

    assert_eq!(cfg.retention_days, 30);
    assert_eq!(cfg.purge_interval_secs, 900);
    assert!(cfg.has_retention_enabled());
    assert_eq!(cfg.archives.len(), 2);
    assert_eq!(cfg.effective_retention_days(&cfg.archives[0]), 30);
    assert_eq!(cfg.effective_retention_days(&cfg.archives[1]), 30);

    assert_eq!(
        cfg.purge_targets(),
        vec![
            PurgeTarget {
                layout: ArchiveLayout::Sds,
                base_dir: root.path().join("var/data/sds"),
                policy: RetentionPolicy::new(30),
            },
            PurgeTarget {
                layout: ArchiveLayout::Bud,
                base_dir: root.path().join("var/data/bud"),
                policy: RetentionPolicy::new(30),
            },
        ]
    );
}

#[test]
fn per_archive_retention_days_overrides_or_disables_global_retention() {
    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);
    fs::write(
        root.plugin_override_path("crustarc"),
        r#"
retention_days = 30

[[archives]]
layout = "sds"
path = "var/data/sds-inherited"

[[archives]]
layout = "bud"
path = "var/data/bud-disabled"
retention_days = 0

[[archives]]
layout = "dlog"
path = "var/data/dlog-short"
retention_days = 7
"#,
    )
    .unwrap();

    let ctx = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg = ArchiverRunConfig::from_plugin_context(&ctx).unwrap();

    assert!(cfg.has_retention_enabled());
    assert_eq!(cfg.archives.len(), 3);
    assert_eq!(cfg.archives[0].retention_days, None);
    assert_eq!(cfg.archives[1].retention_days, Some(0));
    assert_eq!(cfg.archives[2].retention_days, Some(7));

    assert_eq!(cfg.effective_retention_days(&cfg.archives[0]), 30);
    assert_eq!(cfg.effective_retention_days(&cfg.archives[1]), 0);
    assert_eq!(cfg.effective_retention_days(&cfg.archives[2]), 7);

    assert_eq!(
        cfg.purge_targets(),
        vec![
            PurgeTarget {
                layout: ArchiveLayout::Sds,
                base_dir: root.path().join("var/data/sds-inherited"),
                policy: RetentionPolicy::new(30),
            },
            PurgeTarget {
                layout: ArchiveLayout::Dlog,
                base_dir: root.path().join("var/data/dlog-short"),
                policy: RetentionPolicy::new(7),
            },
        ]
    );
}

#[test]
fn purge_interval_zero_allowed_when_disabled_and_rejected_when_enabled() {
    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);

    // 1. Disabled globally -> purge_interval_secs = 0 is allowed.
    fs::write(
        root.plugin_override_path("crustarc"),
        "retention_days = 0\npurge_interval_secs = 0\n",
    )
    .unwrap();
    let ctx_disabled = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg_disabled = ArchiverRunConfig::from_plugin_context(&ctx_disabled).unwrap();
    assert_eq!(cfg_disabled.purge_interval_secs, 0);
    assert!(!cfg_disabled.has_retention_enabled());

    // 2. Global retention_days > 0, but all [[archives]] override retention_days = 0 -> allowed.
    fs::write(
        root.plugin_override_path("crustarc"),
        r#"
retention_days = 30
purge_interval_secs = 0

[[archives]]
layout = "sds"
path = "var/data/sds"
retention_days = 0
"#,
    )
    .unwrap();
    let ctx_all_off = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let cfg_all_off = ArchiverRunConfig::from_plugin_context(&ctx_all_off).unwrap();
    assert_eq!(cfg_all_off.purge_interval_secs, 0);
    assert!(!cfg_all_off.has_retention_enabled());

    // 3. Global retention_days > 0 (inherited) with purge_interval_secs = 0 -> rejected.
    fs::write(
        root.plugin_override_path("crustarc"),
        "retention_days = 14\npurge_interval_secs = 0\n",
    )
    .unwrap();
    let ctx_global = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
    let err_global = ArchiverRunConfig::from_plugin_context(&ctx_global).unwrap_err();
    assert!(
        matches!(err_global, CrustArcError::Config(ref msg) if msg.contains("purge_interval_secs")),
        "expected Config error for global retention with purge_interval_secs = 0, got {err_global:?}"
    );

    // 4. Global retention_days = 0, per-archive retention_days > 0 with purge_interval_secs = 0 -> rejected.
    fs::write(
        root.plugin_override_path("crustarc"),
        r#"
retention_days = 0
purge_interval_secs = 0

[[archives]]
layout = "sds"
path = "var/data/sds"
retention_days = 7
"#,
    )
    .unwrap();
    let ctx_per_archive = PluginContext::load_with_root(root, "crustarc").unwrap();
    let err_per_archive = ArchiverRunConfig::from_plugin_context(&ctx_per_archive).unwrap_err();
    assert!(
        matches!(err_per_archive, CrustArcError::Config(ref msg) if msg.contains("purge_interval_secs")),
        "expected Config error for per-archive retention with purge_interval_secs = 0, got {err_per_archive:?}"
    );
}

#[test]
fn retention_days_one_is_rejected_globally_and_per_archive_while_zero_and_two_load() {
    let dir = TempDir::new().unwrap();
    let root = setup_crust_root(&dir);
    let load = |toml: String| {
        fs::write(root.plugin_override_path("crustarc"), toml).unwrap();
        let ctx = PluginContext::load_with_root(root.clone(), "crustarc").unwrap();
        ArchiverRunConfig::from_plugin_context(&ctx)
    };
    let global = |days: u64| format!("retention_days = {days}\n");
    let per_archive = |days: u64| {
        format!(
            "[[archives]]\nlayout = \"sds\"\npath = \"var/data/sds\"\nretention_days = {days}\n"
        )
    };

    for days in [0, 2] {
        assert_eq!(load(global(days)).unwrap().retention_days, days);
        let cfg = load(per_archive(days)).unwrap();
        assert_eq!(cfg.archives[0].retention_days, Some(days));
    }

    // Also rejected when every target overrides the global value: the file still says 1.
    let overridden = global(1) + &per_archive(7);
    for (toml, key) in [
        (global(1), "retention_days"),
        (per_archive(1), "[[archives]] retention_days"),
        (overridden, "retention_days"),
    ] {
        let err = load(toml).unwrap_err();
        assert!(
            matches!(err, CrustArcError::Config(ref msg) if msg.starts_with(key) && msg.contains("at least 2")),
            "expected Config error naming {key}, got {err:?}"
        );
    }
}
