#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::Command;

#[test]
fn version_flag_prints_and_exits_without_starting() {
    // A root that does not exist: starting the daemon would create it.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("root");
    let out = Command::new(env!("CARGO_BIN_EXE_crust-watcher"))
        .arg("--version")
        .env("CRUSTCOMP_ROOT", &root)
        .output()
        .expect("run crust-watcher");
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        format!("crust-watcher {}", env!("CARGO_PKG_VERSION"))
    );
    assert!(!root.exists());
}
