use std::env;
use std::path::PathBuf;

fn main() {
    println!("cargo:rustc-check-cfg=cfg(has_seedlink_plugin_oracle)");
    println!("cargo:rerun-if-env-changed=SEEDLINK_ORACLE_DIR");
    println!("cargo:rerun-if-changed=csrc/plugin_oracle_wrappers.c");

    let oracle_dir = env::var_os("SEEDLINK_ORACLE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../reference/seedlink")
        });

    let plugin_c = oracle_dir.join("libs/plugin/plugin.c");
    let plugin_h = oracle_dir.join("libs/plugin/plugin.h");
    let seedutil_c = oracle_dir.join("plugins/mseedscan_plugin/seedutil.c");
    let seedutil_h = oracle_dir.join("plugins/mseedscan_plugin/seedutil.h");

    if !plugin_c.exists() || !plugin_h.exists() || !seedutil_c.exists() || !seedutil_h.exists() {
        println!(
            "cargo:warning=seedlink oracle directory not found at {}; skipping C fd-63/seedutil oracle build",
            oracle_dir.display()
        );
        return;
    }

    let mut build = cc::Build::new();
    build
        .include(oracle_dir.join("libs/plugin"))
        .include(oracle_dir.join("plugins/mseedscan_plugin"))
        .warnings(false)
        .file(&plugin_c)
        .file(&seedutil_c)
        .file("csrc/plugin_oracle_wrappers.c");
    build.compile("plugin_oracle_c");

    println!("cargo:rustc-cfg=has_seedlink_plugin_oracle");
}
