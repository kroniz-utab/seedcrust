use std::env;
use std::path::PathBuf;

fn main() {
    println!("cargo:rustc-check-cfg=cfg(has_libslink_oracle)");
    println!("cargo:rerun-if-env-changed=LIBSLINK_ORACLE_DIR");
    println!("cargo:rerun-if-changed=csrc/slink_oracle_wrappers.c");

    let oracle_dir = env::var_os("LIBSLINK_ORACLE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../reference/libslink")
        });

    if !oracle_dir.join("libslink.h").exists()
        || !oracle_dir.join("globmatch.c").exists()
        || !oracle_dir.join("genutils.c").exists()
    {
        println!(
            "cargo:warning=libslink oracle directory not found at {}; skipping C differential oracle build",
            oracle_dir.display()
        );
        return;
    }

    let c_units = ["globmatch.c", "genutils.c", "payload.c"];

    let mut build = cc::Build::new();
    build.include(&oracle_dir).warnings(false);
    for unit in c_units {
        build.file(oracle_dir.join(unit));
    }
    build.file("csrc/slink_oracle_wrappers.c");
    build.compile("slink_oracle_c");

    println!("cargo:rustc-cfg=has_libslink_oracle");
}
