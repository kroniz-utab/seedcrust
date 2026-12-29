use std::env;
use std::path::PathBuf;

fn main() {
    println!("cargo:rustc-check-cfg=cfg(has_libmseed_oracle)");
    println!("cargo:rerun-if-env-changed=LIBMSEED_ORACLE_DIR");
    println!("cargo:rerun-if-changed=csrc/oracle_wrappers.c");

    let oracle_dir = env::var_os("LIBMSEED_ORACLE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../../../seiscomp/src/system/libs/3rd-party/libmseed")
        });

    if !oracle_dir.join("libmseed.h").exists() {
        println!(
            "cargo:warning=libmseed oracle directory not found at {}; skipping C differential oracle build",
            oracle_dir.display()
        );
        return;
    }

    let c_units = [
        "crc32c.c",
        "lookup.c",
        "packdata.c",
        "unpackdata.c",
        "genutils.c",
        "gmtime64.c",
        "parseutils.c",
        "unpack.c",
        "pack.c",
        "msrutils.c",
        "extraheaders.c",
        "yyjson.c",
        "logging.c",
    ];

    let mut build = cc::Build::new();
    build.include(&oracle_dir).warnings(false);
    for unit in c_units {
        build.file(oracle_dir.join(unit));
    }
    build.file("csrc/oracle_wrappers.c");
    build.compile("mseed_oracle_c");

    println!("cargo:rustc-cfg=has_libmseed_oracle");
}
