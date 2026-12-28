#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use crust_config::{CrustRoot, init_root};
use crust_marketplace::{
    MarketplaceCatalog, MarketplaceError, PluginManifest, add_marketplace, install_target,
    list_installed_plugins,
};
use tempfile::TempDir;
use tokio::net::TcpListener;

const PLUGINS: [&str; 4] = ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"];

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust dir")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

fn find_crustcomp_bin() -> PathBuf {
    if let Ok(explicit) = std::env::var("CRUSTCOMP_BIN") {
        let p = PathBuf::from(explicit);
        if p.is_file() {
            return p;
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join("crustcomp");
            if cand.is_file() {
                return cand;
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let cand = PathBuf::from(home).join(".local/bin/crustcomp");
        if cand.is_file() {
            return cand;
        }
    }
    panic!("crustcomp binary not found in CRUSTCOMP_BIN, PATH, or ~/.local/bin");
}

fn stage_release_stub_target(target_dir: &Path) {
    let release_dir = target_dir.join("release");
    fs::create_dir_all(&release_dir).expect("create staged release dir");
    // This test binary: built by the same toolchain that the script is told about.
    let stub = std::env::current_exe().expect("test binary");
    for plugin in PLUGINS {
        fs::copy(&stub, release_dir.join(plugin)).expect("copy ELF stub binary");
    }
}

/// `--target` and `--rust-copyright` of this toolchain, which built the binaries under test.
fn host_build_args() -> [String; 4] {
    let rustc = |args: &[&str]| {
        let out = Command::new("rustc").args(args).output().expect("rustc");
        String::from_utf8(out.stdout).expect("utf-8")
    };
    let version = rustc(&["-vV"]);
    let host = version
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .expect("host triple");
    let sysroot = rustc(&["--print", "sysroot"]);
    [
        "--target".into(),
        host.into(),
        "--rust-copyright".into(),
        format!("{}/share/doc/rust/COPYRIGHT-library.html", sysroot.trim()),
    ]
}

fn run_package_script(
    ws: &Path,
    crustcomp: &Path,
    target_dir: &Path,
    args: &[&str],
) -> std::process::Output {
    Command::new("bash")
        .arg(ws.join("scripts/package-marketplace.sh"))
        .args(args)
        .args(host_build_args())
        .env("CRUSTCOMP_BIN", crustcomp)
        .env("CARGO_TARGET_DIR", target_dir)
        .output()
        .expect("execute scripts/package-marketplace.sh")
}

#[test]
fn package_script_refuses_prebuilt_binaries_of_an_unknown_or_other_build() {
    let ws = workspace_root();
    let crustcomp = find_crustcomp_bin();
    let tmp = TempDir::new().expect("tempdir");
    let target_dir = tmp.path().join("target");
    stage_release_stub_target(&target_dir);
    let [_, host, _, copyright] = host_build_args();
    let musl = host.replace("-gnu", "-musl");
    let source = ws
        .join("scripts/package-marketplace.sh")
        .display()
        .to_string();
    for (args, reason) in [
        (vec![], "pass --target"),
        (
            vec!["--target", &host, "--rust-copyright", &source],
            "not the Rust standard library",
        ),
        (
            vec!["--target", &musl, "--rust-copyright", &copyright],
            "gnu binary, not a",
        ),
    ] {
        let out = Command::new("bash")
            .arg(ws.join("scripts/package-marketplace.sh"))
            .arg("--skip-build")
            .arg("--output")
            .arg(tmp.path().join("marketplace.toml"))
            .arg("--dist-dir")
            .arg(tmp.path().join("dist"))
            .args(args)
            .env("CRUSTCOMP_BIN", &crustcomp)
            .env("CARGO_TARGET_DIR", &target_dir)
            .output()
            .expect("execute scripts/package-marketplace.sh");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && err.contains(reason), "{err}");
        assert!(
            !tmp.path()
                .join("marketplace.toml")
                .try_exists()
                .expect("stat")
        );
    }
}

#[test]
fn package_script_default_emits_relative_dist_paths_and_installs_via_directory() {
    let ws = workspace_root();
    let crustcomp = find_crustcomp_bin();
    let tmp = TempDir::new().expect("tempdir");
    let target_dir = tmp.path().join("target");
    stage_release_stub_target(&target_dir);

    let mkt_dir = tmp.path().join("mkt");
    fs::create_dir_all(&mkt_dir).expect("create mkt dir");
    let manifest_out = mkt_dir.join("marketplace.toml");
    let dist_dir = mkt_dir.join("dist");

    let output = run_package_script(
        &ws,
        &crustcomp,
        &target_dir,
        &[
            "--skip-build",
            "--output",
            manifest_out.to_str().expect("utf-8 manifest path"),
            "--dist-dir",
            dist_dir.to_str().expect("utf-8 dist path"),
        ],
    );
    assert!(
        output.status.success(),
        "package-marketplace.sh failed ({}):\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let raw = fs::read_to_string(&manifest_out).expect("read generated marketplace.toml");
    let catalog =
        MarketplaceCatalog::from_toml_str(&manifest_out, &raw).expect("parse marketplace.toml");

    for name in PLUGINS {
        let m_path = ws.join("plugins").join(name).join("plugin.toml");
        let m_raw = fs::read_to_string(&m_path).expect("read plugin.toml");
        let manifest = PluginManifest::from_toml_str(&m_path, &m_raw).expect("parse plugin.toml");
        let entry = catalog
            .find_plugin(name)
            .unwrap_or_else(|| panic!("missing plugin {name}"));
        assert_eq!(
            entry.archive,
            format!("dist/{name}-{}.tar.zst", manifest.version)
        );
    }

    let root_dir = tmp.path().join("root");
    let root = CrustRoot::from_path(&root_dir).expect("crust root");
    init_root(&root).expect("init root");
    add_marketplace(
        &root,
        "seedcrust",
        mkt_dir.to_str().expect("utf-8 mkt path"),
    )
    .expect("add directory marketplace");
    let installed = install_target(&root, "acquisition@seedcrust", true, false)
        .expect("install acquisition bundle from directory marketplace");
    assert_eq!(installed.len(), 3);
    for name in &PLUGINS[..3] {
        for file in ["LICENSE", "NOTICE", "THIRD-PARTY-LICENSES.txt"] {
            let path = root.plugins_dir().join(name).join(file);
            let text = fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert!(!text.trim_ascii().is_empty(), "empty {}", path.display());
        }
    }
    assert_eq!(
        list_installed_plugins(&root).expect("list installed").len(),
        3
    );
}

fn generate_ed25519_signing_key(path: &Path) {
    let out = Command::new("openssl")
        .args(["genpkey", "-algorithm", "ED25519", "-out"])
        .arg(path)
        .output()
        .expect("execute openssl genpkey");
    assert!(
        out.status.success(),
        "openssl genpkey failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn package_script_archive_base_url_normalizes_trailing_slash_and_verifies_signed_archives() {
    let ws = workspace_root();
    let crustcomp = find_crustcomp_bin();
    let tmp = TempDir::new().expect("tempdir");
    let target_dir = tmp.path().join("target");
    stage_release_stub_target(&target_dir);

    let sign_key = tmp.path().join("sign.pem");
    generate_ed25519_signing_key(&sign_key);

    let dist_dir = tmp.path().join("dist");
    for (idx, base_url) in [
        "https://github.com/kroniz-utab/seedcrust/releases/download/v0.1.0/",
        "https://github.com/kroniz-utab/seedcrust/releases/download/v0.1.0",
    ]
    .iter()
    .enumerate()
    {
        let manifest_out = tmp.path().join(format!("marketplace-{idx}.toml"));
        let output = run_package_script(
            &ws,
            &crustcomp,
            &target_dir,
            &[
                "--skip-build",
                "--sign-key",
                sign_key.to_str().expect("utf-8 sign key path"),
                "--archive-base-url",
                base_url,
                "--output",
                manifest_out.to_str().expect("utf-8 manifest path"),
                "--dist-dir",
                dist_dir.to_str().expect("utf-8 dist path"),
            ],
        );
        assert!(
            output.status.success(),
            "package-marketplace.sh with --archive-base-url {base_url} failed ({}):\nstdout: {}\nstderr: {}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        let raw = fs::read_to_string(&manifest_out).expect("read generated marketplace.toml");
        let catalog =
            MarketplaceCatalog::from_toml_str(&manifest_out, &raw).expect("parse marketplace.toml");
        let pub_key = catalog
            .marketplace
            .public_key
            .as_deref()
            .expect("marketplace public_key");
        assert_eq!(pub_key.len(), 64);
        assert!(pub_key.bytes().all(|b| b.is_ascii_hexdigit()));

        for name in PLUGINS {
            let m_path = ws.join("plugins").join(name).join("plugin.toml");
            let m_raw = fs::read_to_string(&m_path).expect("read plugin.toml");
            let manifest =
                PluginManifest::from_toml_str(&m_path, &m_raw).expect("parse plugin.toml");
            let entry = catalog
                .find_plugin(name)
                .unwrap_or_else(|| panic!("missing plugin {name}"));
            assert_eq!(
                entry.archive,
                format!(
                    "https://github.com/kroniz-utab/seedcrust/releases/download/v0.1.0/{name}-{}.tar.zst",
                    manifest.version
                )
            );
            let sig = entry.signature.as_deref().expect("plugin signature");
            assert_eq!(sig.len(), 128);
            assert!(sig.bytes().all(|b| b.is_ascii_hexdigit()));
        }
    }

    let invalid_out = tmp.path().join("marketplace-invalid.toml");
    let bad = run_package_script(
        &ws,
        &crustcomp,
        &target_dir,
        &[
            "--skip-build",
            "--archive-base-url",
            "ftp://example.com/releases",
            "--output",
            invalid_out.to_str().expect("utf-8 manifest path"),
            "--dist-dir",
            dist_dir.to_str().expect("utf-8 dist path"),
        ],
    );
    assert!(
        !bad.status.success(),
        "expected invalid ftp:// archive base URL to be rejected"
    );
}

#[derive(Clone)]
struct MockReleaseServerState {
    manifest_path: Arc<PathBuf>,
    dist_dir: Arc<PathBuf>,
}

async fn serve_marketplace_toml(State(state): State<MockReleaseServerState>) -> impl IntoResponse {
    match fs::read(state.manifest_path.as_ref()) {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn serve_release_asset(
    State(state): State<MockReleaseServerState>,
    AxumPath(filename): AxumPath<String>,
) -> impl IntoResponse {
    if filename.contains('/') || filename.contains("..") {
        return StatusCode::NOT_FOUND.into_response();
    }
    match fs::read(state.dist_dir.join(&filename)) {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn serve_not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_marketplace_install_with_archive_base_url_avoids_404() {
    let ws = workspace_root();
    let crustcomp = find_crustcomp_bin();
    let tmp = TempDir::new().expect("tempdir");
    let target_dir = tmp.path().join("target");
    stage_release_stub_target(&target_dir);

    let sign_key = tmp.path().join("sign.pem");
    generate_ed25519_signing_key(&sign_key);

    let manifest_path = tmp.path().join("marketplace.toml");
    let dist_dir = tmp.path().join("dist");

    let state = MockReleaseServerState {
        manifest_path: Arc::new(manifest_path.clone()),
        dist_dir: Arc::new(dist_dir.clone()),
    };
    let app = Router::new()
        .route(
            "/releases/v0.1.0/marketplace.toml",
            get(serve_marketplace_toml),
        )
        .route(
            "/raw/development/marketplace.toml",
            get(serve_marketplace_toml),
        )
        .route("/releases/v0.1.0/dist/{*rest}", get(serve_not_found))
        .route("/raw/development/dist/{*rest}", get(serve_not_found))
        .route("/releases/v0.1.0/{filename}", get(serve_release_asset))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock HTTP listener");
    let addr = listener.local_addr().expect("mock listener addr");
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Negative case: relative dist/*.tar.zst causes 404 under flat HTTP release/raw URLs.
    let rel_output = run_package_script(
        &ws,
        &crustcomp,
        &target_dir,
        &[
            "--skip-build",
            "--output",
            manifest_path.to_str().expect("utf-8 manifest path"),
            "--dist-dir",
            dist_dir.to_str().expect("utf-8 dist path"),
        ],
    );
    assert!(
        rel_output.status.success(),
        "relative packaging failed: {}",
        String::from_utf8_lossy(&rel_output.stderr)
    );

    let rel_root_dir = tmp.path().join("root-relative-404");
    let rel_source = format!("http://{addr}/releases/v0.1.0");
    let rel_res = tokio::task::spawn_blocking(move || {
        let root = CrustRoot::from_path(&rel_root_dir).expect("crust root");
        init_root(&root).expect("init root");
        add_marketplace(&root, "seedcrust", &rel_source).expect("add http marketplace");
        install_target(&root, "seedcrust@seedcrust", false, false)
    })
    .await
    .expect("join blocking relative install");
    assert!(
        matches!(rel_res, Err(MarketplaceError::FetchFailed { .. })),
        "expected relative dist/*.tar.zst over flat HTTP to fail with FetchFailed (404), got: {rel_res:?}"
    );

    // Positive case: --archive-base-url emits reachable flat asset URLs with Ed25519 signatures.
    let base_url = format!("http://{addr}/releases/v0.1.0");
    let url_output = run_package_script(
        &ws,
        &crustcomp,
        &target_dir,
        &[
            "--skip-build",
            "--sign-key",
            sign_key.to_str().expect("utf-8 sign key path"),
            "--archive-base-url",
            &base_url,
            "--output",
            manifest_path.to_str().expect("utf-8 manifest path"),
            "--dist-dir",
            dist_dir.to_str().expect("utf-8 dist path"),
        ],
    );
    assert!(
        url_output.status.success(),
        "archive-base-url packaging failed: {}",
        String::from_utf8_lossy(&url_output.stderr)
    );

    for (label, source) in [
        ("release-http", format!("http://{addr}/releases/v0.1.0")),
        ("raw-branch-http", format!("http://{addr}/raw/development")),
    ] {
        let root_dir = tmp.path().join(format!("root-{label}"));
        let (installed, listed) = tokio::task::spawn_blocking(move || {
            let root = CrustRoot::from_path(&root_dir).expect("crust root");
            init_root(&root).expect("init root");
            add_marketplace(&root, "seedcrust", &source).expect("add http marketplace");
            let installed = install_target(&root, "acquisition@seedcrust", true, false)
                .expect("install acquisition bundle over HTTP");
            let listed = list_installed_plugins(&root).expect("list installed");
            (installed, listed)
        })
        .await
        .expect("join blocking HTTP install");
        assert_eq!(
            installed.len(),
            3,
            "expected 3 installed plugins for {label}"
        );
        assert_eq!(listed.len(), 3, "expected 3 persisted plugins for {label}");
    }

    server_task.abort();
}

#[test]
fn readme_documents_reachable_release_marketplace_url() {
    let ws = workspace_root();
    let readme = fs::read_to_string(ws.join("README.md")).expect("read README.md");
    assert!(
        !readme.contains("crustcomp marketplace add seedcrust https://raw.githubusercontent.com/kroniz-utab/seedcrust/development"),
        "README.md still recommends the 404 raw.githubusercontent.com development URL"
    );
    assert!(
        readme.contains("https://github.com/kroniz-utab/seedcrust/releases/"),
        "README.md must document a reachable GitHub Releases marketplace URL"
    );
    assert!(
        readme.contains("--archive-base-url"),
        "README.md must document scripts/package-marketplace.sh --archive-base-url for releases"
    );
}
