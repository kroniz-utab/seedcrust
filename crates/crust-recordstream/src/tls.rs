use std::fs::{self, File};
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::CertificateDer;

use crate::error::RecordStreamError;

const KNOWN_CA_FILES: &[&str] = &[
    "/etc/ssl/cert.pem",
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/pki/tls/cacert.pem",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
];

/// TLS trust and timeout configuration for `slinks://` SeedLink connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsClientOptions {
    /// Explicit PEM file containing trusted root CA certificate(s).
    pub ca_cert_file: Option<PathBuf>,
    /// Explicit directory of PEM CA certificate files (unparsable files are skipped cleanly).
    pub ca_cert_dir: Option<PathBuf>,
    /// In-memory PEM CA certificate bytes (useful for embedded CAs and tests).
    pub ca_pem: Option<Vec<u8>>,
    /// Fall back to system CA bundles when no explicit CA source is specified.
    pub use_native_roots: bool,
    /// Check `LIBSLINK_CA_CERT_FILE` / `LIBSLINK_CA_CERT_PATH` environment variables when explicit
    /// file/dir fields are unset.
    pub use_libslink_env: bool,
    /// Deadline bounding the TLS handshake against silent peers.
    pub handshake_timeout: Duration,
    /// Optional TLS SNI / certificate hostname override.
    pub server_name_override: Option<String>,
}

impl Default for TlsClientOptions {
    fn default() -> Self {
        Self {
            ca_cert_file: None,
            ca_cert_dir: None,
            ca_pem: None,
            use_native_roots: true,
            use_libslink_env: true,
            handshake_timeout: Duration::from_secs(10),
            server_name_override: None,
        }
    }
}

/// Build a `rustls::ClientConfig` from [`TlsClientOptions`], returning `(config, skipped_files)`.
pub fn build_rustls_client_config(
    opts: &TlsClientOptions,
) -> Result<(Arc<ClientConfig>, usize), RecordStreamError> {
    let mut store = RootCertStore::empty();
    let mut loaded = 0usize;
    let mut skipped = 0usize;

    if let Some(pem) = &opts.ca_pem {
        loaded += load_certs_from_bytes(pem, &mut store)?;
    }

    let env_file = if opts.use_libslink_env && opts.ca_cert_file.is_none() {
        std::env::var_os("LIBSLINK_CA_CERT_FILE").map(PathBuf::from)
    } else {
        None
    };
    let env_dir = if opts.use_libslink_env && opts.ca_cert_dir.is_none() {
        std::env::var_os("LIBSLINK_CA_CERT_PATH").map(PathBuf::from)
    } else {
        None
    };

    if let Some(file_path) = opts.ca_cert_file.as_ref().or(env_file.as_ref()) {
        loaded += load_certs_from_file(file_path, &mut store)?;
    }

    if let Some(dir_path) = opts.ca_cert_dir.as_ref().or(env_dir.as_ref()) {
        let (dir_loaded, dir_skipped) = load_certs_from_dir(dir_path, &mut store)?;
        loaded += dir_loaded;
        skipped += dir_skipped;
    }

    let explicit_source = opts.ca_pem.is_some()
        || opts.ca_cert_file.is_some()
        || opts.ca_cert_dir.is_some()
        || env_file.is_some()
        || env_dir.is_some();

    if !explicit_source && opts.use_native_roots {
        for candidate in KNOWN_CA_FILES {
            let p = Path::new(candidate);
            if p.is_file()
                && let Ok(n) = load_certs_from_file(p, &mut store)
            {
                loaded += n;
                if loaded > 0 {
                    break;
                }
            }
        }
    }

    if loaded == 0 {
        return Err(RecordStreamError::TlsConfig(
            "no trusted CA certificates loaded".into(),
        ));
    }

    let cfg =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| RecordStreamError::TlsConfig(e.to_string()))?
            .with_root_certificates(store)
            .with_no_client_auth();

    Ok((Arc::new(cfg), skipped))
}

fn load_certs_from_bytes(
    pem: &[u8],
    store: &mut RootCertStore,
) -> Result<usize, RecordStreamError> {
    let mut reader = BufReader::new(pem);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| RecordStreamError::TlsConfig(format!("invalid PEM certificate: {e}")))?;
    let (added, _ignored) = store.add_parsable_certificates(certs);
    Ok(added)
}

fn load_certs_from_file(
    path: &Path,
    store: &mut RootCertStore,
) -> Result<usize, RecordStreamError> {
    let file = File::open(path).map_err(|e| {
        RecordStreamError::TlsConfig(format!("cannot open CA file '{}': {e}", path.display()))
    })?;
    let mut reader = BufReader::new(file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            RecordStreamError::TlsConfig(format!(
                "invalid PEM in CA file '{}': {e}",
                path.display()
            ))
        })?;
    let (added, _ignored) = store.add_parsable_certificates(certs);
    Ok(added)
}

fn load_certs_from_dir(
    dir: &Path,
    store: &mut RootCertStore,
) -> Result<(usize, usize), RecordStreamError> {
    let entries = fs::read_dir(dir).map_err(|e| {
        RecordStreamError::TlsConfig(format!("cannot read CA directory '{}': {e}", dir.display()))
    })?;

    let mut paths: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|entry| entry.path()))
        .filter(|p| p.is_file())
        .collect();
    paths.sort();

    let mut added_total = 0usize;
    let mut skipped_files = 0usize;
    for path in paths {
        match load_certs_from_file(&path, store) {
            Ok(n) if n > 0 => added_total += n,
            _ => skipped_files += 1,
        }
    }

    Ok((added_total, skipped_files))
}
