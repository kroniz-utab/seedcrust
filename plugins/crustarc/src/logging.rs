use crust_config::ResolvedConfig;
use serde::Deserialize;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct LoggingSection {
    logging: LoggingLevel,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct LoggingLevel {
    level: Option<String>,
}

/// Extract `[logging].level` from a resolved CrustComP configuration, if present as a string.
pub fn extract_logging_level(resolved: &ResolvedConfig) -> Option<String> {
    resolved
        .deserialize::<LoggingSection>()
        .ok()
        .and_then(|section| section.logging.level)
}

/// Map standalone CLI `-v` flag count to a `tracing` level directive.
pub fn cli_level_for_verbose(verbose: u8) -> &'static str {
    match verbose {
        0 => "info",
        1 => "debug",
        _ => "trace",
    }
}

/// Build an [`EnvFilter`] honoring `RUST_LOG` when set and valid, then `fallback_directive`,
/// safely falling back to `"info"` when absent or unparseable.
pub fn build_env_filter(fallback_directive: Option<&str>) -> EnvFilter {
    build_env_filter_with_env(
        std::env::var("RUST_LOG").ok().as_deref(),
        fallback_directive,
    )
}

fn build_env_filter_with_env(
    rust_log_env: Option<&str>,
    fallback_directive: Option<&str>,
) -> EnvFilter {
    if let Some(raw_env) = rust_log_env
        && !raw_env.trim().is_empty()
        && let Ok(filter) = EnvFilter::try_new(raw_env.trim())
    {
        return filter;
    }
    if let Some(raw) = fallback_directive
        && let Some(filter) = parse_filter_directive(raw)
    {
        return filter;
    }
    default_info_filter()
}

fn parse_filter_directive(raw: &str) -> Option<EnvFilter> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    // Single-token `[logging].level` values must be valid level names (`trace`, `debug`, `info`,
    // `warn`, `error`, `off`); passing an arbitrary string to `EnvFilter::try_new` would treat
    // it as a target name filter and drop all other logs.
    if !trimmed.contains(['=', ',', '[']) {
        let level: LevelFilter = trimmed.parse().ok()?;
        return Some(EnvFilter::default().add_directive(level.into()));
    }
    EnvFilter::try_new(trimmed).ok()
}

fn default_info_filter() -> EnvFilter {
    EnvFilter::try_new("info")
        .unwrap_or_else(|_| EnvFilter::default().add_directive(LevelFilter::INFO.into()))
}

/// Initialize compact human-readable `tracing` output on `stderr` for standalone CLI mode.
pub fn init_cli_tracing(verbose: u8) {
    let filter = build_env_filter(Some(cli_level_for_verbose(verbose)));
    let _ = tracing_subscriber::fmt()
        .compact()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

/// Initialize JSON-formatted `tracing` output on `stderr` for CrustComP daemon mode.
pub fn init_daemon_tracing(level: Option<&str>) {
    let filter = build_env_filter(level);
    let _ = tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io;
    use std::sync::{Arc, Mutex};

    use crust_config::{CliOverride, CrustRoot, ResolveRequest, init_root, resolve_config};
    use tempfile::TempDir;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    struct BufWriter(Arc<Mutex<Vec<u8>>>);

    impl io::Write for BufWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut guard = self.0.lock().expect("buf lock");
            guard.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SharedBuf {
        type Writer = BufWriter;
        fn make_writer(&'a self) -> Self::Writer {
            BufWriter(Arc::clone(&self.0))
        }
    }

    #[test]
    fn cli_verbose_maps_to_expected_levels() {
        assert_eq!(cli_level_for_verbose(0), "info");
        assert_eq!(cli_level_for_verbose(1), "debug");
        assert_eq!(cli_level_for_verbose(2), "trace");
        assert_eq!(cli_level_for_verbose(5), "trace");
    }

    #[test]
    fn filter_handles_valid_invalid_and_empty_directives_without_panic() {
        for valid in [
            "trace",
            "debug",
            "info",
            "warn",
            "error",
            "INFO",
            "info,crust_recordstream=debug",
        ] {
            let filter = build_env_filter_with_env(None, Some(valid));
            assert!(
                !filter.to_string().is_empty(),
                "expected non-empty filter for {valid}"
            );
        }

        for invalid in ["bogus_level", "target=not_a_level", "", "   ", "[invalid"] {
            let filter = build_env_filter_with_env(None, Some(invalid));
            assert_eq!(
                filter.to_string(),
                "info",
                "expected fallback to info for {invalid:?}"
            );
        }

        assert_eq!(build_env_filter_with_env(None, None).to_string(), "info");
    }

    #[test]
    fn extract_logging_level_respects_overrides_and_rejects_non_string() {
        let dir = TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        init_root(&root).unwrap();
        fs::create_dir_all(root.plugins_dir().join("crustarc")).unwrap();
        fs::copy(
            concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
            root.plugin_defaults_path("crustarc"),
        )
        .unwrap();

        let default_cfg = resolve_config(&root, &ResolveRequest::new("crustarc")).unwrap();
        assert_eq!(extract_logging_level(&default_cfg).as_deref(), Some("info"));

        let overridden = resolve_config(
            &root,
            &ResolveRequest::new("crustarc")
                .with_overrides(vec![CliOverride::parse("logging.level=debug").unwrap()]),
        )
        .unwrap();
        assert_eq!(extract_logging_level(&overridden).as_deref(), Some("debug"));

        fs::write(
            root.plugin_override_path("crustarc"),
            "[logging]\nlevel = 42\n",
        )
        .unwrap();
        let bad_type = resolve_config(&root, &ResolveRequest::new("crustarc")).unwrap();
        assert_eq!(extract_logging_level(&bad_type), None);
    }

    #[test]
    fn repeated_try_init_calls_do_not_panic() {
        init_cli_tracing(0);
        init_cli_tracing(1);
        init_cli_tracing(2);
        init_daemon_tracing(Some("debug"));
        init_daemon_tracing(Some("invalid_level"));
        init_daemon_tracing(None);
    }

    #[test]
    fn json_subscriber_respects_invalid_level_fallback_to_info() {
        let buf = SharedBuf::default();
        let filter = build_env_filter_with_env(None, Some("not_a_level"));
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .with_writer(buf.clone())
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            tracing::debug!("dropped debug");
            tracing::info!("kept info");
            tracing::warn!("kept warn");
        });

        let out = String::from_utf8(buf.0.lock().expect("lock").clone()).expect("utf8");
        assert!(!out.contains("dropped debug"));
        assert!(out.contains("kept info"));
        assert!(out.contains("kept warn"));
        for line in out.lines() {
            let val: serde_json::Value = serde_json::from_str(line).expect("valid json line");
            assert!(val.get("level").is_some());
        }
    }
}
