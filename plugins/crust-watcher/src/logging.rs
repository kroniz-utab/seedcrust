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

/// Initialize JSON-formatted `tracing` output on `stderr` for `crust-watcher` daemon mode.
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

    use crust_config::{CliOverride, CrustRoot, ResolveRequest, init_root, resolve_config};
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn filter_handles_valid_invalid_and_empty_directives_without_panic() {
        for valid in [
            "trace",
            "debug",
            "info",
            "warn",
            "error",
            "info,crust_watcher=debug",
        ] {
            let filter = build_env_filter_with_env(None, Some(valid));
            assert!(!filter.to_string().is_empty());
        }

        for invalid in ["bogus_level", "crust_watcher=bad", "", "   ", "[invalid"] {
            let filter = build_env_filter_with_env(None, Some(invalid));
            assert_eq!(filter.to_string(), "info");
        }

        assert_eq!(build_env_filter_with_env(None, None).to_string(), "info");
    }

    #[test]
    fn extract_logging_level_reads_defaults_and_override() {
        let dir = TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        init_root(&root).unwrap();
        fs::create_dir_all(root.plugins_dir().join("crust-watcher")).unwrap();
        fs::copy(
            concat!(env!("CARGO_MANIFEST_DIR"), "/defaults.toml"),
            root.plugin_defaults_path("crust-watcher"),
        )
        .unwrap();

        let default_cfg = resolve_config(&root, &ResolveRequest::new("crust-watcher")).unwrap();
        assert_eq!(extract_logging_level(&default_cfg).as_deref(), Some("info"));

        let overridden = resolve_config(
            &root,
            &ResolveRequest::new("crust-watcher")
                .with_overrides(vec![CliOverride::parse("logging.level=warn").unwrap()]),
        )
        .unwrap();
        assert_eq!(extract_logging_level(&overridden).as_deref(), Some("warn"));
    }

    #[test]
    fn repeated_try_init_calls_do_not_panic() {
        init_daemon_tracing(Some("debug"));
        init_daemon_tracing(Some("invalid"));
        init_daemon_tracing(None);
    }
}
