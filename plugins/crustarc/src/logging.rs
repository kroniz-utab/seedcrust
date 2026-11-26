pub use crust_logging::{build_env_filter, extract_logging_level, init_daemon_tracing};

/// Map standalone CLI `-v` flag count to a `tracing` level directive.
pub fn cli_level_for_verbose(verbose: u8) -> &'static str {
    match verbose {
        0 => "info",
        1 => "debug",
        _ => "trace",
    }
}

/// Initialize compact human-readable `tracing` output on `stderr` for standalone CLI mode.
pub fn init_cli_tracing(verbose: u8) {
    crust_logging::init_compact_tracing(Some(cli_level_for_verbose(verbose)));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_verbose_maps_to_expected_levels() {
        assert_eq!(cli_level_for_verbose(0), "info");
        assert_eq!(cli_level_for_verbose(1), "debug");
        assert_eq!(cli_level_for_verbose(2), "trace");
        assert_eq!(cli_level_for_verbose(5), "trace");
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
}
