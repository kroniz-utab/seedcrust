use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use crust_config::CliOverride;
use crust_recordstream::{
    BackoffPolicy, RecordStreamConfig, StateFileFormat, StreamEndpoint, parse_stream_uri,
};
use crust_slink_proto::StreamConfig;

use crate::archive::{
    ArchiveLayout, ArchiveTarget, BUFFER_BLOCK_BYTES, DEFAULT_BUFFER_BLOCKS,
    DEFAULT_IDLE_TIMEOUT_SECS, DEFAULT_OVERLAP_SECS, OverlapFilterConfig,
};
use crate::config::{
    ArchiverRunConfig, DEFAULT_IDLE_FLUSH_SECS, DEFAULT_NETWORK_TIMEOUT_SECS,
    DEFAULT_RECONNECT_DELAY_SECS, DEFAULT_RETENTION_DAYS, DEFAULT_SYNC_INTERVAL_SECS,
    SignatureMode, SyncMode, build_tls_options, parse_auth_string, parse_slarchive_host_port,
    parse_state_format, parse_stream_list_file, parse_stream_list_str, split_selectors,
};
use crate::error::CrustArcError;

/// Top-level CLI execution mode.
#[derive(Debug)]
pub enum CliMode {
    PrintVersion,
    PrintHelp,
    Daemon {
        root: Option<PathBuf>,
        set_overrides: Vec<CliOverride>,
    },
    Standalone(Box<ArchiverRunConfig>),
}

/// Parse command-line arguments into either CrustComP Daemon mode or `slarchive`-compatible CLI mode.
pub fn parse_args<I, S>(args: I) -> Result<CliMode, CrustArcError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let argv: Vec<String> = args.into_iter().map(|s| s.as_ref().to_string()).collect();

    if argv.len() <= 1 {
        return Ok(CliMode::Daemon {
            root: None,
            set_overrides: Vec::new(),
        });
    }

    // Detect CrustComP daemon flags (--daemon, --root, --set)
    let first = &argv[1];
    if first == "--daemon" || first == "--root" || first == "--set" {
        return parse_daemon_args(&argv[1..]);
    }

    parse_standalone_args(&argv[1..])
}

fn parse_daemon_args(args: &[String]) -> Result<CliMode, CrustArcError> {
    let mut root = None;
    let mut set_overrides = Vec::new();
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--daemon" => i += 1,
            "--root" => {
                let val = next_val(args, i, "--root")?;
                root = Some(PathBuf::from(val));
                i += 2;
            }
            "--set" => {
                let val = next_val(args, i, "--set")?;
                let ov = CliOverride::parse(val)
                    .map_err(|e| CrustArcError::InvalidArgument(e.to_string()))?;
                set_overrides.push(ov);
                i += 2;
            }
            other => {
                return Err(CrustArcError::InvalidArgument(format!(
                    "unexpected daemon flag '{other}'"
                )));
            }
        }
    }
    Ok(CliMode::Daemon {
        root,
        set_overrides,
    })
}

fn parse_standalone_args(args: &[String]) -> Result<CliMode, CrustArcError> {
    let mut verbose: u8 = 0;
    let mut print_packets: u8 = 0;
    let mut dialup = false;
    let mut batch_mode = false;
    let mut net_timeout_secs = DEFAULT_NETWORK_TIMEOUT_SECS;
    let mut reconnect_delay_secs = DEFAULT_RECONNECT_DELAY_SECS;
    let mut keepalive_secs: u64 = 0;
    let mut idle_timeout_secs = DEFAULT_IDLE_TIMEOUT_SECS;
    let mut max_open_files: Option<usize> = None;
    let mut buffer_blocks = DEFAULT_BUFFER_BLOCKS;
    let mut initial_overlap_secs: Option<i64> = None;
    let mut continuous_overlap_secs: Option<i64> = None;
    let mut selectors_raw: Option<String> = None;
    let mut stream_file: Option<PathBuf> = None;
    let mut multiselect: Option<String> = None;
    let mut start_time: Option<String> = None;
    let mut end_time: Option<String> = None;
    let mut state_arg: Option<String> = None;
    let mut state_format = StateFileFormat::V2;
    let mut archives: Vec<ArchiveTarget> = Vec::new();
    let mut target_addr: Option<String> = None;
    let mut host_flag: Option<String> = None;
    let mut port_flag: Option<u16> = None;
    let mut auth_raw: Option<String> = None;
    let mut tls_ca_file: Option<PathBuf> = None;
    let mut tls_ca_dir: Option<PathBuf> = None;
    let mut tls_server_name: Option<String> = None;
    let mut backfill_uri: Option<String> = None;
    let mut sig_mode = SignatureMode::Ignore;
    let mut sync_mode = SyncMode::default();

    let mut i = 0usize;
    while i < args.len() {
        let arg = &args[i];
        if arg == "-V" || arg == "--version" {
            return Ok(CliMode::PrintVersion);
        } else if arg == "-h" || arg == "--help" {
            return Ok(CliMode::PrintHelp);
        } else if arg.starts_with("-v") && arg[1..].bytes().all(|b| b == b'v') {
            verbose = verbose.saturating_add((arg.len() - 1) as u8);
            i += 1;
        } else if arg.starts_with("-p") && arg[1..].bytes().all(|b| b == b'p') {
            print_packets = print_packets.saturating_add((arg.len() - 1) as u8);
            i += 1;
        } else if arg == "-d" {
            dialup = true;
            i += 1;
        } else if arg == "-b" {
            batch_mode = true;
            i += 1;
        } else if arg == "-nt" {
            let val = next_val(args, i, "-nt")?;
            net_timeout_secs = parse_u64(val, "-nt")?;
            i += 2;
        } else if arg == "-nd" {
            let val = next_val(args, i, "-nd")?;
            reconnect_delay_secs = parse_u64(val, "-nd")?;
            i += 2;
        } else if arg == "-k" {
            let val = next_val(args, i, "-k")?;
            keepalive_secs = parse_u64(val, "-k")?;
            i += 2;
        } else if arg == "-i" {
            let val = next_val(args, i, "-i")?;
            idle_timeout_secs = parse_i64(val, "-i")?;
            i += 2;
        } else if arg == "-B" {
            let val = next_val(args, i, "-B")?;
            buffer_blocks = parse_usize(val, "-B")?;
            i += 2;
        } else if arg == "-Fi" || arg.starts_with("-Fi:") {
            initial_overlap_secs = Some(parse_overlap_arg(arg, "-Fi")?);
            i += 1;
        } else if arg == "-Fc" || arg.starts_with("-Fc:") {
            continuous_overlap_secs = Some(parse_overlap_arg(arg, "-Fc")?);
            i += 1;
        } else if arg == "-SDS" {
            let path = next_val(args, i, "-SDS")?.to_string();
            archives.push(ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path,
                retention_days: None,
            });
            i += 2;
        } else if arg == "-BUD" {
            let path = next_val(args, i, "-BUD")?.to_string();
            archives.push(ArchiveTarget {
                layout: ArchiveLayout::Bud,
                path,
                retention_days: None,
            });
            i += 2;
        } else if arg == "-DLOG" {
            let path = next_val(args, i, "-DLOG")?.to_string();
            archives.push(ArchiveTarget {
                layout: ArchiveLayout::Dlog,
                path,
                retention_days: None,
            });
            i += 2;
        } else if arg == "-A" {
            let path = next_val(args, i, "-A")?.to_string();
            archives.push(ArchiveTarget {
                layout: ArchiveLayout::Custom,
                path,
                retention_days: None,
            });
            i += 2;
        } else if arg == "-s" {
            selectors_raw = Some(next_val(args, i, "-s")?.to_string());
            i += 2;
        } else if arg == "-l" {
            stream_file = Some(PathBuf::from(next_val(args, i, "-l")?));
            i += 2;
        } else if arg == "-S" {
            multiselect = Some(next_val(args, i, "-S")?.to_string());
            i += 2;
        } else if arg == "-x" {
            state_arg = Some(next_val(args, i, "-x")?.to_string());
            i += 2;
        } else if arg == "-tw" {
            let val = next_val(args, i, "-tw")?;
            let (b, e) = parse_time_window(val)?;
            start_time = Some(b);
            end_time = e;
            i += 2;
        } else if arg == "-Cs" {
            let val = next_val(args, i, "-Cs")?;
            sig_mode = SignatureMode::parse(val)?;
            i += 2;
        } else if arg == "-certs" {
            let _ = next_val(args, i, "-certs")?;
            return Err(CrustArcError::UnsupportedSignatureCheck {
                mode: "certs".to_string(),
            });
        } else if arg == "--state-format" {
            state_format = parse_state_format(next_val(args, i, "--state-format")?)?;
            i += 2;
        } else if arg == "--sync-mode" {
            sync_mode = SyncMode::parse(next_val(args, i, "--sync-mode")?)?;
            i += 2;
        } else if arg == "--host" {
            host_flag = Some(next_val(args, i, "--host")?.to_string());
            i += 2;
        } else if arg == "--port" {
            port_flag = Some(parse_u16(next_val(args, i, "--port")?, "--port")?);
            i += 2;
        } else if arg == "--auth" {
            auth_raw = Some(next_val(args, i, "--auth")?.to_string());
            i += 2;
        } else if arg == "--tls-ca" {
            tls_ca_file = Some(PathBuf::from(next_val(args, i, "--tls-ca")?));
            i += 2;
        } else if arg == "--tls-ca-dir" {
            tls_ca_dir = Some(PathBuf::from(next_val(args, i, "--tls-ca-dir")?));
            i += 2;
        } else if arg == "--tls-server-name" {
            tls_server_name = Some(next_val(args, i, "--tls-server-name")?.to_string());
            i += 2;
        } else if arg == "--backfill" {
            backfill_uri = Some(next_val(args, i, "--backfill")?.to_string());
            i += 2;
        } else if arg == "--max-open-files" {
            let val = next_val(args, i, "--max-open-files")?;
            let parsed = parse_usize(val, "--max-open-files")?;
            if parsed == 0 {
                return Err(CrustArcError::InvalidArgument(
                    "option --max-open-files must be >= 1".into(),
                ));
            }
            max_open_files = Some(parsed);
            i += 2;
        } else if arg.starts_with('-') {
            return Err(CrustArcError::InvalidArgument(format!(
                "unknown option '{arg}'"
            )));
        } else if target_addr.is_none() {
            target_addr = Some(arg.clone());
            i += 1;
        } else {
            return Err(CrustArcError::InvalidArgument(format!(
                "unexpected positional argument '{arg}'"
            )));
        }
    }

    let _ = sig_mode;

    let addr = match (target_addr, host_flag, port_flag) {
        (Some(pos), None, None) => pos,
        (None, Some(h), Some(p)) => format!("{h}:{p}"),
        (None, Some(h), None) => h,
        (None, None, Some(p)) => format!("localhost:{p}"),
        (Some(_), _, _) => {
            return Err(CrustArcError::InvalidArgument(
                "cannot combine positional SeedLink address with --host/--port".into(),
            ));
        }
        (None, None, None) => {
            return Err(CrustArcError::InvalidArgument(
                "no SeedLink server or stream URI specified (try '-h' for usage)".into(),
            ));
        }
    };

    let auth = auth_raw.as_deref().map(parse_auth_string).transpose()?;
    let tls_options = build_tls_options(tls_ca_file, tls_ca_dir, tls_server_name);

    let mut endpoint = if addr.contains("://") {
        let mut ep = parse_stream_uri(&addr)?;
        if let StreamEndpoint::SeedLink(ref mut sl) = ep {
            sl.auth = auth.clone();
            sl.tls_options = tls_options.clone();
        }
        ep
    } else {
        let (host, port) = parse_slarchive_host_port(&addr)?;
        let mut sl = crust_recordstream::SeedLinkEndpoint::plaintext(host, port);
        sl.auth = auth.clone();
        sl.tls_options = tls_options.clone();
        StreamEndpoint::SeedLink(sl)
    };

    if let (StreamEndpoint::Shm { backfill, .. }, Some(bf_raw)) = (&mut endpoint, backfill_uri) {
        let mut bf = match parse_stream_uri(&bf_raw)? {
            StreamEndpoint::SeedLink(sl) => sl,
            _ => {
                return Err(CrustArcError::InvalidArgument(format!(
                    "--backfill requires slink:// or slinks:// URI, got '{bf_raw}'"
                )));
            }
        };
        bf.auth = auth;
        bf.tls_options = tls_options;
        *backfill = Some(Box::new(bf));
    }

    let default_selectors = selectors_raw
        .as_deref()
        .map(split_selectors)
        .unwrap_or_default();

    let mut streams = Vec::new();
    if let Some(ref file) = stream_file {
        streams.extend(parse_stream_list_file(file, &default_selectors)?);
    }
    if let Some(ref multi) = multiselect {
        streams.extend(parse_stream_list_str(multi, &default_selectors)?);
    }
    if streams.is_empty() {
        streams.push(StreamConfig {
            station_id: "*".to_string(),
            selectors: default_selectors,
            last_seq: None,
            last_timestamp: None,
        });
    }

    let (state_file, state_interval) = match state_arg {
        Some(raw) => {
            if let Some((path_s, int_s)) = raw.split_once(':') {
                let interval = int_s.parse::<u64>().map_err(|_| {
                    CrustArcError::InvalidArgument(format!(
                        "invalid state saving interval '{int_s}' in '{raw}'"
                    ))
                })?;
                if interval > 1_000_000_000 {
                    return Err(CrustArcError::InvalidArgument(format!(
                        "state saving interval {interval} out of range"
                    )));
                }
                (Some(PathBuf::from(path_s)), interval)
            } else {
                (Some(PathBuf::from(raw)), 0)
            }
        }
        None => (None, 0),
    };

    let mut stream_config = RecordStreamConfig::new(endpoint, streams);
    stream_config.user_agent = format!("crustarc/{}", env!("CARGO_PKG_VERSION"));
    stream_config.check_ring_epoch = true;
    stream_config.dialup = dialup;
    stream_config.batch_mode = batch_mode;
    stream_config.start_time = start_time;
    stream_config.end_time = end_time;
    stream_config.io_timeout = Duration::from_secs(net_timeout_secs.max(1));
    stream_config.keepalive_interval =
        (keepalive_secs > 0).then(|| Duration::from_secs(keepalive_secs));
    stream_config.backoff = BackoffPolicy {
        initial: Duration::from_secs(reconnect_delay_secs.max(1)),
        max: Duration::from_secs(reconnect_delay_secs.max(30)),
        multiplier: 1.5,
    };

    Ok(CliMode::Standalone(Box::new(ArchiverRunConfig {
        stream_config,
        archives,
        retention_days: DEFAULT_RETENTION_DAYS,
        buffer_blocks,
        idle_timeout_secs,
        max_open_files,
        queue_records: crate::config::DEFAULT_QUEUE_RECORDS,
        overlap: OverlapFilterConfig {
            initial_overlap_secs,
            continuous_overlap_secs,
        },
        state_file,
        state_format,
        state_interval,
        sync_mode,
        sync_interval_secs: DEFAULT_SYNC_INTERVAL_SECS,
        idle_flush_secs: DEFAULT_IDLE_FLUSH_SECS,
        verbose,
        print_packets,
        station_tags: Default::default(),
        default_tags: Vec::new(),
        local_seedcrust: None,
    })))
}

fn next_val<'a>(args: &'a [String], idx: usize, flag: &str) -> Result<&'a str, CrustArcError> {
    let Some(val) = args.get(idx + 1) else {
        return Err(CrustArcError::InvalidArgument(format!(
            "option {flag} requires a value"
        )));
    };
    if val.starts_with('-') {
        return Err(CrustArcError::InvalidArgument(format!(
            "option {flag} requires a value, got '{val}'"
        )));
    }
    Ok(val.as_str())
}

fn parse_u64(s: &str, flag: &str) -> Result<u64, CrustArcError> {
    s.parse::<u64>().map_err(|_| {
        CrustArcError::InvalidArgument(format!("invalid integer '{s}' for option {flag}"))
    })
}

fn parse_i64(s: &str, flag: &str) -> Result<i64, CrustArcError> {
    s.parse::<i64>().map_err(|_| {
        CrustArcError::InvalidArgument(format!("invalid integer '{s}' for option {flag}"))
    })
}

fn parse_usize(s: &str, flag: &str) -> Result<usize, CrustArcError> {
    s.parse::<usize>().map_err(|_| {
        CrustArcError::InvalidArgument(format!("invalid integer '{s}' for option {flag}"))
    })
}

fn parse_u16(s: &str, flag: &str) -> Result<u16, CrustArcError> {
    s.parse::<u16>().map_err(|_| {
        CrustArcError::InvalidArgument(format!("invalid port '{s}' for option {flag}"))
    })
}

fn parse_overlap_arg(arg: &str, prefix: &str) -> Result<i64, CrustArcError> {
    if let Some((_, val)) = arg.split_once(':') {
        parse_i64(val, prefix)
    } else {
        Ok(DEFAULT_OVERLAP_SECS)
    }
}

fn parse_time_window(val: &str) -> Result<(String, Option<String>), CrustArcError> {
    let Some((begin, end)) = val.split_once(':') else {
        return Err(CrustArcError::InvalidArgument(
            "time window (-tw) must be in begin:[end] format".into(),
        ));
    };
    if begin.is_empty() {
        return Err(CrustArcError::InvalidArgument(
            "time window (-tw) must specify a begin time".into(),
        ));
    }
    if end.contains(':') {
        return Err(CrustArcError::InvalidArgument(
            "malformed time window (-tw) specification".into(),
        ));
    }
    let end_opt = (!end.is_empty()).then(|| end.to_string());
    Ok((begin.to_string(), end_opt))
}

/// Help text for `-h`, listing every option of the standalone and daemon parsers.
pub fn usage_text() -> &'static str {
    static HELP: OnceLock<String> = OnceLock::new();
    HELP.get_or_init(|| {
        format!(
            "crustarc {version} - archive miniSEED records from SeedLink or shared memory

Usage: crustarc [options] <[host][:port] | stream-uri>
       crustarc [--daemon] [--root <dir>] [--set <key=value>]...

Daemon mode (the default without arguments; one of these must come first):
  --daemon              run as a CrustComP plugin
  --root <dir>          CrustComP root directory
  --set <key=value>     override one configuration value (repeatable)

Server:
  --host <host>         server host, instead of the address argument
  --port <port>         server port (default host: localhost)
  --auth <credentials>  'USERPASS <user> <pass>' or 'JWT <token>'
  --tls-ca <file>       CA certificate file
  --tls-ca-dir <dir>    CA certificate directory
  --tls-server-name <name>
                        name expected in the server certificate
  --backfill <uri>      slink:// or slinks:// server that fills gaps of a shm:// source

Streams:
  -S <list>             NET_STA[:selectors],...
  -l <file>             stream list file, one 'NET STA [selectors]' per line
  -s <selectors>        default selectors, space separated
  -tw <begin:[end]>     time window

Connection:
  -d                    dial-up mode: stop when the buffered data has been received
  -b                    batch mode
  -nt <secs>            network timeout (default {net})
  -nd <secs>            reconnect delay (default {delay})
  -k <secs>             keepalive interval, 0 for none (default 0)

State:
  -x <file[:interval]>  state file, saved on exit and every <interval> records (default 0: exit)
  --state-format <v2|legacy>
                        state file format (default v2)
  --sync-mode <periodic|strict|buffered>
                        when archive data is forced to disk (default periodic)

Archive layouts (repeatable, combinable):
  -SDS <dir>            SDS tree
  -BUD <dir>            BUD tree, waveform data only
  -DLOG <dir>           DLOG tree
  -A <format>           custom path format

Files:
  -i <secs>             close files idle for longer than this (default {idle})
  -B <blocks>           write buffer per file in {block}-byte blocks, 0 for none (default {buffer})
  --max-open-files <n>  limit on open archive files, at least 1
  -Fi[:secs]            skip records overlapping existing files (default limit {overlap})
  -Fc[:secs]            skip records overlapping earlier records (default limit {overlap})
  -Cs <ignore>          miniSEED signature handling

General:
  -v                    more log output (repeatable: -vv)
  -p                    print received packets (repeatable: -pp)
  -V, --version         show the version
  -h, --help            show this help
",
            version = env!("CARGO_PKG_VERSION"),
            net = DEFAULT_NETWORK_TIMEOUT_SECS,
            delay = DEFAULT_RECONNECT_DELAY_SECS,
            idle = DEFAULT_IDLE_TIMEOUT_SECS,
            block = BUFFER_BLOCK_BYTES,
            buffer = DEFAULT_BUFFER_BLOCKS,
            overlap = DEFAULT_OVERLAP_SECS,
        )
    })
}

#[cfg(test)]
mod help_tests {
    use super::*;

    /// Options shown in the help that the parser need not accept.
    const EXCEPTIONS: [&str; 0] = [];

    /// The option at the start of each help line (`-V, --version` gives both).
    fn listed_options() -> Vec<&'static str> {
        usage_text()
            .lines()
            .filter(|l| l.starts_with("  -"))
            .flat_map(|l| {
                let mut words = l.split_whitespace();
                let mut found = Vec::new();
                for word in words.by_ref() {
                    let name = word.trim_end_matches(',');
                    found.push(name.split('[').next().unwrap_or(name));
                    if !word.ends_with(',') {
                        break;
                    }
                }
                found
            })
            .collect()
    }

    fn knows(args: &[&str]) -> bool {
        parse_args(args).map_or_else(
            |e| {
                let msg = e.to_string();
                !msg.contains("unknown option") && !msg.contains("unexpected daemon flag")
            },
            |_| true,
        )
    }

    #[test]
    fn help_lists_exactly_the_accepted_options_and_the_version() {
        assert!(usage_text().contains(env!("CARGO_PKG_VERSION")));
        let listed = listed_options();
        for opt in &listed {
            assert!(
                EXCEPTIONS.contains(opt)
                    || knows(&["crustarc", "localhost", opt, "1"])
                    || knows(&["crustarc", "--daemon", opt]),
                "help lists unknown option {opt}"
            );
        }
        let accepted = "--daemon --root --set --host --port --auth --tls-ca --tls-ca-dir \
            --tls-server-name --backfill -S -l -s -tw -d -b -nt -nd -k -x --state-format \
            --sync-mode -SDS -BUD -DLOG -A -i -B --max-open-files -Fi -Fc -Cs -v -p -V \
            --version -h --help";
        for opt in accepted.split_whitespace() {
            assert!(listed.contains(&opt), "help is missing {opt}");
        }
        assert!(!knows(&["crustarc", "localhost", "--nope"]));
    }
}
