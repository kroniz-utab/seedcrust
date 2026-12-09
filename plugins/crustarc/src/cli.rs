use std::path::PathBuf;
use std::time::Duration;

use crust_config::CliOverride;
use crust_recordstream::{
    BackoffPolicy, RecordStreamConfig, StateFileFormat, StreamEndpoint, parse_stream_uri,
};
use crust_slink_proto::StreamConfig;

use crate::archive::{
    ArchiveLayout, ArchiveTarget, DEFAULT_BUFFER_BLOCKS, DEFAULT_IDLE_TIMEOUT_SECS,
    DEFAULT_OVERLAP_SECS, OverlapFilterConfig,
};
use crate::config::{
    ArchiverRunConfig, DEFAULT_IDLE_FLUSH_SECS, DEFAULT_NETWORK_TIMEOUT_SECS,
    DEFAULT_PURGE_INTERVAL_SECS, DEFAULT_RECONNECT_DELAY_SECS, DEFAULT_RETENTION_DAYS,
    DEFAULT_SYNC_INTERVAL_SECS, SignatureMode, SyncMode, build_tls_options, parse_auth_string,
    parse_slarchive_host_port, parse_state_format, parse_stream_list_file, parse_stream_list_str,
    split_selectors,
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
        purge_interval_secs: DEFAULT_PURGE_INTERVAL_SECS,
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

pub fn usage_text() -> &'static str {
    concat!(
        "crustarc version ",
        env!("CARGO_PKG_VERSION"),
        "\n\n",
        "Usage: crustarc [options] [host][:][port] | shm://path | slink://host:port | slinks://host:port\n",
        "       crustarc [--daemon] [--root <dir>] [--set key=value ...]\n\n",
        " ## General program options ##\n",
        " -V                  report program version\n",
        " -h                  show this usage message\n",
        " -v                  be more verbose, multiple flags can be used\n",
        " -p                  print details of data packets, multiple flags can be used\n",
        " -nd delay           network re-connect delay (seconds), default 30\n",
        " -nt timeout         network timeout (seconds), default 600\n",
        " -k interval         send keepalive packets this often (seconds)\n",
        " -x sfile[:int]      save/restore stream state information to this file\n",
        " --state-format fmt  state file write format: v2 (default) or legacy\n",
        " --sync-mode mode    write durability mode: periodic (default), strict, or buffered\n",
        " -i timeout          idle stream entries might be closed (seconds), default 300\n",
        " --max-open-files N  maximum open archive FDs (clamped below RLIMIT_NOFILE)\n",
        " -d                  configure the connection in dial-up mode\n",
        " -b                  configure the connection in batch mode\n",
        " -Fi[:overlap]       initially check existing files for overlap (default 2s)\n",
        " -Fc[:overlap]       continuously check stream records for overlap (default 2s)\n\n",
        " ## Data stream selection ##\n",
        " -s selectors        selectors for uni-station or default for multi-station mode\n",
        " -l listfile         read a stream list from this file for multi-station mode\n",
        " -S streams          'stream1[:selectors1],stream2[:selectors2],...'\n",
        " -tw begin:[end]     time window in year,month,day,hour,min,sec format\n\n",
        " ## Data archiving options ##\n",
        " -A format           save received records using a custom path template\n",
        " -B count            set record buffer size to count*512, default 1000\n",
        " -SDS SDSdir         save received records in an SDS directory tree\n",
        " -BUD BUDdir         save received waveform records in a BUD directory tree\n",
        " -DLOG DLOGdir       save received records in a SeisComP/datalog directory tree\n\n",
        " ## Data validation options ##\n",
        " -Cs mode            signature checking mode ('ignore' supported in v0.1)\n",
    )
}
