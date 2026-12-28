use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crust_ipc::resolve_shm_uri;
use crust_mseed::parse_header;
use crust_plugin_sdk::log_structured;
use crust_recordstream::{
    RecordStream, RecordStreamConfig, RecordStreamError, SeedLinkEndpoint, StreamEndpoint,
    TlsClientOptions, parse_stream_uri,
};
use crust_slink_proto::{AuthCredentials, InfoLevel, ProtocolVersion, StreamConfig};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{Instant, interval, timeout};

use crate::config::{PollingConfig, TargetConfig};
use crate::http::SharedStore;
use crate::persistence::save_state_atomic;
use crate::slink_info::parse_info_payload;
use crate::state::current_unix_ns;

const PLUGIN_NAME: &str = "crust-watcher";

fn resolve_watcher_shm_path(raw: &str, default_shm_path: &Path) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return default_shm_path.to_path_buf();
    }
    if trimmed.starts_with("shm://") {
        if let Some(shm_dir) = default_shm_path.parent()
            && let Ok(resolved) = resolve_shm_uri(trimmed, shm_dir)
        {
            return resolved;
        }
        if let Ok(StreamEndpoint::Shm { path, .. }) = parse_stream_uri(trimmed) {
            return maybe_fallback_legacy_shm(path, default_shm_path);
        }
    }
    if !trimmed.contains('/')
        && !trimmed.contains('\\')
        && let Some(shm_dir) = default_shm_path.parent()
    {
        return shm_dir.join(trimmed);
    }
    maybe_fallback_legacy_shm(PathBuf::from(trimmed), default_shm_path)
}

fn maybe_fallback_legacy_shm(path: PathBuf, default_shm_path: &Path) -> PathBuf {
    if path.ends_with("var/run/seedcrust-waveforms.shm")
        && !path.exists()
        && default_shm_path.exists()
        && path != default_shm_path
    {
        log_structured(
            "WARN",
            PLUGIN_NAME,
            &format!(
                "legacy shm_path {} not found; using {}",
                path.display(),
                default_shm_path.display()
            ),
        );
        return default_shm_path.to_path_buf();
    }
    path
}

/// Build a [`StreamEndpoint`] from a [`TargetConfig`], applying optional auth and TLS settings.
pub fn build_target_endpoint(
    target: &TargetConfig,
    default_shm_path: &Path,
) -> Result<(StreamEndpoint, Option<SeedLinkEndpoint>), RecordStreamError> {
    let apply_auth_tls = |ep: &mut SeedLinkEndpoint| {
        if let Some(jwt) = target.jwt.as_deref().filter(|s| !s.is_empty()) {
            ep.auth = Some(AuthCredentials::Jwt(jwt.to_string()));
        } else if let (Some(u), Some(p)) = (
            target.username.as_deref().filter(|s| !s.is_empty()),
            target.password.as_deref().filter(|s| !s.is_empty()),
        ) {
            ep.auth = Some(AuthCredentials::UserPass {
                username: u.to_string(),
                password: p.to_string(),
            });
        }

        let mut tls_opts = TlsClientOptions::default();
        if let Some(ca) = target.ca_cert.as_deref().filter(|s| !s.is_empty()) {
            tls_opts.ca_cert_file = Some(PathBuf::from(ca));
        }
        tls_opts.server_name_override = target
            .tls_server_name
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        ep.tls_options = tls_opts;
    };

    if target.endpoint.eq_ignore_ascii_case("auto") {
        let shm_path = target
            .shm_path
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|raw| resolve_watcher_shm_path(raw, default_shm_path))
            .unwrap_or_else(|| default_shm_path.to_path_buf());
        let seedlink_str = target
            .seedlink_url
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("slink://127.0.0.1:18000");
        let StreamEndpoint::SeedLink(mut remote) = parse_stream_uri(seedlink_str)? else {
            return Err(RecordStreamError::InvalidUri(seedlink_str.to_string()));
        };
        apply_auth_tls(&mut remote);
        let endpoint = StreamEndpoint::Auto {
            shm_path,
            remote: remote.clone(),
        };
        return Ok((endpoint, Some(remote)));
    }

    if target.endpoint.starts_with("shm://") {
        let path = if let Some(shm_dir) = default_shm_path.parent()
            && let Ok(resolved) = resolve_shm_uri(&target.endpoint, shm_dir)
        {
            resolved
        } else if let StreamEndpoint::Shm { path, .. } = parse_stream_uri(&target.endpoint)? {
            maybe_fallback_legacy_shm(path, default_shm_path)
        } else {
            return Err(RecordStreamError::InvalidUri(target.endpoint.clone()));
        };
        let mut backfill = None;
        if let Some(sl_str) = target.seedlink_url.as_deref().filter(|s| !s.is_empty())
            && let StreamEndpoint::SeedLink(mut ep) = parse_stream_uri(sl_str)?
        {
            apply_auth_tls(&mut ep);
            backfill = Some(ep);
        }
        return Ok((
            StreamEndpoint::Shm {
                path,
                backfill: backfill.clone().map(Box::new),
            },
            backfill,
        ));
    }

    match parse_stream_uri(&target.endpoint)? {
        StreamEndpoint::SeedLink(mut ep) => {
            apply_auth_tls(&mut ep);
            Ok((StreamEndpoint::SeedLink(ep.clone()), Some(ep)))
        }
        other => Ok((other, None)),
    }
}

fn build_stream_configs(target: &TargetConfig) -> Vec<StreamConfig> {
    target
        .effective_stations()
        .iter()
        .map(|sta| StreamConfig {
            station_id: sta.replace('.', "_"),
            selectors: target.selectors.clone(),
            last_seq: None,
            last_timestamp: None,
        })
        .collect()
}

/// Poll `INFO STREAMS` / `INFO GAPS` / `INFO STATIONS` once from a SeedLink [`RecordStream`].
pub async fn poll_info_on_stream(
    stream: &mut RecordStream,
    target: &TargetConfig,
    fetch_gaps: bool,
    store: &SharedStore,
) -> Result<(), String> {
    let streams_bytes = stream
        .request_info(InfoLevel::Streams)
        .await
        .map_err(|e| format!("INFO STREAMS failed: {e}"))?;
    let mut parsed =
        parse_info_payload(&streams_bytes).map_err(|e| format!("parse INFO STREAMS: {e}"))?;
    let mut replace_gaps = false;

    if fetch_gaps {
        if stream.protocol_version() == Some(ProtocolVersion::V4_0) {
            // FDSN SeedLink v4 removed INFO GAPS; clear stale gaps and rely on INFO STREAMS.
            replace_gaps = true;
        } else {
            match stream.request_info(InfoLevel::Gaps).await {
                Ok(gaps_bytes) => match parse_info_payload(&gaps_bytes) {
                    Ok(gaps_parsed) => {
                        replace_gaps = true;
                        if !gaps_parsed.stations.is_empty() {
                            parsed = gaps_parsed;
                        }
                    }
                    Err(e) => {
                        log_structured(
                            "WARN",
                            PLUGIN_NAME,
                            &format!("target '{}': failed parsing INFO GAPS: {e}", target.name),
                        );
                    }
                },
                Err(_) => {
                    // FDSN SeedLink v4 removed INFO GAPS; clear stale gaps and rely on INFO STREAMS.
                    replace_gaps = true;
                }
            }
        }
    }

    if parsed.stations.is_empty()
        && let Ok(sta_bytes) = stream.request_info(InfoLevel::Stations).await
        && let Ok(sta_parsed) = parse_info_payload(&sta_bytes)
        && !sta_parsed.stations.is_empty()
    {
        parsed = sta_parsed;
    }

    let now_ns = current_unix_ns();
    if let Ok(mut guard) = store.write() {
        guard.apply_info(
            &target.name,
            target.group.as_deref(),
            target.effective_stations(),
            parsed,
            now_ns,
            replace_gaps,
        );
    }
    Ok(())
}

/// The endpoint for the next poll. Credentials mean nothing to a v3 server, and the SDK warns
/// about them on every new stream; so after a poll that negotiated v3 they are left out. `last`
/// is `None` after an error, and an error or a v4 result sends them again.
pub fn endpoint_for_poll(ep: &SeedLinkEndpoint, last: Option<ProtocolVersion>) -> SeedLinkEndpoint {
    let mut next = ep.clone();
    if last == Some(ProtocolVersion::V3_1) {
        next.auth = None;
    }
    next
}

/// Connect to `endpoint` and perform a single `INFO` poll cycle; returns the protocol it
/// negotiated.
pub async fn poll_seedlink_once(
    endpoint: &SeedLinkEndpoint,
    target: &TargetConfig,
    io_timeout: Duration,
    fetch_gaps: bool,
    store: &SharedStore,
) -> Result<Option<ProtocolVersion>, String> {
    let mut cfg = RecordStreamConfig::new(StreamEndpoint::SeedLink(endpoint.clone()), Vec::new());
    cfg.io_timeout = io_timeout;
    cfg.user_agent = format!("crust-watcher/{}", env!("CARGO_PKG_VERSION"));

    let mut stream = timeout(io_timeout, RecordStream::connect_info_only(cfg))
        .await
        .map_err(|_| format!("connect to {} timed out", endpoint.socket_addr_str()))?
        .map_err(|e| format!("connect to {} failed: {e}", endpoint.socket_addr_str()))?;

    let version = stream.protocol_version();
    let res = poll_info_on_stream(&mut stream, target, fetch_gaps, store).await;
    stream.close().await;
    res.map(|()| version)
}

const LOCAL_RETRY: Duration = Duration::from_millis(500);
const LOCAL_WARN_EVERY: Duration = Duration::from_secs(60);

fn is_loopback(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// `source = "auto"` picks `shm://` or SeedLink once, so a local server that is still starting
/// must be waited for: until its ring exists, or it accepts connections (seedcrust creates the
/// ring before it listens). A server on another host is never waited for.
async fn wait_for_local_source(
    endpoint: &StreamEndpoint,
    target: &TargetConfig,
    store: &SharedStore,
) {
    let StreamEndpoint::Auto { shm_path, remote } = endpoint else {
        return;
    };
    if !is_loopback(&remote.host) {
        return;
    }
    let mut warn_at = Instant::now();
    while !shm_path.exists() && TcpStream::connect(remote.socket_addr_str()).await.is_err() {
        if Instant::now() >= warn_at {
            let msg = format!(
                "waiting for the local SeedLink server {}",
                remote.socket_addr_str()
            );
            log_structured(
                "WARN",
                PLUGIN_NAME,
                &format!("target '{}': {msg}", target.name),
            );
            if let Ok(mut guard) = store.write() {
                guard.record_target_error(&target.name, target.group.as_deref(), msg);
            }
            warn_at = Instant::now() + LOCAL_WARN_EVERY;
        }
        tokio::time::sleep(LOCAL_RETRY).await;
    }
}

/// Run periodic INFO polling and optional live header streaming for one target until shutdown.
pub async fn run_target_loop(
    target: TargetConfig,
    default_shm_path: PathBuf,
    polling: PollingConfig,
    store: SharedStore,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let interval_secs = polling.interval_secs.max(1);
    let io_timeout = Duration::from_secs(polling.io_timeout_secs.max(1));

    let (endpoint, info_endpoint) = match build_target_endpoint(&target, &default_shm_path) {
        Ok(pair) => pair,
        Err(e) => {
            log_structured(
                "ERROR",
                PLUGIN_NAME,
                &format!("target '{}' invalid endpoint: {e}", target.name),
            );
            if let Ok(mut guard) = store.write() {
                guard.record_target_error(&target.name, target.group.as_deref(), e.to_string());
            }
            return;
        }
    };

    tokio::select! {
        _ = wait_for_shutdown(&mut shutdown_rx) => return,
        _ = wait_for_local_source(&endpoint, &target, &store) => {}
    }

    let use_live = target.live_stream
        || matches!(&endpoint, StreamEndpoint::Shm { .. })
        || matches!(&endpoint, StreamEndpoint::Auto { shm_path, .. } if shm_path.exists());

    if use_live {
        run_live_and_poll_loop(
            target,
            endpoint,
            info_endpoint,
            interval_secs,
            io_timeout,
            polling.fetch_gaps,
            store,
            shutdown_rx,
        )
        .await;
        return;
    }

    let Some(sl_ep) = info_endpoint else {
        return;
    };
    let mut ticker = interval(Duration::from_secs(interval_secs));
    let mut last_version = None;
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                let ep = endpoint_for_poll(&sl_ep, last_version);
                let res = tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    r = poll_seedlink_once(&ep, &target, io_timeout, polling.fetch_gaps, &store) => r,
                };
                last_version = res.as_ref().ok().copied().flatten();
                if let Err(err) = res {
                    log_structured(
                        "WARN",
                        PLUGIN_NAME,
                        &format!("target '{}' poll error: {err}", target.name),
                    );
                    if let Ok(mut guard) = store.write() {
                        guard.record_target_error(&target.name, target.group.as_deref(), err);
                    }
                }
            }
        }
    }
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    while !*shutdown_rx.borrow() {
        if shutdown_rx.changed().await.is_err() {
            break;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_live_and_poll_loop(
    target: TargetConfig,
    endpoint: StreamEndpoint,
    info_endpoint: Option<SeedLinkEndpoint>,
    interval_secs: u64,
    io_timeout: Duration,
    fetch_gaps: bool,
    store: SharedStore,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut ticker = interval(Duration::from_secs(interval_secs));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_version = None;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let mut cfg = RecordStreamConfig::new(endpoint.clone(), build_stream_configs(&target));
        cfg.io_timeout = io_timeout;
        cfg.user_agent = format!("crust-watcher/{}", env!("CARGO_PKG_VERSION"));

        let connect_res = tokio::select! {
            _ = wait_for_shutdown(&mut shutdown_rx) => return,
            res = timeout(io_timeout, RecordStream::connect(cfg)) => res,
        };

        let mut stream = match connect_res {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                let msg = format!("live connect failed: {e}");
                log_structured(
                    "WARN",
                    PLUGIN_NAME,
                    &format!("target '{}': {msg}", target.name),
                );
                if let Ok(mut guard) = store.write() {
                    guard.record_target_error(&target.name, target.group.as_deref(), msg);
                }
                tokio::select! {
                    _ = wait_for_shutdown(&mut shutdown_rx) => return,
                    _ = tokio::time::sleep(Duration::from_secs(interval_secs.min(5))) => continue,
                }
            }
            Err(_) => {
                let msg = "live connect timed out".to_string();
                log_structured(
                    "WARN",
                    PLUGIN_NAME,
                    &format!("target '{}': {msg}", target.name),
                );
                if let Ok(mut guard) = store.write() {
                    guard.record_target_error(&target.name, target.group.as_deref(), msg);
                }
                tokio::select! {
                    _ = wait_for_shutdown(&mut shutdown_rx) => return,
                    _ = tokio::time::sleep(Duration::from_secs(interval_secs.min(5))) => continue,
                }
            }
        };

        let is_shm = matches!(
            stream.active_origin(),
            crust_recordstream::StreamOrigin::Shm
        );

        if !is_shm {
            let info_res = tokio::select! {
                _ = wait_for_shutdown(&mut shutdown_rx) => return,
                res = poll_info_on_stream(&mut stream, &target, fetch_gaps, &store) => res,
            };
            if let Err(e) = info_res {
                log_structured(
                    "WARN",
                    PLUGIN_NAME,
                    &format!("target '{}': {e}", target.name),
                );
            }
            ticker.reset();
        }

        loop {
            tokio::select! {
                _ = wait_for_shutdown(&mut shutdown_rx) => return,
                _ = ticker.tick() => {
                    if is_shm {
                        if let Some(sl_ep) = &info_endpoint {
                            let ep = endpoint_for_poll(sl_ep, last_version);
                            let res = tokio::select! {
                                _ = wait_for_shutdown(&mut shutdown_rx) => return,
                                r = poll_seedlink_once(&ep, &target, io_timeout, fetch_gaps, &store) => r,
                            };
                            last_version = res.as_ref().ok().copied().flatten();
                            if let Err(e) = res {
                                log_structured("WARN", PLUGIN_NAME, &format!("target '{}': {e}", target.name));
                            }
                        }
                    } else if stream.is_connected() {
                        let res = tokio::select! {
                            _ = wait_for_shutdown(&mut shutdown_rx) => return,
                            r = poll_info_on_stream(&mut stream, &target, fetch_gaps, &store) => r,
                        };
                        if let Err(e) = res {
                            log_structured("WARN", PLUGIN_NAME, &format!("target '{}': {e}", target.name));
                            if let Ok(mut guard) = store.write() {
                                guard.record_target_error(&target.name, target.group.as_deref(), e);
                            }
                            break;
                        }
                    }
                }
                rec_res = stream.next_record() => {
                    match rec_res {
                        Ok(Some(rec)) => {
                            if let Ok(hdr) = parse_header(&rec.envelope.record) {
                                let now_ns = current_unix_ns();
                                if let Ok(mut guard) = store.write() {
                                    guard.apply_waveform_header(
                                        &target.name,
                                        target.group.as_deref(),
                                        target.effective_stations(),
                                        &hdr,
                                        now_ns,
                                    );
                                }
                            }
                        }
                        Ok(None) => break,
                        Err(e) => {
                            let msg = format!("stream read error: {e}");
                            log_structured("WARN", PLUGIN_NAME, &format!("target '{}': {msg}", target.name));
                            if let Ok(mut guard) = store.write() {
                                guard.record_target_error(&target.name, target.group.as_deref(), msg);
                            }
                            break;
                        }
                    }
                }
            }
        }
    }
}

/// Periodically persist dirty `state.json` snapshots atomically and flush once on shutdown.
pub async fn run_persistence_loop(
    state_path: PathBuf,
    interval_secs: u64,
    store: SharedStore,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut ticker = interval(Duration::from_secs(interval_secs.max(1)));
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    flush_off_worker(&state_path, &store).await;
                    break;
                }
            }
            _ = ticker.tick() => {
                flush_off_worker(&state_path, &store).await;
            }
        }
    }
}

/// Runs the blocking flush on the blocking pool; awaiting it keeps flushes from overlapping.
async fn flush_off_worker(state_path: &Path, store: &SharedStore) {
    let (path, store) = (state_path.to_path_buf(), Arc::clone(store));
    let _ = tokio::task::spawn_blocking(move || flush_if_dirty(&path, &store)).await;
}

pub fn flush_if_dirty(state_path: &Path, store: &SharedStore) {
    let snapshot = {
        let Ok(mut guard) = store.write() else {
            return;
        };
        if !guard.dirty {
            return;
        }
        guard.dirty = false;
        guard.snapshot_for_persistence(current_unix_ns())
    };

    if let Err(e) = save_state_atomic(state_path, &snapshot) {
        log_structured(
            "ERROR",
            PLUGIN_NAME,
            &format!("failed persisting state to {}: {e}", state_path.display()),
        );
        if let Ok(mut guard) = store.write() {
            guard.dirty = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_are_left_out_only_after_a_v3_poll() {
        let mut ep = SeedLinkEndpoint::plaintext("127.0.0.1", 18000);
        ep.auth = Some(AuthCredentials::Jwt("tok".into()));
        let has_auth = |last| endpoint_for_poll(&ep, last).auth.is_some();
        assert!(has_auth(None), "first poll and after an error");
        assert!(has_auth(Some(ProtocolVersion::V4_0)));
        assert!(!has_auth(Some(ProtocolVersion::V3_1)));
    }
}
