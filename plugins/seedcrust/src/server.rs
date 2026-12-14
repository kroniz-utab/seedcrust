use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crust_mseed::{NsTime, Subseconds, TimeFormat};
use crust_plugin_sdk::log_structured;
use crust_slink_proto::{
    Command, CrossVersionEncoder, HelloResponse, ProtocolVersion, SL_ALL_DATA_SEQUENCE,
    ServerAction, ServerPhase, ServerReply, ServerSession, ServerStationSlot, V4ErrorCode, V4Frame,
    chunk_v3_info_xml, glob_match, try_read_command_line,
};
use rustls::ServerConfig as RustlsServerConfig;
use rustls_pki_types::CertificateDer;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::time::{Instant, sleep_until, timeout};
use tokio_rustls::TlsAcceptor;

use crate::auth::{AuthIdentity, Authenticator};
use crate::config::SeedcrustConfig;
use crate::info::{
    ConnectionInfo, ServerMetadata, build_cat_response, build_v3_info_xml, build_v4_info_json,
};
use crate::ringbuffer::{RingBuffer, RingPacket};
use crate::scope::ScopeState;

const STREAM_BATCH_LIMIT: usize = 64;

pub type ConnectionRegistry = Arc<RwLock<BTreeMap<u64, ConnectionInfo>>>;

struct ConnectionRegistryGuard {
    id: u64,
    registry: ConnectionRegistry,
}

impl Drop for ConnectionRegistryGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.registry.write() {
            guard.remove(&self.id);
        }
    }
}

#[derive(Clone)]
pub struct ServerState {
    pub ring: Arc<RwLock<RingBuffer>>,
    pub seq_rx: watch::Receiver<u64>,
    pub scope: ScopeState,
    pub config: Arc<RwLock<SeedcrustRuntimeSnapshot>>,
    pub connections: ConnectionRegistry,
    pub next_conn_id: Arc<AtomicU64>,
    pub started_iso: String,
}

#[derive(Clone)]
pub struct SeedcrustRuntimeSnapshot {
    pub software: String,
    pub organization: String,
    pub single_station: Option<String>,
    pub io_timeout: Duration,
    pub max_connections: usize,
    pub max_station_slots: usize,
    pub max_auth_line_bytes: usize,
    pub auth: Authenticator,
}

impl SeedcrustRuntimeSnapshot {
    pub fn from_config(cfg: &SeedcrustConfig) -> Result<Self, String> {
        use crust_slink_proto::command::{MAX_MAX_AUTH_LINE_BYTES, MIN_MAX_AUTH_LINE_BYTES};
        let auth = Authenticator::from_config(cfg.server.require_auth, &cfg.auth)?;
        let max_auth_line_bytes = cfg.server.max_auth_line_bytes;
        if !(MIN_MAX_AUTH_LINE_BYTES..=MAX_MAX_AUTH_LINE_BYTES).contains(&max_auth_line_bytes) {
            return Err(format!(
                "server.max_auth_line_bytes must be between {MIN_MAX_AUTH_LINE_BYTES} and \
                 {MAX_MAX_AUTH_LINE_BYTES} (got {max_auth_line_bytes})"
            ));
        }
        let single_station = if cfg.server.single_station.trim().is_empty() {
            None
        } else {
            Some(cfg.server.single_station.trim().to_string())
        };
        let software = if cfg.server.software.trim().is_empty() {
            crate::config::default_software()
        } else {
            cfg.server.software.clone()
        };
        Ok(Self {
            software,
            organization: cfg.server.organization.clone(),
            single_station,
            io_timeout: Duration::from_secs(cfg.server.io_timeout_secs.max(1)),
            max_connections: cfg.server.max_connections.max(1),
            max_station_slots: cfg.server.max_station_slots,
            max_auth_line_bytes,
            auth,
        })
    }

    pub fn metadata(&self, started_iso: &str) -> ServerMetadata {
        let mut caps = vec![
            "SLPROTO:3.1".to_string(),
            "SLPROTO:4.0".to_string(),
            "CAP".to_string(),
            "EXTREPLY".to_string(),
            "TIME".to_string(),
            "SEQWILDCARD".to_string(),
        ];
        if self.auth.supports_userpass() {
            caps.push("AUTH:USERPASS".to_string());
        }
        if self.auth.supports_jwt() {
            caps.push("AUTH:JWT".to_string());
        }
        ServerMetadata {
            software: self.software.clone(),
            organization: self.organization.clone(),
            started_iso: started_iso.to_string(),
            capabilities: caps,
        }
    }
}

pub fn build_tls_acceptor(cert_path: &str, key_path: &str) -> Result<TlsAcceptor, String> {
    let cert_file =
        File::open(cert_path).map_err(|e| format!("failed to open TLS cert '{cert_path}': {e}"))?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("failed to parse TLS cert '{cert_path}': {e}"))?;
    if certs.is_empty() {
        return Err(format!("no certificates found in '{cert_path}'"));
    }

    let key_file =
        File::open(key_path).map_err(|e| format!("failed to open TLS key '{key_path}': {e}"))?;
    let mut key_reader = BufReader::new(key_file);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| format!("failed to parse TLS key '{key_path}': {e}"))?
        .ok_or_else(|| format!("no private key found in '{key_path}'"))?;

    let server_cfg = RustlsServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("TLS protocol config error: {e}"))?
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|e| format!("TLS cert/key mismatch: {e}"))?;

    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

pub fn current_utc_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    NsTime::from_unix_secs(secs, 0)
        .and_then(|t| t.format(TimeFormat::IsoMonthDayZ, Subseconds::None))
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

/// Run the plaintext TCP SeedLink accept loop until `shutdown_rx` becomes `true`.
pub async fn run_tcp_listener(
    listener: TcpListener,
    state: ServerState,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let max_conns = state
        .config
        .read()
        .map(|g| g.max_connections)
        .unwrap_or(1024);
    let permits = Arc::new(Semaphore::new(max_conns));

    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        let Ok(permit) = permits.clone().try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let conn_id = state.next_conn_id.fetch_add(1, Ordering::Relaxed);
                        let reg = Arc::clone(&state.connections);
                        let st = state.clone();
                        let sd = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _ = stream.set_nodelay(true);
                            handle_client_stream(stream, peer, st, sd, reg, conn_id).await;
                        });
                    }
                    Err(err) => {
                        log_structured("WARN", "seedcrust", &format!("TCP accept error: {err}"));
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

/// Run the TLS SeedLink accept loop until `shutdown_rx` becomes `true`.
pub async fn run_tls_listener(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    state: ServerState,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let max_conns = state
        .config
        .read()
        .map(|g| g.max_connections)
        .unwrap_or(1024);
    let permits = Arc::new(Semaphore::new(max_conns));

    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((tcp, peer)) => {
                        let Ok(permit) = permits.clone().try_acquire_owned() else {
                            drop(tcp);
                            continue;
                        };
                        let conn_id = state.next_conn_id.fetch_add(1, Ordering::Relaxed);
                        let reg = Arc::clone(&state.connections);
                        let acc = acceptor.clone();
                        let st = state.clone();
                        let sd = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _ = tcp.set_nodelay(true);
                            let io_timeout = st
                                .config
                                .read()
                                .map(|g| g.io_timeout)
                                .unwrap_or(Duration::from_secs(30));
                            match timeout(io_timeout, acc.accept(tcp)).await {
                                Ok(Ok(tls_stream)) => {
                                    handle_client_stream(tls_stream, peer, st, sd, reg, conn_id).await;
                                }
                                Ok(Err(err)) => {
                                    log_structured(
                                        "WARN",
                                        "seedcrust",
                                        &format!("TLS handshake failed from {peer}: {err}"),
                                    );
                                }
                                Err(_) => {
                                    log_structured(
                                        "WARN",
                                        "seedcrust",
                                        &format!("TLS handshake timed out from {peer}"),
                                    );
                                }
                            }
                        });
                    }
                    Err(err) => {
                        log_structured("WARN", "seedcrust", &format!("TLS accept error: {err}"));
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

/// Ring sequence numbers skipped when `cursor` is older than the ring's `oldest`.
fn ring_skipped(cursor: u64, oldest: u64) -> Option<u64> {
    (cursor < oldest).then(|| oldest - cursor)
}

/// `client_lapped` gap, ignoring the first drain: init clamps quiet stations to `oldest`, so one
/// append before that drain evicts a packet the client never owned (false positive, #115).
fn client_lapped_skipped(cursor: u64, oldest: u64, first_drain: bool) -> Option<u64> {
    if first_drain {
        None
    } else {
        ring_skipped(cursor, oldest)
    }
}

/// Index of the first slot whose pattern matches `station`, cached per session: slots are fixed
/// for a transfer, and a glob over every slot for every packet made full-ring scans CPU-bound.
fn claiming_slot(
    claims: &mut HashMap<String, Option<usize>>,
    slots: &[ActiveSlotRuntime],
    station: &str,
) -> Option<usize> {
    if let Some(c) = claims.get(station) {
        return *c;
    }
    let c = slots
        .iter()
        .position(|s| glob_match(station, &s.slot.station_pattern));
    claims.insert(station.to_string(), c);
    c
}

/// Add `skipped` to the process-wide counter for `kind`; returns the new total.
fn record_ring_loss(kind: &'static str, skipped: u64) -> u64 {
    static REQUEST_OLDER: AtomicU64 = AtomicU64::new(0);
    static LAPPED: AtomicU64 = AtomicU64::new(0);
    let c = if kind == "client_lapped" {
        &LAPPED
    } else {
        &REQUEST_OLDER
    };
    c.fetch_add(skipped, Ordering::Relaxed) + skipped
}

#[derive(Debug, Clone)]
struct ActiveSlotRuntime {
    slot: ServerStationSlot,
    cursor_seq: u64,
    start_time: Option<NsTime>,
    end_time: Option<NsTime>,
    saw_past_end: bool,
    finished: bool,
    /// True until the first drain has run the `client_lapped` check.
    fresh: bool,
}

async fn handle_client_stream<S>(
    mut stream: S,
    peer: SocketAddr,
    state: ServerState,
    mut shutdown_rx: watch::Receiver<bool>,
    connections: ConnectionRegistry,
    conn_id: u64,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let snapshot = match state.config.read() {
        Ok(g) => g.clone(),
        Err(_) => return,
    };

    let mut session = ServerSession::new(snapshot.auth.require_auth())
        .with_max_slots(snapshot.max_station_slots)
        .with_max_auth_line_bytes(snapshot.max_auth_line_bytes);
    // Receive framing ceiling: the configured AUTH cap, bounded by the historical 64 KiB cap.
    let framing_ceiling = snapshot.max_auth_line_bytes.clamp(255, 65_536);
    if let Some(single) = &snapshot.single_station {
        session = session.with_single_station(single.clone());
    }
    let ctime = current_utc_iso();
    let mut pending_station: Option<String> = None;
    sync_connection_info(&connections, conn_id, peer, &ctime, &session, None);
    let _conn_guard = ConnectionRegistryGuard {
        id: conn_id,
        registry: Arc::clone(&connections),
    };
    let mut identity: Option<AuthIdentity> = None;
    let mut recv_buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];
    let mut seq_rx = state.seq_rx.clone();
    let mut scope_rx = state.scope.subscribe();

    let mut active_slots: Vec<ActiveSlotRuntime> = Vec::new();
    let mut slot_claims: HashMap<String, Option<usize>> = HashMap::new();
    let mut fetch_only_mode = false;
    let mut fetch_snapshot_end: u64 = 0;
    let mut transfer_finished = false;
    let mut pending_lf = false;
    let mut idle_deadline = Instant::now() + snapshot.io_timeout;

    loop {
        if *shutdown_rx.borrow() {
            return;
        }
        // Process any buffered complete command lines before waiting on I/O.
        while let Some((line_bytes, term, consumed)) = try_read_command_line(&recv_buf) {
            // Check each complete payload before conversion or dispatch.
            if line_bytes.len() > framing_ceiling {
                let cur_snap = current_snapshot(&state, &snapshot);
                let wire = match session.protocol {
                    ProtocolVersion::V3_1 => "ERROR\rSeedLink command line too long\r\n",
                    ProtocolVersion::V4_0 => "ERROR ARGUMENTS SeedLink command line too long\r\n",
                };
                let _ = write_all_timed(&mut stream, wire.as_bytes(), cur_snap.io_timeout).await;
                return;
            }
            pending_lf = term == b"\r" && consumed == recv_buf.len();
            let line = String::from_utf8_lossy(line_bytes).into_owned();
            recv_buf.drain(..consumed);
            let cur_snap = current_snapshot(&state, &snapshot);
            idle_deadline = Instant::now() + cur_snap.io_timeout;

            session.auth_required = cur_snap.auth.require_auth();
            session.authenticated = identity.is_some() || !session.auth_required;

            if let Some(rejection) = check_station_precondition(
                &line,
                &session,
                &state.scope,
                &cur_snap.auth,
                identity.as_ref(),
            ) {
                if !session.batch_mode {
                    let wire = match session.protocol {
                        ProtocolVersion::V3_1 => rejection.to_wire_v3(),
                        ProtocolVersion::V4_0 => rejection.to_wire_v4(),
                    };
                    if write_all_timed(&mut stream, wire.as_bytes(), cur_snap.io_timeout)
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                continue;
            }

            let candidate_pending = if session.phase == ServerPhase::Handshaking
                && session.authenticated
            {
                if let Ok(Command::Station(arg)) = Command::parse(&line, Some(session.protocol)) {
                    Some(arg.to_station_id())
                } else {
                    None
                }
            } else {
                None
            };

            let actions = session.handle_command(&line);
            let station_errored = actions
                .iter()
                .any(|a| matches!(a, ServerAction::SendReply(ServerReply::Error { .. })));
            if let Some(sta) = candidate_pending
                && !station_errored
            {
                pending_station = Some(sta);
            }
            if session.phase != ServerPhase::Handshaking {
                pending_station = None;
            }
            sync_connection_info(
                &connections,
                conn_id,
                peer,
                &ctime,
                &session,
                pending_station.as_deref(),
            );
            for action in actions {
                match action {
                    ServerAction::SendHello => {
                        let cur_snap = current_snapshot(&state, &snapshot);
                        let meta = cur_snap.metadata(&state.started_iso);
                        let hello = HelloResponse {
                            software: meta.software,
                            organization: meta.organization,
                            capabilities: meta.capabilities,
                        };
                        if write_all_timed(
                            &mut stream,
                            hello.to_wire().as_bytes(),
                            cur_snap.io_timeout,
                        )
                        .await
                        .is_err()
                        {
                            return;
                        }
                    }
                    ServerAction::SendReply(rep) => {
                        let wire = match session.protocol {
                            ProtocolVersion::V3_1 => rep.to_wire_v3(),
                            ProtocolVersion::V4_0 => rep.to_wire_v4(),
                        };
                        if write_all_timed(&mut stream, wire.as_bytes(), cur_snap.io_timeout)
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    ServerAction::VerifyAuth(creds) => {
                        let cur_snap = current_snapshot(&state, &snapshot);
                        let rep = match cur_snap.auth.verify(&creds) {
                            Ok(id) => {
                                identity = Some(id);
                                session.set_authenticated(true)
                            }
                            Err(_) => {
                                identity = None;
                                session.set_authenticated(false)
                            }
                        };
                        let wire = match session.protocol {
                            ProtocolVersion::V3_1 => rep.to_wire_v3(),
                            ProtocolVersion::V4_0 => rep.to_wire_v4(),
                        };
                        if write_all_timed(&mut stream, wire.as_bytes(), cur_snap.io_timeout)
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    ServerAction::SendCat => {
                        let cur_snap = current_snapshot(&state, &snapshot);
                        let cat_bytes = match state.ring.read() {
                            Ok(guard) => build_cat_response(
                                &guard,
                                &state.scope,
                                &cur_snap.auth,
                                identity.as_ref(),
                            ),
                            Err(_) => b"END".to_vec(),
                        };
                        if write_all_timed(&mut stream, &cat_bytes, cur_snap.io_timeout)
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    ServerAction::SendInfo { level, filter } => {
                        let cur_snap = current_snapshot(&state, &snapshot);
                        let meta = cur_snap.metadata(&state.started_iso);
                        let conns_snapshot: Vec<ConnectionInfo> = connections
                            .read()
                            .map(|g| g.values().cloned().collect())
                            .unwrap_or_default();
                        let info_bytes = match state.ring.read() {
                            Ok(guard) => match session.protocol {
                                ProtocolVersion::V3_1 => {
                                    let xml = build_v3_info_xml(
                                        &meta,
                                        &guard,
                                        &state.scope,
                                        &cur_snap.auth,
                                        identity.as_ref(),
                                        &conns_snapshot,
                                        level,
                                    );
                                    let frames = match chunk_v3_info_xml(xml.as_bytes()) {
                                        Ok(f) => f,
                                        Err(_) => return,
                                    };
                                    let mut out = Vec::new();
                                    for f in frames {
                                        if let Ok(enc) = f.encode() {
                                            out.extend_from_slice(&enc);
                                        }
                                    }
                                    out
                                }
                                ProtocolVersion::V4_0 => {
                                    let json_body = build_v4_info_json(
                                        &meta,
                                        &guard,
                                        &state.scope,
                                        &cur_snap.auth,
                                        identity.as_ref(),
                                        &conns_snapshot,
                                        level,
                                        filter.as_deref(),
                                    );
                                    V4Frame::json_info(1, json_body)
                                        .encode()
                                        .unwrap_or_default()
                                }
                            },
                            Err(_) => return,
                        };
                        if write_all_timed(&mut stream, &info_bytes, cur_snap.io_timeout)
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    ServerAction::StartTransfer { fetch_only } => {
                        if session_sole_station_revoked(&session, &state.scope) {
                            return;
                        }
                        let (slots, snap_end) = init_active_slots(&session, &state.ring, peer);
                        active_slots = slots;
                        slot_claims.clear();
                        fetch_only_mode = fetch_only;
                        fetch_snapshot_end = snap_end;
                        transfer_finished = false;
                    }
                    ServerAction::Close => return,
                }
            }
        }

        // If streaming or fetching, drain available matching packets from RingBuffer.
        let mut more_pending = false;
        if !transfer_finished
            && matches!(
                session.phase,
                ServerPhase::Streaming | ServerPhase::Fetching
            )
        {
            if session_sole_station_revoked(&session, &state.scope) {
                return;
            }
            let cur_snap = current_snapshot(&state, &snapshot);

            match drain_matching_packets(
                &mut stream,
                &session,
                &mut active_slots,
                &mut slot_claims,
                &state.ring,
                peer,
                &state.scope,
                &cur_snap.auth,
                identity.as_ref(),
                fetch_only_mode,
                fetch_snapshot_end,
                cur_snap.io_timeout,
            )
            .await
            {
                Ok(DrainResult::MorePending) => more_pending = true,
                Ok(DrainResult::Finished) => {
                    if write_all_timed(&mut stream, b"END", cur_snap.io_timeout)
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = timeout(cur_snap.io_timeout, stream.flush()).await;
                    if fetch_only_mode {
                        return;
                    }
                    // Bounded TIME/DATA window completed; wait for INFO/BYE or EOF without re-emitting END.
                    transfer_finished = true;
                    session.phase = ServerPhase::Fetching;
                    idle_deadline = Instant::now() + cur_snap.io_timeout;
                    sync_connection_info(&connections, conn_id, peer, &ctime, &session, None);
                }
                Ok(DrainResult::CaughtUp) => {}
                Err(()) => return,
            }
        }

        tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    return;
                }
            }
            scope_changed = scope_rx.changed() => {
                if scope_changed.is_ok() && session_sole_station_revoked(&session, &state.scope) {
                    return;
                }
            }
            read_res = stream.read(&mut tmp) => {
                match read_res {
                    Ok(0) | Err(_) => return,
                    Ok(n) => {
                        let slice = if pending_lf {
                            pending_lf = false;
                            tmp[..n].strip_prefix(b"\n").unwrap_or(&tmp[..n])
                        } else {
                            &tmp[..n]
                        };
                        recv_buf.extend_from_slice(slice);
                        // With no terminator, check only the unconsumed partial line: a complete
                        // line (oversized or not) is classified by the dispatch loop above.
                        if try_read_command_line(&recv_buf).is_none()
                            && recv_buf.len() > framing_ceiling
                        {
                            let cur_snap = current_snapshot(&state, &snapshot);
                            let wire = match session.protocol {
                                ProtocolVersion::V3_1 => {
                                    "ERROR\rSeedLink command line too long\r\n"
                                }
                                ProtocolVersion::V4_0 => {
                                    "ERROR ARGUMENTS SeedLink command line too long\r\n"
                                }
                            };
                            let _ = write_all_timed(
                                &mut stream,
                                wire.as_bytes(),
                                cur_snap.io_timeout,
                            )
                            .await;
                            return;
                        }
                        if recv_buf.len() > 65_536 {
                            return;
                        }
                    }
                }
            }
            _ = tokio::task::yield_now(), if more_pending => {}
            seq_changed = seq_rx.changed(), if !more_pending && session.phase == ServerPhase::Streaming => {
                if seq_changed.is_err() {
                    return;
                }
            }
            _ = sleep_until(idle_deadline), if !more_pending && session.phase != ServerPhase::Streaming => {
                return;
            }
        }
    }
}

fn current_snapshot(
    state: &ServerState,
    fallback: &SeedcrustRuntimeSnapshot,
) -> SeedcrustRuntimeSnapshot {
    state
        .config
        .read()
        .map(|g| g.clone())
        .unwrap_or_else(|_| fallback.clone())
}

async fn write_all_timed<S>(stream: &mut S, bytes: &[u8], io_timeout: Duration) -> Result<(), ()>
where
    S: AsyncWrite + Unpin,
{
    match timeout(io_timeout, stream.write_all(bytes)).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(()),
    }
}

fn sync_connection_info(
    registry: &ConnectionRegistry,
    conn_id: u64,
    peer: SocketAddr,
    ctime: &str,
    session: &ServerSession,
    pending_station: Option<&str>,
) {
    let mut stations: Vec<String> = session
        .slots
        .iter()
        .map(|s| s.station_pattern.clone())
        .collect();
    if let Some(pending) = pending_station
        && !stations.iter().any(|s| s == pending)
    {
        stations.push(pending.to_string());
    }
    let phase = match session.phase {
        ServerPhase::Handshaking => "handshaking",
        ServerPhase::Streaming => "streaming",
        ServerPhase::Fetching => "fetching",
        ServerPhase::Closed => "closed",
    };
    let info = ConnectionInfo {
        host: peer.ip().to_string(),
        port: peer.port(),
        ctime: ctime.to_string(),
        protocol: session.protocol.to_string(),
        user_agent: session.user_agent.clone(),
        phase: phase.to_string(),
        stations,
    };
    if let Ok(mut guard) = registry.write() {
        guard.insert(conn_id, info);
    }
}

fn check_station_precondition(
    raw_line: &str,
    session: &ServerSession,
    scope: &ScopeState,
    auth: &Authenticator,
    identity: Option<&AuthIdentity>,
) -> Option<ServerReply> {
    if !session.authenticated || session.phase != ServerPhase::Handshaking {
        return None;
    }
    let Ok(Command::Station(arg)) = Command::parse(raw_line, Some(session.protocol)) else {
        return None;
    };
    let pat = arg.to_station_id();
    if pat.contains('*') || pat.contains('?') {
        return None;
    }
    if !scope.is_station_visible(&pat) || !auth.allows_station(identity, &pat) {
        return Some(ServerReply::Error {
            code: Some(V4ErrorCode::Unauthorized),
            message: Some(format!("station {pat} not visible or unauthorized")),
            extended: Some(format!("station {pat} not visible or unauthorized")),
        });
    }
    None
}

fn session_sole_station_revoked(session: &ServerSession, scope: &ScopeState) -> bool {
    if session.phase == ServerPhase::Handshaking {
        return false;
    }
    if let Some(single) = &session.single_station_default
        && session.slots.len() == 1
        && session.slots[0].station_pattern == *single
        && !single.contains('*')
        && !single.contains('?')
        && !scope.is_station_visible(single)
    {
        return true;
    }
    session.protocol == ProtocolVersion::V3_1
        && session.slots.len() == 1
        && !session.slots[0].station_pattern.contains('*')
        && !session.slots[0].station_pattern.contains('?')
        && !scope.is_station_visible(&session.slots[0].station_pattern)
}

fn parse_window_time(raw: Option<&String>) -> Option<NsTime> {
    let s = raw?;
    let iso = crust_slink_proto::to_iso_datetime(s).ok()?;
    NsTime::parse_str(&iso).ok()
}

fn init_active_slots(
    session: &ServerSession,
    ring: &Arc<RwLock<RingBuffer>>,
    peer: SocketAddr,
) -> (Vec<ActiveSlotRuntime>, u64) {
    let guard = match ring.read() {
        Ok(g) => g,
        Err(_) => return (Vec::new(), 1),
    };
    let next_seq = guard.next_seq();
    let oldest_seq = guard.oldest_seq().unwrap_or(next_seq);

    let mut slots = Vec::with_capacity(session.slots.len());
    for slot in &session.slots {
        let start_time = parse_window_time(slot.start_time.as_ref());
        let end_time = parse_window_time(slot.end_time.as_ref());
        let cursor_seq = match slot.start_seq {
            Some(SL_ALL_DATA_SEQUENCE) => oldest_seq,
            Some(n) => match session.protocol {
                // Past the ring head (ring was reset): replay from oldest instead of waiting silently.
                ProtocolVersion::V4_0 if n > next_seq => oldest_seq,
                ProtocolVersion::V4_0 => {
                    // Per-station resumes (crustarc) often carry an old seq for a quiet station: only
                    // report when that station really had packets evicted at or after `n`.
                    let lost = ring_skipped(n, oldest_seq).and_then(|all| {
                        let pat = &slot.station_pattern;
                        if pat.contains(['*', '?']) {
                            Some(all)
                        } else {
                            guard.evicted_since(pat, n)
                        }
                    });
                    if let Some(skipped) = lost {
                        let total = record_ring_loss("request_older_than_ring", skipped);
                        tracing::warn!(
                            kind = "request_older_than_ring",
                            skipped,
                            total,
                            peer = %peer,
                            station = %slot.station_pattern,
                            requested_seq = n,
                            oldest_seq,
                            protocol = "v4",
                            "ring_loss"
                        );
                    }
                    n.max(oldest_seq)
                }
                // A time window filters for itself: skipping to the wrap point would drop older data.
                ProtocolVersion::V3_1 if n == 0 && start_time.is_some() => oldest_seq,
                // v3 sequence numbers wrap, so a miss is ambiguous: no loss event there.
                ProtocolVersion::V3_1 => guard.resolve_v3_start_seq(n as u32),
            },
            None => {
                if start_time.is_some() || slot.fetch_mode {
                    oldest_seq
                } else {
                    next_seq
                }
            }
        };
        slots.push(ActiveSlotRuntime {
            slot: slot.clone(),
            cursor_seq,
            start_time,
            end_time,
            saw_past_end: false,
            finished: false,
            fresh: true,
        });
    }
    (slots, next_seq)
}

enum DrainResult {
    MorePending,
    CaughtUp,
    Finished,
}

#[allow(clippy::too_many_arguments)]
async fn drain_matching_packets<S>(
    stream: &mut S,
    session: &ServerSession,
    slots: &mut [ActiveSlotRuntime],
    slot_claims: &mut HashMap<String, Option<usize>>,
    ring: &Arc<RwLock<RingBuffer>>,
    peer: SocketAddr,
    scope: &ScopeState,
    auth: &Authenticator,
    identity: Option<&AuthIdentity>,
    fetch_only: bool,
    fetch_snapshot_end: u64,
    io_timeout: Duration,
) -> Result<DrainResult, ()>
where
    S: AsyncWrite + Unpin,
{
    if slots.is_empty() {
        return Ok(if fetch_only {
            DrainResult::Finished
        } else {
            DrainResult::CaughtUp
        });
    }

    for s in slots.iter_mut() {
        if !s.finished && (fetch_only || s.slot.fetch_mode) && s.cursor_seq >= fetch_snapshot_end {
            s.finished = true;
        }
    }

    // Track minimum cursor across unfinished slots so we read each packet once.
    let min_cursor = slots
        .iter()
        .filter(|s| !s.finished)
        .map(|s| s.cursor_seq)
        .min();
    let Some(min_cursor) = min_cursor else {
        return Ok(DrainResult::Finished);
    };

    let (packets, next_cursor, current_head, oldest): (Vec<RingPacket>, u64, u64, Option<u64>) = {
        let guard = ring.read().map_err(|_| ())?;
        let head = guard.next_seq();
        let oldest = guard.oldest_seq();
        let (pkts, next_c) = guard.read_from(min_cursor, STREAM_BATCH_LIMIT);
        (pkts, next_c, head, oldest)
    };

    // One event per session per lap (keyed on the shared min cursor, not per slot, so a
    // 1,000-station session doesn't log or count the same gap 1,000 times). read_from moves
    // every cursor past `oldest` below, so it fires once per lapping event.
    // `skipped` counts ring packets for all stations: an upper bound for this client's selection.
    let first_drain = slots.iter().any(|s| s.fresh);
    slots.iter_mut().for_each(|s| s.fresh = false);
    if let Some(skipped) = oldest.and_then(|o| client_lapped_skipped(min_cursor, o, first_drain)) {
        let total = record_ring_loss("client_lapped", skipped);
        tracing::warn!(
            kind = "client_lapped",
            skipped,
            total,
            peer = %peer,
            slots = slots.len(),
            cursor_seq = min_cursor,
            oldest_seq = oldest.unwrap_or_default(),
            protocol = ?session.protocol,
            "ring_loss"
        );
    }

    if packets.is_empty() {
        if fetch_only {
            for s in slots.iter_mut() {
                s.finished = true;
            }
            return Ok(DrainResult::Finished);
        }
        for s in slots.iter_mut() {
            if !s.finished {
                s.cursor_seq = s.cursor_seq.max(next_cursor);
                if s.slot.fetch_mode && s.cursor_seq >= fetch_snapshot_end {
                    s.finished = true;
                }
            }
        }
        return Ok(if slots.iter().all(|s| s.finished) {
            DrainResult::Finished
        } else {
            DrainResult::CaughtUp
        });
    }

    for pkt in &packets {
        if fetch_only && pkt.seq >= fetch_snapshot_end {
            for s in slots.iter_mut() {
                s.finished = true;
            }
            return Ok(DrainResult::Finished);
        }

        // Prior-match exclusion: the first slot whose pattern matches claims the station (even
        // if finished or its selectors reject), so only that slot may deliver this packet.
        let Some(idx) = claiming_slot(slot_claims, slots, &pkt.station_id) else {
            continue;
        };
        let s = &mut slots[idx];
        if s.finished {
            continue;
        }
        let slot_is_fetch = fetch_only || s.slot.fetch_mode;
        if slot_is_fetch && pkt.seq >= fetch_snapshot_end {
            s.finished = true;
            continue;
        }
        if pkt.seq < s.cursor_seq {
            continue;
        }
        // Checked after the cursor: visibility is a linear inventory lookup, too slow for every
        // packet of a full-ring scan.
        if !scope.is_station_visible(&pkt.station_id)
            || !auth.allows_station(identity, &pkt.station_id)
        {
            continue;
        }
        if !s
            .slot
            .matches(&pkt.station_id, &pkt.source_id, pkt.data_type)
        {
            continue;
        }
        if let Some(t0) = s.start_time
            && pkt.end_time < t0
        {
            continue;
        }
        if let Some(t1) = s.end_time
            && pkt.start_time > t1
        {
            if !slot_is_fetch {
                s.saw_past_end = true;
            }
            continue;
        }

        if let Ok(frames) =
            CrossVersionEncoder::encode(session.protocol, pkt.seq, &pkt.station_id, &pkt.raw)
        {
            for frame in frames {
                write_all_timed(stream, &frame.bytes, io_timeout).await?;
            }
        }
    }

    for s in slots.iter_mut() {
        if !s.finished {
            s.cursor_seq = s.cursor_seq.max(next_cursor);
            let slot_is_fetch = fetch_only || s.slot.fetch_mode;
            if (slot_is_fetch && s.cursor_seq >= fetch_snapshot_end)
                || (!slot_is_fetch && s.saw_past_end && s.cursor_seq >= current_head)
            {
                s.finished = true;
            }
        }
    }

    if slots.iter().all(|s| s.finished) {
        return Ok(DrainResult::Finished);
    }

    if fetch_only {
        if slots
            .iter()
            .any(|s| !s.finished && s.cursor_seq < fetch_snapshot_end)
        {
            return Ok(DrainResult::MorePending);
        }
        for s in slots.iter_mut() {
            s.finished = true;
        }
        return Ok(DrainResult::Finished);
    }

    if next_cursor < current_head {
        Ok(DrainResult::MorePending)
    } else {
        Ok(DrainResult::CaughtUp)
    }
}

#[cfg(test)]
mod auth_line_tests {
    use tokio::io::duplex;

    use super::*;

    fn test_state(max_auth_line_bytes: usize) -> (ServerState, tokio::sync::watch::Sender<bool>) {
        let dir = tempfile::tempdir().unwrap();
        let ring = Arc::new(RwLock::new(
            RingBuffer::open_or_create(dir.path().join("r.bin"), 32 * 1024).unwrap(),
        ));
        let (_seq_tx, seq_rx) = watch::channel(0u64);
        let mut cfg = SeedcrustConfig::default();
        cfg.server.max_auth_line_bytes = max_auth_line_bytes;
        let snapshot = SeedcrustRuntimeSnapshot::from_config(&cfg).unwrap();
        let (shutdown_tx, _) = watch::channel(false);
        (
            ServerState {
                ring,
                seq_rx,
                scope: ScopeState::new(None),
                config: Arc::new(RwLock::new(snapshot)),
                connections: Arc::new(RwLock::new(BTreeMap::new())),
                next_conn_id: Arc::new(AtomicU64::new(1)),
                started_iso: "2026-01-01T00:00:00Z".to_string(),
            },
            shutdown_tx,
        )
    }

    /// Spawn the real handler over a duplex stream and return the client half.
    async fn spawn_client(
        state: ServerState,
        shutdown_tx: &tokio::sync::watch::Sender<bool>,
        cap: usize,
    ) -> tokio::io::DuplexStream {
        let (client, server) = duplex(cap);
        let peer: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let connections = Arc::clone(&state.connections);
        let shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            handle_client_stream(server, peer, state, shutdown_rx, connections, 1).await;
        });
        client
    }

    async fn read_available(stream: &mut tokio::io::DuplexStream) -> Vec<u8> {
        let mut out = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            match timeout(Duration::from_millis(200), stream.read(&mut tmp)).await {
                Ok(Ok(0)) | Err(_) => break,
                Ok(Ok(n)) => out.extend_from_slice(&tmp[..n]),
                Ok(Err(_)) => break,
            }
        }
        out
    }

    /// Read until `needle` appears (or EOF / timeout), returning everything read.
    async fn read_until(stream: &mut tokio::io::DuplexStream, needle: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            if out.windows(needle.len()).any(|w| w == needle) {
                return out;
            }
            match timeout(Duration::from_secs(2), stream.read(&mut tmp)).await {
                Ok(Ok(0)) | Err(_) => return out,
                Ok(Ok(n)) => out.extend_from_slice(&tmp[..n]),
                Ok(Err(_)) => return out,
            }
        }
    }

    const OVERFLOW_V4: &[u8] = b"ERROR ARGUMENTS SeedLink command line too long\r\n";
    const OVERFLOW_V3: &[u8] = b"ERROR\rSeedLink command line too long\r\n";

    #[tokio::test]
    async fn auth_line_limit_preserves_framing_and_bounds_partial_input() {
        // 1. Cap 8192: an exactly-8192-byte AUTH, split across reads with fragmented CRLF,
        //    gets a normal AUTH reply and the session stays usable afterwards.
        let (state, shutdown_tx) = test_state(8192);
        let mut client = spawn_client(state, &shutdown_tx, 64).await;
        let token = "T".repeat(8192 - "AUTH JWT ".len());
        let auth = format!("SLPROTO 4.0\r\nAUTH JWT {token}\r\n");
        assert_eq!(auth.len() - "SLPROTO 4.0\r\n".len() - 2, 8192);
        let (head, tail) = auth.split_at(auth.len() - 1);
        for chunk in [head.as_bytes(), tail.as_bytes()] {
            client.write_all(chunk).await.unwrap();
        }
        let resp = read_until(&mut client, b"ERROR AUTH").await;
        assert!(
            String::from_utf8_lossy(&resp).contains("OK\r\nERROR AUTH"),
            "unexpected reply: {:?}",
            String::from_utf8_lossy(&resp)
        );
        client.write_all(b"HELLO\r\n").await.unwrap();
        let resp = read_until(&mut client, b"SeedLink").await;
        assert!(
            String::from_utf8_lossy(&resp).contains("SeedLink"),
            "session unusable after AUTH: {:?}",
            String::from_utf8_lossy(&resp)
        );

        // 2. Cap 8192: a partial line without CR/LF crossing the cap errors and closes.
        let (state, shutdown_tx) = test_state(8192);
        let mut client = spawn_client(state, &shutdown_tx, 4096).await;
        client.write_all(b"SLPROTO 4.0\r\n").await.unwrap();
        assert_eq!(read_until(&mut client, b"OK\r\n").await, b"OK\r\n");
        client.write_all(&vec![b'A'; 8193]).await.unwrap();
        let resp = read_until(&mut client, OVERFLOW_V4).await;
        assert!(resp.ends_with(OVERFLOW_V4), "{:?}", resp.len());
        let eof = read_available(&mut client).await;
        assert!(eof.is_empty(), "expected EOF after overflow, got {eof:?}");

        // 3. Cap 8192: a complete oversized AUTH line (with terminator) also errors and closes.
        let (state, shutdown_tx) = test_state(8192);
        let mut client = spawn_client(state, &shutdown_tx, 8192).await;
        client.write_all(b"SLPROTO 4.0\r\n").await.unwrap();
        assert_eq!(read_until(&mut client, b"OK\r\n").await, b"OK\r\n");
        client
            .write_all(format!("AUTH JWT {}\r\n", "T".repeat(8184)).as_bytes())
            .await
            .unwrap();
        let resp = read_until(&mut client, OVERFLOW_V4).await;
        assert!(resp.ends_with(OVERFLOW_V4), "{:?}", resp.len());
        assert!(read_available(&mut client).await.is_empty());

        // 4. v3 framing overflow uses the v3 error shape.
        let (state, shutdown_tx) = test_state(8192);
        let mut client = spawn_client(state, &shutdown_tx, 8192).await;
        client.write_all(&vec![b'S'; 8193]).await.unwrap();
        let resp = read_until(&mut client, OVERFLOW_V3).await;
        assert!(resp.ends_with(OVERFLOW_V3), "{:?}", resp.len());
        assert!(read_available(&mut client).await.is_empty());

        // 5. Lowered cap 1024: a 256-byte non-AUTH command keeps the ordinary 255-byte error,
        //    while an AUTH inside the configured cap is accepted by the parser.
        let (state, shutdown_tx) = test_state(1024);
        let mut client = spawn_client(state, &shutdown_tx, 4096).await;
        client.write_all(b"SLPROTO 4.0\r\n").await.unwrap();
        assert_eq!(read_until(&mut client, b"OK\r\n").await, b"OK\r\n");
        let long = format!("STATION {}\r\n", "A".repeat(248));
        assert_eq!(long.len() - 2, 256);
        client.write_all(long.as_bytes()).await.unwrap();
        let resp = read_until(&mut client, b"byte limit").await;
        let text = String::from_utf8_lossy(&resp);
        assert!(
            text.contains("ERROR ARGUMENTS SeedLink command exceeds 255 byte limit (256 bytes)"),
            "unexpected reply: {text}"
        );
        // An in-cap AUTH is parsed (here it reaches verification and is rejected as a
        // credential error, not as an oversize line).
        client
            .write_all(format!("AUTH JWT {}\r\n", "T".repeat(1000)).as_bytes())
            .await
            .unwrap();
        let resp = read_until(&mut client, b"ERROR AUTH").await;
        let text = String::from_utf8_lossy(&resp);
        assert!(
            text.contains("ERROR AUTH invalid credentials"),
            "in-cap AUTH was not parsed as AUTH: {text}"
        );
    }
}

#[cfg(test)]
mod ring_loss_tests {
    use super::*;

    #[test]
    fn auth_line_limit_config_bounds() {
        let cfg = SeedcrustConfig::default();
        assert_eq!(
            SeedcrustRuntimeSnapshot::from_config(&cfg)
                .unwrap()
                .max_auth_line_bytes,
            crust_slink_proto::command::DEFAULT_MAX_AUTH_LINE_BYTES
        );
        for ok in [255, 1024, 65_536] {
            let mut cfg = SeedcrustConfig::default();
            cfg.server.max_auth_line_bytes = ok;
            assert_eq!(
                SeedcrustRuntimeSnapshot::from_config(&cfg)
                    .unwrap()
                    .max_auth_line_bytes,
                ok
            );
        }
        for bad in [0, 254, 65_537] {
            let mut cfg = SeedcrustConfig::default();
            cfg.server.max_auth_line_bytes = bad;
            let err = SeedcrustRuntimeSnapshot::from_config(&cfg).err().unwrap();
            assert!(
                err.contains("max_auth_line_bytes"),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn claiming_slot_picks_first_matching_pattern_and_caches_it() {
        let mut session = ServerSession::new(false);
        for cmd in [
            "STATION AB XX",
            "STATION * XX",
            "STATION AB XX",
            "DATA",
            "END",
        ] {
            session.handle_command(cmd);
        }
        let dir = tempfile::tempdir().unwrap();
        let ring = Arc::new(RwLock::new(
            RingBuffer::open_or_create(dir.path().join("c.bin"), 32 * 1024).unwrap(),
        ));
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let (mut slots, _) = init_active_slots(&session, &ring, peer);
        assert_eq!(slots.len(), 3);
        let mut claims = HashMap::new();

        assert_eq!(claiming_slot(&mut claims, &slots, "XX_AB"), Some(0));
        assert_eq!(claiming_slot(&mut claims, &slots, "XX_CD"), Some(1));
        assert_eq!(claiming_slot(&mut claims, &slots, "YY_CD"), None);
        // Cached: answers stay the same even if the slots were changed underneath.
        slots.clear();
        assert_eq!(claiming_slot(&mut claims, &slots, "XX_AB"), Some(0));
        assert_eq!(claims.len(), 3);
    }

    #[test]
    fn v3_time_window_with_seq_zero_still_starts_at_oldest_across_a_wrap() {
        use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
        let dir = tempfile::tempdir().unwrap();
        let mut rb = RingBuffer::open_or_create(dir.path().join("w.bin"), 32 * 1024).unwrap();
        rb.set_next_seq(0x00FF_FFFF);
        let sid = SourceId::from_nslc("XX", "WRAP", "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 1, 1, 0, 0, 0, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        let rec = pack_v2(&opts, SampleSlice::I32(&[1, 2, 3]))
            .unwrap()
            .0
            .pop()
            .unwrap();
        rb.append(&rec).unwrap();
        rb.append(&rec).unwrap();
        let ring = Arc::new(RwLock::new(rb));
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();

        let start = |data: &str| {
            let mut session = ServerSession::new(false);
            session.handle_command("STATION WRAP XX");
            session.handle_command(data);
            session.handle_command("END");
            init_active_slots(&session, &ring, peer).0[0].cursor_seq
        };
        assert_eq!(start("DATA 000000"), 0x0100_0000);
        assert_eq!(start("DATA 000000 2024,01,01,00,00,00"), 0x00FF_FFFF);
    }

    #[test]
    fn ring_skipped_detects_only_older_cursors() {
        assert_eq!(ring_skipped(5, 10), Some(5));
        assert_eq!(ring_skipped(10, 10), None);
        assert_eq!(ring_skipped(11, 10), None);
    }

    #[test]
    fn client_lapped_not_reported_for_clamp_then_evict_race() {
        // init clamps the cursor to oldest (10); one append evicts it before the first drain.
        assert_eq!(client_lapped_skipped(10, 11, true), None);
        // after the first drain, a real lap is still reported
        assert_eq!(client_lapped_skipped(10, 11, false), Some(1));
        assert_eq!(client_lapped_skipped(11, 11, false), None);
    }

    #[test]
    fn record_ring_loss_accumulates_per_kind() {
        let a = record_ring_loss("client_lapped", 3);
        assert_eq!(record_ring_loss("client_lapped", 4), a + 4);
    }
}
