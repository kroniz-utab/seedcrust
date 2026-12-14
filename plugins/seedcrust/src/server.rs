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
    Command, CrossVersionEncoder, HelloResponse, InfoLevel, ProtocolVersion, SL_ALL_DATA_SEQUENCE,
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
    pub auth: Authenticator,
}

impl SeedcrustRuntimeSnapshot {
    pub fn from_config(cfg: &SeedcrustConfig) -> Result<Self, String> {
        let auth = Authenticator::from_config(cfg.server.require_auth, &cfg.auth)?;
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

    let mut session =
        ServerSession::new(snapshot.auth.require_auth()).with_max_slots(snapshot.max_station_slots);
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
                        // CONNECTIONS rows carry transport host, port and user agent: only a
                        // loopback peer gets them, so a remote caller cannot fingerprint other
                        // clients. Other INFO levels are unchanged, hence the level check keeps
                        // the registry lock out of e.g. INFO STREAMS.
                        let conns_snapshot: Vec<ConnectionInfo> =
                            if peer.ip().to_canonical().is_loopback()
                                && matches!(level, InfoLevel::Connections | InfoLevel::All)
                            {
                                connections
                                    .read()
                                    .map(|g| g.values().cloned().collect())
                                    .unwrap_or_default()
                            } else {
                                Vec::new()
                            };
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
mod ring_loss_tests {
    use super::*;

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

#[cfg(test)]
mod info_connections_tests {
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicU64;
    use std::sync::{Arc, RwLock};

    use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
    use crust_slink_proto::{
        PAYLOAD_FMT_JSON, PAYLOAD_SUB_JSON_INFO, V3Frame, V4Frame, extract_v3_info_xml,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
    use tokio::sync::watch;

    use super::{
        ConnectionInfo, ConnectionRegistry, SeedcrustRuntimeSnapshot, ServerState,
        handle_client_stream,
    };
    use crate::config::{AuthConfig, SeedcrustConfig, UserPassEntry};
    use crate::ringbuffer::RingBuffer;
    use crate::scope::ScopeState;

    /// Registry seeded with one connection the caller does not own, so an unfiltered
    /// CONNECTIONS reply would leak its host, port and user agent.
    fn seeded_registry() -> ConnectionRegistry {
        let mut map = BTreeMap::new();
        map.insert(
            7,
            ConnectionInfo {
                host: "203.0.113.9".to_string(),
                port: 41234,
                ctime: "2024-01-01T00:00:00Z".to_string(),
                protocol: "4.0".to_string(),
                user_agent: Some("other-client/9.9".to_string()),
                phase: "streaming".to_string(),
                stations: vec!["XX_OPEN".to_string()],
            },
        );
        Arc::new(RwLock::new(map))
    }

    struct Fixture {
        state: ServerState,
        shutdown_tx: watch::Sender<bool>,
        shutdown_rx: watch::Receiver<bool>,
        _dir: tempfile::TempDir,
    }

    async fn fixture(cfg: &SeedcrustConfig, stations: &[&str]) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let mut rb = RingBuffer::open_or_create(dir.path().join("c.bin"), 256 * 1024).unwrap();
        for (idx, sta) in stations.iter().enumerate() {
            let sid = SourceId::from_nslc("XX", sta, "00", "BHZ").unwrap();
            let t = NsTime::from_ymd_hms_ns(2024, 5, 1, 12, 0, idx as u8, 0).unwrap();
            let mut opts = PackOptions::new(sid, t, 100.0);
            opts.encoding = Encoding::Steim2;
            opts.record_len = 512;
            let rec = pack_v2(&opts, SampleSlice::I32(&[idx as i32]))
                .unwrap()
                .0
                .pop()
                .unwrap();
            rb.append(&rec).unwrap();
        }
        let snap = SeedcrustRuntimeSnapshot::from_config(cfg).unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = ServerState {
            ring: Arc::new(RwLock::new(rb)),
            seq_rx: watch::channel(0u64).1,
            scope: ScopeState::new(None),
            config: Arc::new(RwLock::new(snap)),
            connections: seeded_registry(),
            next_conn_id: Arc::new(AtomicU64::new(1)),
            started_iso: "2024-01-01T00:00:00Z".to_string(),
        };
        Fixture {
            state,
            shutdown_tx,
            shutdown_rx,
            _dir: dir,
        }
    }

    fn spawn_session(
        fx: &Fixture,
        peer: SocketAddr,
        conn_id: u64,
    ) -> (DuplexStream, tokio::task::JoinHandle<()>) {
        let (client, server) = duplex(64 * 1024);
        let state = fx.state.clone();
        let connections = Arc::clone(&fx.state.connections);
        let shutdown_rx = fx.shutdown_rx.clone();
        let handle = tokio::spawn(async move {
            handle_client_stream(server, peer, state, shutdown_rx, connections, conn_id).await;
        });
        (client, handle)
    }

    /// Read `count` `OK\r\n` replies straight from the client end.
    async fn read_ok(client: &mut DuplexStream, count: usize) {
        let mut buf = vec![0u8; count * 4];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf, b"OK\r\n".repeat(count));
    }

    async fn read_v4_json(client: &mut DuplexStream) -> serde_json::Value {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = client.read(&mut chunk).await.unwrap();
            assert!(n > 0, "unexpected EOF waiting for v4 INFO JSON frame");
            buf.extend_from_slice(&chunk[..n]);
            if let Some((
                V4Frame::Packet {
                    format: PAYLOAD_FMT_JSON,
                    subformat: PAYLOAD_SUB_JSON_INFO,
                    payload,
                    ..
                },
                _,
            )) = V4Frame::try_decode(&buf).unwrap()
            {
                return serde_json::from_slice(&payload).unwrap();
            }
        }
    }

    async fn read_v3_xml(client: &mut DuplexStream) -> String {
        let mut buf = Vec::new();
        let mut xml = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = client.read(&mut chunk).await.unwrap();
            assert!(n > 0, "unexpected EOF waiting for v3 SLINFO XML frame");
            buf.extend_from_slice(&chunk[..n]);
            let mut done = false;
            while let Some((V3Frame::Info { continued, payload }, used)) =
                V3Frame::try_decode(&buf).unwrap()
            {
                buf.drain(..used);
                xml.extend_from_slice(extract_v3_info_xml(&payload).unwrap());
                if !continued {
                    done = true;
                    break;
                }
            }
            if done {
                return String::from_utf8(xml).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn info_connections_and_all_hide_rows_for_non_loopback_peers() {
        let fx = fixture(&SeedcrustConfig::default(), &["OPEN", "SECR"]).await;
        let loopback: SocketAddr = "127.0.0.1:5555".parse().unwrap();
        let remote: SocketAddr = "192.0.2.10:5555".parse().unwrap();

        let mut lb = spawn_session(&fx, loopback, 1).0;
        lb.write_all(b"SLPROTO 4.0\r\nINFO CONNECTIONS\r\n")
            .await
            .unwrap();
        read_ok(&mut lb, 1).await;
        let lb_json = read_v4_json(&mut lb).await;
        assert!(
            lb_json["connections"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["host"] == "203.0.113.9"),
            "loopback caller must see the seeded connection: {lb_json}"
        );

        let mut rm = spawn_session(&fx, remote, 2).0;
        rm.write_all(b"SLPROTO 4.0\r\nINFO CONNECTIONS\r\n")
            .await
            .unwrap();
        read_ok(&mut rm, 1).await;
        let rm_json = read_v4_json(&mut rm).await;
        assert_eq!(
            rm_json["connections"],
            serde_json::json!([]),
            "remote caller must get an empty connection list: {rm_json}"
        );
        assert!(!rm_json.to_string().contains("203.0.113.9"));
        assert!(!rm_json.to_string().contains("other-client/9.9"));

        // ALL suppresses only the connection rows: station rows still follow scope rules.
        rm.write_all(b"INFO ALL\r\n").await.unwrap();
        let rm_all = read_v4_json(&mut rm).await;
        assert_eq!(
            rm_all["connections"],
            serde_json::json!([]),
            "remote INFO ALL must hide connection rows: {rm_all}"
        );
        assert_eq!(
            rm_all["station"].as_array().unwrap().len(),
            2,
            "remote INFO ALL must keep station rows: {rm_all}"
        );
        assert!(rm_all.get("capabilities").is_some());

        // STREAMS is untouched by the caller check.
        rm.write_all(b"INFO STREAMS\r\n").await.unwrap();
        let rm_streams = read_v4_json(&mut rm).await;
        assert_eq!(rm_streams["station"].as_array().unwrap().len(), 2);

        // IPv6 loopback and IPv4-mapped loopback both count as loopback.
        for (idx, addr) in ["[::1]:5555", "[::ffff:127.0.0.1]:5555"].iter().enumerate() {
            let mut c = spawn_session(&fx, addr.parse().unwrap(), 10 + idx as u64).0;
            c.write_all(b"SLPROTO 4.0\r\nINFO CONNECTIONS\r\n")
                .await
                .unwrap();
            read_ok(&mut c, 1).await;
            let js = read_v4_json(&mut c).await;
            assert!(
                js["connections"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["host"] == "203.0.113.9"),
                "mapped/IPv6 loopback peer {addr} must see connections: {js}"
            );
        }
        let _ = fx.shutdown_tx.send(true);
    }

    #[tokio::test]
    async fn info_connections_v3_hides_rows_for_non_loopback_peer() {
        let fx = fixture(&SeedcrustConfig::default(), &["OPEN"]).await;
        let remote: SocketAddr = "192.0.2.10:5555".parse().unwrap();
        let mut rm = spawn_session(&fx, remote, 1).0;
        // Negotiate v4, then switch to v3.1, as the existing loopback integration test does.
        rm.write_all(b"SLPROTO 4.0\r\nSLPROTO 3.1\r\nINFO CONNECTIONS\r\n")
            .await
            .unwrap();
        read_ok(&mut rm, 2).await;
        let xml = read_v3_xml(&mut rm).await;
        assert!(
            !xml.contains("<connection "),
            "remote v3 caller must get no <connection> elements: {xml}"
        );
        assert!(xml.contains("<seedlink "));
        assert!(xml.contains("<station "), "stations still listed: {xml}");

        rm.write_all(b"INFO ALL\r\n").await.unwrap();
        let xml_all = read_v3_xml(&mut rm).await;
        assert!(!xml_all.contains("<connection "));
        assert!(xml_all.contains("<station "));
        let _ = fx.shutdown_tx.send(true);
    }

    #[tokio::test]
    async fn info_connections_authenticated_remote_is_still_hidden() {
        // require_auth = true and the remote authenticates: the old identity check let the rows
        // through for an authenticated caller, so this is the regression that matters.
        let mut cfg = SeedcrustConfig::default();
        cfg.server.require_auth = true;
        let cred = "alice-fixture-input".to_string();
        cfg.auth = AuthConfig {
            users: vec![UserPassEntry {
                username: "alice".to_string(),
                password_hash: crate::auth::hash_password_sha256(&cred),
                allow_stations: vec!["XX_OPEN".to_string()],
            }],
            ..Default::default()
        };
        let fx = fixture(&cfg, &["OPEN"]).await;

        let remote: SocketAddr = "192.0.2.10:5555".parse().unwrap();
        let mut rm = spawn_session(&fx, remote, 1).0;
        rm.write_all(
            format!("SLPROTO 4.0\r\nAUTH USERPASS alice {cred}\r\nINFO CONNECTIONS\r\n").as_bytes(),
        )
        .await
        .unwrap();
        read_ok(&mut rm, 2).await;
        let js = read_v4_json(&mut rm).await;
        assert_eq!(
            js["connections"],
            serde_json::json!([]),
            "authenticated remote caller must still not see connection details: {js}"
        );

        // Loopback with the same auth still respects require_auth and sees rows once authenticated.
        let loopback: SocketAddr = "127.0.0.1:5555".parse().unwrap();
        let mut lb = spawn_session(&fx, loopback, 2).0;
        lb.write_all(
            format!("SLPROTO 4.0\r\nAUTH USERPASS alice {cred}\r\nINFO CONNECTIONS\r\n").as_bytes(),
        )
        .await
        .unwrap();
        read_ok(&mut lb, 2).await;
        let lb_js = read_v4_json(&mut lb).await;
        assert!(
            lb_js["connections"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["host"] == "203.0.113.9"),
            "authenticated loopback caller still sees rows: {lb_js}"
        );
        let _ = fx.shutdown_tx.send(true);
    }
}
