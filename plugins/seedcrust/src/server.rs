use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::BufReader;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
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
use crate::config::{AuthConfig, SeedcrustConfig};
use crate::drivers::health::SharedStatuses;
use crate::info::{
    ConnectionInfo, ServerMetadata, build_cat_response, build_v3_info_xml, build_v4_info_json,
};
use crate::ringbuffer::{ReadResume, RingBuffer};
use crate::scope::ScopeState;

const STREAM_BATCH_LIMIT: usize = 64;
// Records scanned per batch. A scanned record is read and its header parsed (about 2 µs) even
// when the filter rejects it, so a batch costs at most ~2 ms of disk-thread time, and the 1024
// bounds how long a client whose streams are rare can hold a blocking thread. A sealed segment
// without a wanted stream costs only its stream count.
const STREAM_SCAN_LIMIT: usize = 1024;

pub type ConnectionRegistry = Arc<RwLock<BTreeMap<u64, ConnectionInfo>>>;

/// Live connections per canonical peer IP, shared by every listener (#107).
pub type PerIpCounts = Arc<Mutex<HashMap<IpAddr, usize>>>;

pub struct PerIpGuard {
    ip: IpAddr,
    counts: PerIpCounts,
}

impl Drop for PerIpGuard {
    fn drop(&mut self) {
        let mut m = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = m.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.ip);
            }
        }
    }
}

/// Count `peer` against `cap` live connections per IP.
///
/// `Ok(None)`: not counted (cap `0` or loopback). `Err(ip)`: `ip` is at the cap.
pub fn admit_peer(
    counts: &PerIpCounts,
    peer: IpAddr,
    cap: usize,
) -> Result<Option<PerIpGuard>, IpAddr> {
    let ip = peer.to_canonical();
    if cap == 0 || ip.is_loopback() {
        return Ok(None);
    }
    let mut m = counts.lock().unwrap_or_else(PoisonError::into_inner);
    let n = m.entry(ip).or_insert(0);
    if *n >= cap {
        return Err(ip);
    }
    *n += 1;
    Ok(Some(PerIpGuard {
        ip,
        counts: Arc::clone(counts),
    }))
}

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
    pub per_ip: PerIpCounts,
    pub next_conn_id: Arc<AtomicU64>,
    pub started_iso: String,
    pub drivers: SharedStatuses,
}

#[derive(Clone)]
pub struct SeedcrustRuntimeSnapshot {
    pub software: String,
    pub organization: String,
    pub single_station: Option<String>,
    pub io_timeout: Duration,
    pub max_connections: usize,
    /// Max concurrent connections per remote IP across all listeners (`0` = off).
    pub connections_per_ip: usize,
    pub max_station_slots: usize,
    pub max_auth_failures: u32,
    pub auth_failure_delay: Duration,
    pub max_auth_line_bytes: usize,
    pub allow_plaintext_auth: bool,
    pub auth: Authenticator,
}

impl SeedcrustRuntimeSnapshot {
    pub fn from_config(cfg: &SeedcrustConfig) -> Result<Self, String> {
        reject_remote_auth_sources(&cfg.auth)?;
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
            connections_per_ip: cfg.server.connections_per_ip,
            max_station_slots: cfg.server.max_station_slots,
            max_auth_failures: cfg.server.max_auth_failures,
            auth_failure_delay: Duration::from_millis(cfg.server.auth_failure_delay_ms),
            max_auth_line_bytes,
            allow_plaintext_auth: cfg.server.allow_plaintext_auth,
            auth,
        })
    }

    /// Whether a client may log in: over TLS, from loopback, or when plaintext logins are allowed.
    fn login_allowed(&self, tls: bool, peer: SocketAddr) -> bool {
        tls || self.allow_plaintext_auth || peer.ip().to_canonical().is_loopback()
    }

    /// `login_allowed = false` leaves out the `AUTH:*` capabilities.
    pub fn metadata(&self, started_iso: &str, login_allowed: bool) -> ServerMetadata {
        let mut caps = vec![
            "SLPROTO:3.1".to_string(),
            "SLPROTO:4.0".to_string(),
            "CAP".to_string(),
            "EXTREPLY".to_string(),
            "TIME".to_string(),
            "SEQWILDCARD".to_string(),
        ];
        if login_allowed && self.auth.supports_userpass() {
            caps.push("AUTH:USERPASS".to_string());
        }
        if login_allowed && self.auth.supports_jwt() {
            caps.push("AUTH:JWT".to_string());
        }
        ServerMetadata {
            software: self.software.clone(),
            organization: self.organization.clone(),
            started_iso: started_iso.to_string(),
            capabilities: caps,
            drivers: None,
        }
    }
}

/// `seedcrust` never refreshes remote JWKS/OIDC keys, so a configured remote source would
/// silently reject every token it signed. Reject it at startup and on reload instead.
fn reject_remote_auth_sources(auth: &AuthConfig) -> Result<(), String> {
    let mut unsupported = Vec::new();
    if auth.jwt_jwks_urls.iter().any(|u| !u.trim().is_empty()) {
        unsupported.push("auth.jwt_jwks_urls");
    }
    if auth.jwt_oidc_issuers.iter().any(|u| !u.trim().is_empty()) {
        unsupported.push("auth.jwt_oidc_issuers");
    }
    if unsupported.is_empty() {
        return Ok(());
    }
    let verb = if unsupported.len() == 1 { "is" } else { "are" };
    Err(format!(
        "{} {verb} unsupported by seedcrust; configure a local JWT key",
        unsupported.join(" and ")
    ))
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

/// Run a SeedLink accept loop (TLS when `tls` is set) until `shutdown_rx` becomes `true`.
pub async fn run_listener(
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    state: ServerState,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let kind = if tls.is_some() { "TLS" } else { "TCP" };
    let max_conns = state
        .config
        .read()
        .map(|g| g.max_connections)
        .unwrap_or(1024);
    let permits = Arc::new(Semaphore::new(max_conns));
    let mut reject_log = RejectLog::default();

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
                        let cap = state
                            .config
                            .read()
                            .map(|g| g.connections_per_ip)
                            .unwrap_or(0);
                        let ip_guard = match admit_peer(&state.per_ip, peer.ip(), cap) {
                            Ok(guard) => guard,
                            Err(ip) => {
                                reject_log.note(kind, ip, cap);
                                drop(tcp);
                                continue;
                            }
                        };
                        let Ok(permit) = permits.clone().try_acquire_owned() else {
                            drop(tcp);
                            continue;
                        };
                        let conn_id = state.next_conn_id.fetch_add(1, Ordering::Relaxed);
                        let reg = Arc::clone(&state.connections);
                        let acc = tls.clone();
                        let st = state.clone();
                        let sd = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _ip_guard = ip_guard;
                            let _ = tcp.set_nodelay(true);
                            match acc {
                                None => {
                                    handle_client_stream(tcp, peer, false, st, sd, reg, conn_id).await;
                                }
                                Some(acc) => {
                                    let io_timeout = st
                                        .config
                                        .read()
                                        .map(|g| g.io_timeout)
                                        .unwrap_or(Duration::from_secs(30));
                                    match timeout(io_timeout, acc.accept(tcp)).await {
                                        Ok(Ok(tls_stream)) => {
                                            handle_client_stream(tls_stream, peer, true, st, sd, reg, conn_id).await;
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
                                }
                            }
                        });
                    }
                    Err(err) => {
                        log_structured("WARN", "seedcrust", &format!("{kind} accept error: {err}"));
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

/// Rate-limited WARN for per-IP refusals: at most one line per 10 s per listener.
#[derive(Default)]
struct RejectLog {
    last: Option<Instant>,
    suppressed: u64,
}

impl RejectLog {
    fn note(&mut self, kind: &str, ip: IpAddr, cap: usize) {
        let now = Instant::now();
        if self
            .last
            .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(10))
        {
            log_structured(
                "WARN",
                "seedcrust",
                &format!(
                    "{kind}: refused {ip}: connections_per_ip={cap} reached ({} more refused since last log)",
                    self.suppressed
                ),
            );
            self.last = Some(now);
            self.suppressed = 0;
        } else {
            self.suppressed += 1;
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

/// A v3 wire sequence number repeats every 2^24 records. When the ring holds an older record with
/// the number a resume resolved to, a client stalled that long was resumed at the wrong one.
fn v3_resume_ambiguous(resolved: u64, oldest: u64) -> bool {
    resolved
        .checked_sub(1 << 24)
        .is_some_and(|older| older >= oldest)
}

/// Add `skipped` to the process-wide counter for `kind`; returns the new total.
fn record_ring_loss(kind: &'static str, skipped: u64) -> u64 {
    static REQUEST_OLDER: AtomicU64 = AtomicU64::new(0);
    static LAPPED: AtomicU64 = AtomicU64::new(0);
    static STORE_GAP: AtomicU64 = AtomicU64::new(0);
    let c = match kind {
        "client_lapped" => &LAPPED,
        "store_gap" => &STORE_GAP,
        _ => &REQUEST_OLDER,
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
    tls: bool,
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
    let mut resume = None;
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
                session.note_station_rejected();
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
                        let meta = cur_snap
                            .metadata(&state.started_iso, cur_snap.login_allowed(tls, peer));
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
                        let login_allowed = cur_snap.login_allowed(tls, peer);
                        identity = login_allowed
                            .then(|| cur_snap.auth.verify(&creds).ok())
                            .flatten();
                        let (mut rep, close) = session
                            .record_auth_result(identity.is_some(), snapshot.max_auth_failures);
                        if !login_allowed {
                            rep = ServerReply::Error {
                                code: Some(V4ErrorCode::Auth),
                                message: Some("login requires TLS".into()),
                                extended: None,
                            };
                        }
                        if identity.is_none() {
                            tracing::warn!(
                                peer = %peer,
                                attempt = session.auth_failures,
                                refused_without_tls = !login_allowed,
                                "AUTH failed"
                            );
                            // Delays only this session's task; shutdown cancels the wait.
                            if timeout(
                                snapshot.auth_failure_delay,
                                shutdown_rx.wait_for(|stop| *stop),
                            )
                            .await
                            .is_ok()
                            {
                                return;
                            }
                        }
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
                        if close {
                            // TLS may still buffer the reply, and nothing would push it after this.
                            let _ = timeout(cur_snap.io_timeout, stream.flush()).await;
                            return;
                        }
                        // The delay above must not count against the client's idle budget.
                        idle_deadline = Instant::now() + cur_snap.io_timeout;
                    }
                    ServerAction::SendCat => {
                        let cur_snap = current_snapshot(&state, &snapshot);
                        let (scope, auth, who) =
                            (state.scope.clone(), cur_snap.auth.clone(), identity.clone());
                        let Some(cat_bytes) = with_ring(&state.ring, move |ring| {
                            build_cat_response(ring, &scope, &auth, who.as_ref())
                        })
                        .await
                        else {
                            return;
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
                        let mut meta = cur_snap
                            .metadata(&state.started_iso, cur_snap.login_allowed(tls, peer));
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
                        // Driver health follows the same rule as the connection rows.
                        if peer.ip().to_canonical().is_loopback() {
                            meta.drivers = state.drivers.read().ok().map(|g| g.clone());
                        }
                        let (scope, auth, who) =
                            (state.scope.clone(), cur_snap.auth.clone(), identity.clone());
                        let protocol = session.protocol;
                        let Some(Some(info_bytes)) = with_ring(&state.ring, move |ring| {
                            Some(match protocol {
                                ProtocolVersion::V3_1 => {
                                    let xml = build_v3_info_xml(
                                        &meta,
                                        ring,
                                        &scope,
                                        &auth,
                                        who.as_ref(),
                                        &conns_snapshot,
                                        level,
                                    );
                                    let frames = match chunk_v3_info_xml(xml.as_bytes()) {
                                        Ok(f) => f,
                                        Err(_) => return None,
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
                                        ring,
                                        &scope,
                                        &auth,
                                        who.as_ref(),
                                        &conns_snapshot,
                                        level,
                                        filter.as_deref(),
                                    );
                                    V4Frame::json_info(1, json_body)
                                        .encode()
                                        .unwrap_or_default()
                                }
                            })
                        })
                        .await
                        else {
                            return;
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
                        let request = session.clone();
                        let Some((slots, snap_end)) = with_ring(&state.ring, move |ring| {
                            init_active_slots(&request, ring, peer)
                        })
                        .await
                        else {
                            return;
                        };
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
                &mut resume,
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

/// Runs `f` on the ring on a blocking thread: the lock can be held across a stalled disk write,
/// which must not freeze a Tokio worker. `None` if the lock is poisoned or `f` panicked: close the
/// session, an answer would hide missing records.
async fn with_ring<T: Send + 'static>(
    ring: &Arc<RwLock<RingBuffer>>,
    f: impl FnOnce(&RingBuffer) -> T + Send + 'static,
) -> Option<T> {
    let ring = Arc::clone(ring);
    tokio::task::spawn_blocking(move || Some(f(&*ring.read().ok()?)))
        .await
        .ok()
        .flatten()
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
    guard: &RingBuffer,
    peer: SocketAddr,
) -> (Vec<ActiveSlotRuntime>, u64) {
    let next_seq = guard.next_seq();
    let oldest_seq = guard.oldest_seq().unwrap_or(next_seq);

    let mut slots = Vec::with_capacity(session.slots.len());
    let mut v3_ambiguous = 0usize;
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
                ProtocolVersion::V3_1 => {
                    let seq = guard.resolve_v3_start_seq(n as u32);
                    if v3_resume_ambiguous(seq, oldest_seq) {
                        v3_ambiguous += 1;
                    }
                    seq
                }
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
    // Once per session: a ring deeper than 2^24 records makes every v3 resume ambiguous.
    if v3_ambiguous > 0 {
        tracing::warn!(
            kind = "v3_resume_ambiguous",
            peer = %peer,
            slots = v3_ambiguous,
            oldest_seq,
            "ring_loss"
        );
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
    slots: &mut Vec<ActiveSlotRuntime>,
    slot_claims: &mut HashMap<String, Option<usize>>,
    resume: &mut Option<ReadResume>,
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

    // Finite fetches end at their snapshot: what was rotated in since must not fail their read.
    let end = if slots
        .iter()
        .filter(|s| !s.finished)
        .all(|s| fetch_only || s.slot.fetch_mode)
    {
        fetch_snapshot_end
    } else {
        u64::MAX
    };

    // Lent to the blocking thread and taken back after the read.
    let ring = Arc::clone(ring);
    let lent_slots = std::mem::take(slots);
    let mut claims = std::mem::take(slot_claims);
    let mut position = resume.take();
    let (read, current_head, oldest, lent_slots, claims, position) =
        tokio::task::spawn_blocking(move || {
            // Only the plan is made under the ring lock; the disk reads run after it is released.
            let (plan, current_head, oldest) = {
                let guard = ring.read().ok()?;
                let plan = guard.plan_read(
                    min_cursor,
                    STREAM_SCAN_LIMIT,
                    |station_id, source_id, data_type| {
                        claiming_slot(&mut claims, &lent_slots, station_id).is_some_and(|idx| {
                            let s = &lent_slots[idx];
                            !s.finished && s.slot.matches(station_id, source_id, data_type)
                        })
                    },
                );
                (plan.until(end), guard.next_seq(), guard.oldest_seq())
            };
            // Conservative superset of the post-loop below: it runs on pre-batch slot state and never
            // rejects a packet the post-loop would deliver or use to change state.
            let read = plan.read(STREAM_BATCH_LIMIT, STREAM_SCAN_LIMIT, &mut position, |e| {
                let Some(idx) = claiming_slot(&mut claims, &lent_slots, e.station_id) else {
                    return false;
                };
                let s = &lent_slots[idx];
                if s.finished {
                    return false;
                }
                let slot_is_fetch = fetch_only || s.slot.fetch_mode;
                if slot_is_fetch && e.seq >= fetch_snapshot_end {
                    return true;
                }
                if e.seq < s.cursor_seq {
                    return false;
                }
                if !s.slot.matches(e.station_id, e.source_id, e.data_type) {
                    return false;
                }
                if s.start_time.is_some_and(|t0| e.end_time < t0) {
                    return false;
                }
                if s.end_time.is_some_and(|t1| e.start_time > t1) {
                    return !slot_is_fetch && !s.saw_past_end;
                }
                true
            });
            Some((read, current_head, oldest, lent_slots, claims, position))
        })
        .await
        .ok()
        .flatten()
        .ok_or(())?;
    *slots = lent_slots;
    *slot_claims = claims;
    *resume = position;
    // An unreadable ring must close the session: going on, or sending END, would hide a gap.
    let (packets, next_cursor, lost) =
        read.map_err(|err| tracing::warn!(%err, peer = %peer, "ringbuffer read failed"))?;
    // Not an error: failing the read would block the backfill until the segment is evicted.
    if lost > 0 {
        let total = record_ring_loss("store_gap", lost);
        tracing::warn!(
            kind = "store_gap",
            skipped = lost,
            total,
            peer = %peer,
            cursor_seq = min_cursor,
            next_cursor,
            "ring_loss"
        );
    }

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

    if packets.is_empty() && next_cursor >= current_head {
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
mod auth_config_tests {
    use super::*;
    use crate::config::SeedcrustConfig;

    #[test]
    fn snapshot_rejects_remote_jwt_sources() {
        type Populate = fn(&mut SeedcrustConfig);
        let cases: [(&str, Populate); 2] = [
            ("jwt_jwks_urls", |cfg| {
                cfg.auth.jwt_jwks_urls = vec!["https://idp.example/jwks.json".into()];
            }),
            ("jwt_oidc_issuers", |cfg| {
                cfg.auth.jwt_oidc_issuers = vec!["https://idp.example".into()];
            }),
        ];
        for (field, populate) in cases {
            let mut cfg = SeedcrustConfig::default();
            // Even with authentication disabled the unusable source is rejected.
            cfg.server.require_auth = false;
            populate(&mut cfg);
            let err = match SeedcrustRuntimeSnapshot::from_config(&cfg) {
                Ok(_) => panic!("remote auth source must be rejected"),
                Err(err) => err,
            };
            assert!(err.contains(field), "{field}: {err}");
            assert!(err.contains("seedcrust"), "{field}: {err}");
        }

        let mut both = SeedcrustConfig::default();
        both.auth.jwt_jwks_urls = vec!["https://idp.example/jwks.json".into()];
        both.auth.jwt_oidc_issuers = vec!["https://idp.example".into()];
        let err = match SeedcrustRuntimeSnapshot::from_config(&both) {
            Ok(_) => panic!("remote auth sources must be rejected"),
            Err(err) => err,
        };
        assert!(err.contains("jwt_jwks_urls"), "{err}");
        assert!(err.contains("jwt_oidc_issuers"), "{err}");
    }

    #[test]
    fn snapshot_accepts_local_hs256() {
        let mut cfg = SeedcrustConfig::default();
        cfg.auth.jwt_hs256_secret = "local-secret".into();
        assert!(cfg.auth.jwt_jwks_urls.is_empty());
        assert!(cfg.auth.jwt_oidc_issuers.is_empty());
        let snap = SeedcrustRuntimeSnapshot::from_config(&cfg).expect("local HS256 is supported");
        let meta = snap.metadata("2024-01-01T00:00:00Z", true);
        assert!(meta.capabilities.iter().any(|c| c == "AUTH:JWT"));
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
                drivers: Arc::default(),
                per_ip: Arc::default(),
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
            handle_client_stream(server, peer, true, state, shutdown_rx, connections, 1).await;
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
        let (mut slots, _) = init_active_slots(&session, &ring.read().unwrap(), peer);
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
            init_active_slots(&session, &ring.read().unwrap(), peer).0[0].cursor_seq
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
    fn v3_resume_is_ambiguous_only_when_the_ring_holds_a_record_2_pow_24_older() {
        let wrap = 1 << 24;
        assert!(!v3_resume_ambiguous(wrap + 4, 5));
        assert!(v3_resume_ambiguous(wrap + 5, 5));
        assert!(v3_resume_ambiguous(3 * wrap, 5));
        assert!(!v3_resume_ambiguous(100, 1));
    }

    #[test]
    fn record_ring_loss_accumulates_per_kind() {
        let a = record_ring_loss("client_lapped", 3);
        assert_eq!(record_ring_loss("client_lapped", 4), a + 4);
        let g = record_ring_loss("store_gap", 2);
        assert_eq!(record_ring_loss("store_gap", 1), g + 1);
        assert_eq!(
            record_ring_loss("client_lapped", 0),
            a + 4,
            "kinds are separate"
        );
    }
}

#[cfg(test)]
mod auth_failure_tests {
    use super::*;
    use crate::config::UserPassEntry;
    use tokio::io::DuplexStream;
    use tokio::task::JoinHandle;
    use tokio::time::sleep;

    const BAD: &str = "AUTH USERPASS bob wrong\r\n";
    const GOOD: &str = "AUTH USERPASS bob hunter2\r\n";
    const REJECTED: &str = "ERROR AUTH invalid credentials\r\n";
    const SECOND: Duration = Duration::from_secs(1);

    struct Server {
        state: ServerState,
        shutdown: watch::Sender<bool>,
        _seq_tx: watch::Sender<u64>,
        _dir: tempfile::TempDir,
    }

    fn server(tweak: impl FnOnce(&mut SeedcrustConfig)) -> Server {
        let mut cfg = SeedcrustConfig::default();
        cfg.auth.users.push(UserPassEntry {
            username: "bob".into(),
            password_hash: crate::auth::hash_password_sha256("hunter2"),
            allow_stations: vec![],
        });
        tweak(&mut cfg);
        let dir = tempfile::tempdir().unwrap();
        let ring = RingBuffer::open_or_create(dir.path().join("r.bin"), 32 * 1024).unwrap();
        let (seq_tx, seq_rx) = watch::channel(0);
        Server {
            state: ServerState {
                ring: Arc::new(RwLock::new(ring)),
                seq_rx,
                scope: ScopeState::new(None),
                config: Arc::new(RwLock::new(
                    SeedcrustRuntimeSnapshot::from_config(&cfg).unwrap(),
                )),
                connections: Arc::default(),
                next_conn_id: Arc::new(AtomicU64::new(1)),
                started_iso: current_utc_iso(),
                drivers: Arc::default(),
                per_ip: Arc::default(),
            },
            shutdown: watch::channel(false).0,
            _seq_tx: seq_tx,
            _dir: dir,
        }
    }

    impl Server {
        /// Spawn the real handler and negotiate v4.
        async fn connect(&self) -> (DuplexStream, JoinHandle<()>) {
            self.connect_from("192.0.2.7:4321", true).await
        }

        async fn connect_from(&self, peer: &str, tls: bool) -> (DuplexStream, JoinHandle<()>) {
            let (mut client, stream) = tokio::io::duplex(4096);
            let id = self.state.next_conn_id.fetch_add(1, Ordering::Relaxed);
            let task = tokio::spawn(handle_client_stream(
                stream,
                peer.parse().unwrap(),
                tls,
                self.state.clone(),
                self.shutdown.subscribe(),
                Arc::clone(&self.state.connections),
                id,
            ));
            send(&mut client, "SLPROTO 4.0\r\n").await;
            assert_eq!(read_line(&mut client).await, "OK\r\n");
            (client, task)
        }
    }

    async fn send(client: &mut DuplexStream, text: &str) {
        client.write_all(text.as_bytes()).await.unwrap();
    }

    /// One reply line, or `""` on EOF.
    async fn read_line(client: &mut DuplexStream) -> String {
        let mut line = Vec::new();
        let mut byte = [0u8; 1];
        while !line.ends_with(b"\n") && client.read(&mut byte).await.unwrap() == 1 {
            line.push(byte[0]);
        }
        String::from_utf8(line).unwrap()
    }

    async fn assert_open(client: &mut DuplexStream) {
        send(client, "HELLO\r\n").await;
        assert!(read_line(client).await.starts_with("SeedLink"));
        assert!(!read_line(client).await.is_empty());
    }

    async fn assert_rejected_after(client: &mut DuplexStream, delay: Duration) {
        let start = Instant::now();
        assert_eq!(read_line(client).await, REJECTED);
        let waited = start.elapsed();
        assert!(
            waited >= delay && waited < delay + Duration::from_millis(100),
            "reply after {waited:?}, expected {delay:?}"
        );
    }

    #[tokio::test]
    async fn login_without_tls_needs_loopback_or_the_flag() {
        const REMOTE: &str = "192.0.2.7:4321";
        for (peer, tls, flag, allowed) in [
            (REMOTE, false, false, false),
            (REMOTE, true, false, true),
            (REMOTE, false, true, true),
            ("127.0.0.1:4321", false, false, true),
            ("[::ffff:127.0.0.1]:4321", false, false, true),
        ] {
            let srv = server(|cfg| {
                cfg.server.allow_plaintext_auth = flag;
                cfg.server.auth_failure_delay_ms = 0;
                cfg.auth.jwt_hs256_secret = "secret".into();
            });
            let (mut client, _task) = srv.connect_from(peer, tls).await;

            send(&mut client, "HELLO\r\n").await;
            let hello = read_line(&mut client).await;
            read_line(&mut client).await;
            for cap in ["AUTH:USERPASS", "AUTH:JWT"] {
                assert_eq!(hello.contains(cap), allowed, "{peer} tls={tls}: {hello}");
            }

            // Correct credentials: the reply must not reveal that they are correct.
            send(&mut client, GOOD).await;
            let (userpass, jwt) = if allowed {
                ("OK\r\n", REJECTED)
            } else {
                let refused = "ERROR AUTH login requires TLS\r\n";
                (refused, refused)
            };
            assert_eq!(read_line(&mut client).await, userpass, "{peer} tls={tls}");
            send(&mut client, "AUTH JWT a.b.c\r\n").await;
            assert_eq!(read_line(&mut client).await, jwt, "{peer} tls={tls}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn third_failed_auth_replies_then_closes() {
        let server = server(|_| {});
        let (mut client, task) = server.connect().await;
        send(&mut client, &format!("{BAD}{BAD}{BAD}HELLO\r\n")).await;
        for _ in 0..3 {
            assert_rejected_after(&mut client, SECOND).await;
        }
        assert_eq!(read_line(&mut client).await, "", "buffered HELLO ran");
        task.await.unwrap();
        assert!(server.state.connections.read().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn successful_auth_after_one_failure_resets_count() {
        let server = server(|_| {});
        let (mut client, _task) = server.connect().await;
        send(&mut client, BAD).await;
        assert_rejected_after(&mut client, SECOND).await;

        let start = Instant::now();
        send(&mut client, GOOD).await;
        assert_eq!(read_line(&mut client).await, "OK\r\n");
        assert_eq!(start.elapsed(), Duration::ZERO);

        for _ in 0..2 {
            send(&mut client, BAD).await;
            assert_rejected_after(&mut client, SECOND).await;
        }
        assert_open(&mut client).await;
    }

    #[tokio::test(start_paused = true)]
    async fn auth_failure_cap_and_delay_are_configurable_and_independent() {
        // (cap, delay ms, failures to send, stays open)
        for (cap, delay_ms, failures, open) in [
            (1, 1000, 1, false),
            (0, 1000, 5, true),
            (3, 0, 3, false),
            (0, 0, 5, true),
        ] {
            let server = server(|cfg| {
                cfg.server.max_auth_failures = cap;
                cfg.server.auth_failure_delay_ms = delay_ms;
            });
            let (mut client, _task) = server.connect().await;
            for _ in 0..failures {
                send(&mut client, BAD).await;
                assert_rejected_after(&mut client, Duration::from_millis(delay_ms)).await;
            }
            if open {
                assert_open(&mut client).await;
            } else {
                assert_eq!(read_line(&mut client).await, "", "cap {cap} not enforced");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn auth_failure_delay_is_session_local() {
        let server = server(|_| {});
        let (mut slow, task) = server.connect().await;
        let (mut other, _other_task) = server.connect().await;
        send(&mut slow, BAD).await;
        sleep(Duration::from_millis(100)).await;

        let start = Instant::now();
        assert_open(&mut other).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        let mut byte = [0u8; 1];
        assert!(
            timeout(Duration::from_millis(100), slow.read(&mut byte))
                .await
                .is_err(),
            "error arrived before its delay"
        );

        // Shutdown cancels the pending delay: no reply, just EOF.
        let start = Instant::now();
        server.shutdown.send(true).unwrap();
        assert_eq!(read_line(&mut slow).await, "");
        assert_eq!(start.elapsed(), Duration::ZERO);
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_reply_does_not_spend_idle_budget() {
        let server = server(|cfg| cfg.server.io_timeout_secs = 1);
        let (mut client, _task) = server.connect().await;
        send(&mut client, BAD).await;
        assert_eq!(read_line(&mut client).await, REJECTED);
        sleep(Duration::from_millis(500)).await;
        assert_open(&mut client).await;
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
            drivers: Arc::new(RwLock::new(vec![crate::drivers::health::DriverStatus {
                name: "up1".into(),
                running: true,
                last_record: Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(86_400)),
                reconnects: 3,
                last_error: Some("refused".into()),
                problem: None,
            }])),
            per_ip: Arc::default(),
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
            handle_client_stream(server, peer, true, state, shutdown_rx, connections, conn_id)
                .await;
        });
        (client, handle)
    }

    #[tokio::test]
    async fn a_fetch_that_cannot_read_the_ring_closes_without_end() {
        let fx = fixture(&SeedcrustConfig::default(), &["OPEN"]).await;
        // Fill enough segments that the first record lives in a sealed one, then break it.
        let rec = fx.state.ring.read().unwrap().read_from(1, 1).unwrap().0[0]
            .raw
            .clone();
        for _ in 0..200 {
            fx.state.ring.write().unwrap().append(&rec).unwrap();
        }
        let ring_dir = fx.state.ring.read().unwrap().path().to_path_buf();
        let sealed = ring_dir.join("0000000000000001.seg");
        std::fs::remove_file(&sealed).unwrap();
        std::fs::create_dir(&sealed).unwrap();

        let (mut client, handle) = spawn_session(&fx, "127.0.0.1:4000".parse().unwrap(), 1);
        client
            .write_all(b"STATION OPEN XX\r\nFETCH 000001\r\nEND\r\n")
            .await
            .unwrap();
        read_ok(&mut client, 2).await;
        let mut rest = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.read_to_end(&mut rest),
        )
        .await
        .expect("session closes")
        .unwrap();
        assert_eq!(String::from_utf8_lossy(&rest), "");
        handle.await.unwrap();
    }

    /// A panic under the write lock poisons it. Answering END then would hide the missing records.
    #[tokio::test]
    async fn a_poisoned_ring_closes_the_session_without_end() {
        for request in ["STATION OPEN XX\r\nFETCH 000001\r\nEND\r\n", "CAT\r\n"] {
            let fx = fixture(&SeedcrustConfig::default(), &["OPEN"]).await;
            let ring = Arc::clone(&fx.state.ring);
            std::thread::spawn(move || {
                let _guard = ring.write().unwrap();
                panic!("poison the ring lock");
            })
            .join()
            .unwrap_err();

            let (mut client, handle) = spawn_session(&fx, "127.0.0.1:4000".parse().unwrap(), 1);
            client.write_all(request.as_bytes()).await.unwrap();
            if request.starts_with("STATION") {
                read_ok(&mut client, 2).await;
            }
            let mut rest = Vec::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                client.read_to_end(&mut rest),
            )
            .await
            .expect("session closes")
            .unwrap();
            assert_eq!(String::from_utf8_lossy(&rest), "", "{request}");
            handle.await.unwrap();
        }
    }

    /// Segments rotated in after the FETCH snapshot hold nothing it needs, so one that cannot be
    /// read must not cost the records up to the snapshot.
    #[tokio::test]
    async fn a_fetch_reads_nothing_past_its_snapshot() {
        let fx = fixture(&SeedcrustConfig::default(), &["OPEN"]).await;
        let rec = fx.state.ring.read().unwrap().read_from(1, 1).unwrap().0[0]
            .raw
            .clone();
        let append = |n| {
            for _ in 0..n {
                fx.state.ring.write().unwrap().append(&rec).unwrap();
            }
        };
        // 118 records fit a segment: the snapshot ends 6 short of the second one's end.
        append(229);

        // A pipe smaller than a frame holds the session inside its first batch.
        let (mut client, server) = duplex(256);
        let state = fx.state.clone();
        let connections = Arc::clone(&fx.state.connections);
        let shutdown_rx = fx.shutdown_rx.clone();
        let peer = "127.0.0.1:4000".parse().unwrap();
        let handle = tokio::spawn(async move {
            handle_client_stream(server, peer, true, state, shutdown_rx, connections, 1).await;
        });
        client
            .write_all(b"STATION OPEN XX\r\nFETCH 000001\r\nEND\r\n")
            .await
            .unwrap();
        read_ok(&mut client, 2).await;
        let mut got = vec![0u8; 8];
        client.read_exact(&mut got).await.unwrap();

        // Two more rotations; then break the first segment started after the snapshot.
        append(130);
        let ring_dir = fx.state.ring.read().unwrap().path().to_path_buf();
        let after = ring_dir.join(format!("{:016x}.seg", 237));
        std::fs::remove_file(&after).unwrap();
        std::fs::create_dir(&after).unwrap();

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.read_to_end(&mut got),
        )
        .await
        .expect("session closes")
        .unwrap();
        assert_eq!(got.len(), 230 * 520 + 3);
        assert!(got.ends_with(b"END"));
        handle.await.unwrap();
    }

    /// A FIFO in a sealed segment's place makes `open` block, as a slow disk would.
    #[tokio::test]
    async fn a_cold_read_blocks_neither_ingest_nor_the_runtime() {
        let fx = fixture(&SeedcrustConfig::default(), &["OPEN"]).await;
        let rec = fx.state.ring.read().unwrap().read_from(1, 1).unwrap().0[0]
            .raw
            .clone();
        for _ in 0..200 {
            fx.state.ring.write().unwrap().append(&rec).unwrap();
        }
        let ring_dir = fx.state.ring.read().unwrap().path().to_path_buf();
        let sealed = ring_dir.join("0000000000000001.seg");
        std::fs::remove_file(&sealed).unwrap();
        let fifo = std::ffi::CString::new(sealed.to_str().unwrap()).unwrap();
        // SAFETY: a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        let unstick = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(2));
            std::fs::File::options().write(true).open(sealed).unwrap()
        });

        let started = std::time::Instant::now();
        let (mut client, handle) = spawn_session(&fx, "127.0.0.1:4000".parse().unwrap(), 1);
        client
            .write_all(b"STATION OPEN XX\r\nFETCH 000001\r\nEND\r\n")
            .await
            .unwrap();
        read_ok(&mut client, 2).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        fx.state.ring.try_write().unwrap().append(&rec).unwrap();
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "the read ran on the async worker"
        );
        let _writer = unstick.join().unwrap();
        handle.await.unwrap();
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
    async fn info_shows_driver_health_to_loopback_peers_only() {
        let fx = fixture(&SeedcrustConfig::default(), &["OPEN"]).await;
        let loopback: SocketAddr = "127.0.0.1:5555".parse().unwrap();
        let remote: SocketAddr = "192.0.2.10:5555".parse().unwrap();

        let mut lb = spawn_session(&fx, loopback, 1).0;
        lb.write_all(b"SLPROTO 4.0\r\nINFO CONNECTIONS\r\n")
            .await
            .unwrap();
        read_ok(&mut lb, 1).await;
        let lb_json = read_v4_json(&mut lb).await;
        assert_eq!(
            lb_json["drivers"],
            serde_json::json!([{
                "name": "up1",
                "running": true,
                "last_record": "1970-01-02T00:00:00Z",
                "reconnects": 3,
                "last_error": "refused",
                "problem": null,
            }]),
            "{lb_json}"
        );
        lb.write_all(b"INFO STREAMS\r\n").await.unwrap();
        assert!(read_v4_json(&mut lb).await.get("drivers").is_none());

        let mut rm = spawn_session(&fx, remote, 2).0;
        rm.write_all(b"SLPROTO 4.0\r\nINFO ALL\r\n").await.unwrap();
        read_ok(&mut rm, 1).await;
        let rm_json = read_v4_json(&mut rm).await;
        assert!(rm_json.get("drivers").is_none(), "{rm_json}");
        assert!(!rm_json.to_string().contains("up1"));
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

#[cfg(test)]
mod per_ip_tests {
    use super::*;

    fn count(counts: &PerIpCounts, ip: IpAddr) -> usize {
        counts
            .lock()
            .unwrap()
            .get(&ip.to_canonical())
            .copied()
            .unwrap_or(0)
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    /// The IP a refusal names (`Err(ip)`), panicking on admission.
    fn refused(counts: &PerIpCounts, peer: IpAddr, cap: usize) -> IpAddr {
        match admit_peer(counts, peer, cap) {
            Err(ip) => ip,
            Ok(_) => panic!("expected {peer} to be refused at cap {cap}"),
        }
    }

    #[test]
    fn per_ip_cap_refuses_n_plus_one_and_admits_other_ip() {
        let counts: PerIpCounts = Arc::new(Mutex::new(HashMap::new()));
        let a = ip("192.0.2.1");
        let b = ip("192.0.2.2");

        let g1 = admit_peer(&counts, a, 2).unwrap();
        let g2 = admit_peer(&counts, a, 2).unwrap();
        assert!(g1.is_some() && g2.is_some());
        assert_eq!(refused(&counts, a, 2), a);
        assert_eq!(count(&counts, a), 2, "a refusal must not increment");

        let g3 = admit_peer(&counts, b, 2).unwrap();
        assert!(g3.is_some());
        assert_eq!(count(&counts, b), 1);
        assert_eq!(counts.lock().unwrap().len(), 2);
    }

    #[test]
    fn per_ip_guard_drop_frees_slot_and_removes_entry() {
        let counts: PerIpCounts = Arc::new(Mutex::new(HashMap::new()));
        let a = ip("192.0.2.1");

        let g = admit_peer(&counts, a, 1).unwrap();
        assert_eq!(count(&counts, a), 1);
        drop(g);
        assert_eq!(count(&counts, a), 0);
        assert!(counts.lock().unwrap().is_empty());

        let g = admit_peer(&counts, a, 1).unwrap();
        assert!(g.is_some());
        drop(g);
        assert!(counts.lock().unwrap().is_empty());
    }

    #[test]
    fn per_ip_ipv4_mapped_v6_counts_as_same_host() {
        let counts: PerIpCounts = Arc::new(Mutex::new(HashMap::new()));

        let g = admit_peer(&counts, ip("192.0.2.1"), 1).unwrap();
        assert!(g.is_some());
        assert_eq!(
            refused(&counts, ip("::ffff:192.0.2.1"), 1),
            IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 1))
        );
        assert_eq!(counts.lock().unwrap().len(), 1);
        drop(g);
    }

    #[test]
    fn per_ip_loopback_exempt_including_mapped() {
        let counts: PerIpCounts = Arc::new(Mutex::new(HashMap::new()));

        for _ in 0..5 {
            assert!(admit_peer(&counts, ip("127.0.0.1"), 1).unwrap().is_none());
        }
        assert!(admit_peer(&counts, ip("127.1.2.3"), 1).unwrap().is_none());
        assert!(admit_peer(&counts, ip("::1"), 1).unwrap().is_none());
        assert!(
            admit_peer(&counts, ip("::ffff:127.0.0.1"), 1)
                .unwrap()
                .is_none()
        );
        assert!(counts.lock().unwrap().is_empty());
    }

    #[test]
    fn per_ip_zero_cap_is_off() {
        let counts: PerIpCounts = Arc::new(Mutex::new(HashMap::new()));

        for _ in 0..100 {
            assert!(admit_peer(&counts, ip("192.0.2.1"), 0).unwrap().is_none());
        }
        assert!(counts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn per_ip_guard_released_when_task_panics() {
        let counts: PerIpCounts = Arc::new(Mutex::new(HashMap::new()));
        let a = ip("192.0.2.1");
        let guard = admit_peer(&counts, a, 1).unwrap();
        let counts_in_task = Arc::clone(&counts);

        let handle = tokio::spawn(async move {
            let _g = guard;
            let _ = counts_in_task;
            panic!("session panic");
        });
        let joined = handle.await;
        assert!(joined.is_err() && joined.unwrap_err().is_panic());
        assert_eq!(count(&counts, a), 0);
        assert!(counts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn per_ip_guard_released_when_task_aborted() {
        let counts: PerIpCounts = Arc::new(Mutex::new(HashMap::new()));
        let a = ip("192.0.2.1");
        let guard = admit_peer(&counts, a, 1).unwrap();

        let handle = tokio::spawn(async move {
            let _g = guard;
            std::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
        assert_eq!(count(&counts, a), 1, "the guard must really be held");

        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        assert_eq!(count(&counts, a), 0);
        assert!(counts.lock().unwrap().is_empty());
    }
}
