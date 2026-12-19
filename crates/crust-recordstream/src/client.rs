use std::collections::{BTreeSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crust_ipc::{ReadOutcome, ShmRingReader};
use crust_mseed::{SourceId, parse_header};
use crust_slink_proto::{
    ClientHandshake, ClientSession, Command, HelloResponse, InfoLevel, PAYLOAD_FMT_JSON,
    PAYLOAD_FMT_MSEED2, PAYLOAD_FMT_MSEED3, PAYLOAD_SUB_JSON_ERROR, PAYLOAD_SUB_JSON_INFO,
    ProtoError, ProtocolVersion, SL_ALL_DATA_SEQUENCE, SL_HEAD_SIZE_V4, SL_MAX_PAYLOAD_LEN_V4,
    SL_UNSET_SEQUENCE, ServerReply, StreamConfig, StreamProgress, StreamSelector, V3Frame, V4Frame,
    extract_v3_info_xml, glob_match, selectors_match,
};

const MAX_CRLF_LINE_BYTES: usize = 4 * 1024;
const MAX_RECV_BUF_BYTES: usize = SL_HEAD_SIZE_V4 + 255 + SL_MAX_PAYLOAD_LEN_V4;
const MAX_OVERRUN_PROBE_RETRIES: usize = 8;
/// SHM frames read per `fill_buffer` call while a backfill runs.
const MAX_FILL_PER_CALL: usize = 256;
const V3_SEQ_MODULUS: u64 = 1 << 24;
const V3_SEQ_MASK: u64 = V3_SEQ_MODULUS - 1;
const V3_SEQ_HALF: u64 = V3_SEQ_MODULUS / 2;
use rustls_pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;
use tracing::{debug, info, warn};

use crate::backoff::{BackoffPolicy, BackoffState};
use crate::envelope::WaveformEnvelope;
use crate::error::RecordStreamError;
use crate::statefile::{StateEntry, StateFile, StateFileFormat};
use crate::tls::build_rustls_client_config;
use crate::uri::{ProtocolPreference, SeedLinkEndpoint, StreamEndpoint};

/// Origin of a waveform record delivered by [`RecordStream`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamOrigin {
    /// Local zero-copy `shm://` ringbuffer read.
    Shm,
    /// Remote or local SeedLink TCP/TLS stream (`slink://` / `slinks://`).
    SeedLink,
    /// Bounded SeedLink `FETCH`/`ENDFETCH` backfill triggered by `ReadOutcome::OverrunGap`.
    Backfill,
}

/// Waveform record yielded by [`RecordStream::next_record`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecord {
    pub envelope: WaveformEnvelope,
    pub origin: StreamOrigin,
    pub station_id: String,
}

/// Default maximum number of interleaved waveform records buffered while waiting for an `INFO` reply.
pub const DEFAULT_MAX_INFO_PENDING_RECORDS: usize = 1024;
/// Default maximum cumulative waveform payload bytes buffered while waiting for an `INFO` reply.
pub const DEFAULT_MAX_INFO_PENDING_BYTES: usize = 16 * 1024 * 1024;
/// Default maximum SHM records buffered while a backfill runs (matches the default ring size).
pub const DEFAULT_MAX_BACKFILL_BUFFER_RECORDS: usize = 4096;
/// Default maximum SHM payload bytes buffered while a backfill runs.
pub const DEFAULT_MAX_BACKFILL_BUFFER_BYTES: usize = 16 * 1024 * 1024;

/// Configuration for opening a [`RecordStream`].
#[derive(Debug, Clone)]
pub struct RecordStreamConfig {
    pub endpoint: StreamEndpoint,
    pub streams: Vec<StreamConfig>,
    pub user_agent: String,
    pub dialup: bool,
    pub batch_mode: bool,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub io_timeout: Duration,
    pub idle_timeout: Option<Duration>,
    pub keepalive_interval: Option<Duration>,
    pub backoff: BackoffPolicy,
    pub shm_poll_interval: Duration,
    /// Optional explicit overrun recovery headroom in SHM slots (`None` = auto-compute for
    /// rings with >= 16 slots as `(slot_count / 4).min(256)`).
    pub shm_overrun_headroom: Option<u32>,
    /// Maximum interleaved waveform records buffered during `request_info()`.
    pub max_info_pending_records: usize,
    /// Maximum interleaved waveform payload bytes buffered during `request_info()`.
    pub max_info_pending_bytes: usize,
    /// Maximum SHM records buffered while a backfill runs. Past it SHM reading pauses until the
    /// buffer drains; nothing is dropped.
    pub max_backfill_buffer_records: usize,
    /// Maximum SHM payload bytes buffered while a backfill runs (may overshoot by one record).
    pub max_backfill_buffer_bytes: usize,
    /// `shm://` with a backfill endpoint: ask the server for its ring identity (`INFO ID`
    /// `ring_epoch`) at start and after every SHM overrun. A changed epoch means the ring was
    /// recreated, so checkpoints are discarded and the stream resumes from the oldest packet.
    pub check_ring_epoch: bool,
}

impl RecordStreamConfig {
    pub fn new(endpoint: StreamEndpoint, streams: Vec<StreamConfig>) -> Self {
        Self {
            endpoint,
            streams,
            user_agent: concat!("crust-recordstream/", env!("CARGO_PKG_VERSION")).to_string(),
            dialup: false,
            batch_mode: false,
            start_time: None,
            end_time: None,
            io_timeout: Duration::from_secs(30),
            idle_timeout: None,
            keepalive_interval: None,
            backoff: BackoffPolicy::default(),
            shm_poll_interval: Duration::from_millis(5),
            shm_overrun_headroom: None,
            max_info_pending_records: DEFAULT_MAX_INFO_PENDING_RECORDS,
            max_info_pending_bytes: DEFAULT_MAX_INFO_PENDING_BYTES,
            max_backfill_buffer_records: DEFAULT_MAX_BACKFILL_BUFFER_RECORDS,
            max_backfill_buffer_bytes: DEFAULT_MAX_BACKFILL_BUFFER_BYTES,
            check_ring_epoch: false,
        }
    }
}

trait AsyncByteStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncByteStream for T {}

type ConnectFuture = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<ActiveSeedLinkConn, RecordStreamError>> + Send>,
>;

struct PendingWrite {
    bytes: Vec<u8>,
    written: usize,
    deadline: tokio::time::Instant,
}

struct ActiveSeedLinkConn {
    stream: Box<dyn AsyncByteStream>,
    protocol: ProtocolVersion,
    recv_buf: Vec<u8>,
    read_deadline: Option<tokio::time::Instant>,
    pending_write: Option<PendingWrite>,
    /// `(station id, server message)` of every `STATION` the server refused.
    rejected: Vec<(String, String)>,
}

struct ShmStreamFilterEntry {
    station_pattern: String,
    selectors: Vec<StreamSelector>,
    excluded_patterns: Vec<String>,
}

struct ShmStreamFilter {
    entries: Vec<ShmStreamFilterEntry>,
}

impl ShmStreamFilter {
    fn from_configs(streams: &[StreamConfig]) -> Result<Self, RecordStreamError> {
        if streams.is_empty() {
            return Ok(Self {
                entries: Vec::new(),
            });
        }

        // Order concrete stations before wildcards (matching ClientHandshake) and exclude prior
        // distinct patterns so a trailing wildcard does not widen a concrete station's selectors.
        let mut concrete = Vec::new();
        let mut wildcards = Vec::new();
        for st in streams {
            if st.is_wildcard() {
                wildcards.push(st);
            } else {
                concrete.push(st);
            }
        }

        let mut entries = Vec::with_capacity(streams.len());
        let mut prior_patterns: Vec<String> = Vec::new();
        for st in concrete.into_iter().chain(wildcards) {
            let mut parsed = Vec::new();
            for raw in &st.selectors {
                for token in raw.split_ascii_whitespace() {
                    parsed.push(StreamSelector::parse(token)?);
                }
            }
            let excluded_patterns = prior_patterns
                .iter()
                .filter(|prior| prior.as_str() != st.station_id.as_str())
                .cloned()
                .collect();
            entries.push(ShmStreamFilterEntry {
                station_pattern: st.station_id.clone(),
                selectors: parsed,
                excluded_patterns,
            });
            prior_patterns.push(st.station_id.clone());
        }
        Ok(Self { entries })
    }

    fn matches(&self, station_id: &str, sid: &SourceId, data_type: char) -> bool {
        if self.entries.is_empty() {
            return true;
        }
        self.entries.iter().any(|entry| {
            if !glob_match(station_id, &entry.station_pattern) {
                return false;
            }
            if entry
                .excluded_patterns
                .iter()
                .any(|prior| glob_match(station_id, prior))
            {
                return false;
            }
            selectors_match(&entry.selectors, sid, data_type)
        })
    }
}

struct ShmBackfillState {
    pending: bool,
    episode_counted: bool,
    /// Stations refused by any connection of this episode: one accepted later resumes past the
    /// records the other stations already advanced over.
    rejected: BTreeSet<String>,
    /// The buffer-full WARN was already logged this episode.
    buffer_full_warned: bool,
    conn: Option<ActiveSeedLinkConn>,
    connecting: Option<ConnectFuture>,
    backoff: BackoffState,
    next_retry_at: Option<tokio::time::Instant>,
    started_at: Option<tokio::time::Instant>,
    recovered: u64,
    start_seq: Option<u64>,
    gap_checked: bool,
}

impl ShmBackfillState {
    fn new(policy: BackoffPolicy) -> Self {
        Self {
            pending: false,
            episode_counted: false,
            rejected: BTreeSet::new(),
            buffer_full_warned: false,
            conn: None,
            connecting: None,
            backoff: BackoffState::new(policy),
            next_retry_at: None,
            started_at: None,
            recovered: 0,
            gap_checked: false,
            start_seq: None,
        }
    }

    fn start_episode(&mut self, start_seq: Option<u64>) {
        self.pending = true;
        self.episode_counted = false;
        self.rejected.clear();
        self.buffer_full_warned = false;
        self.conn = None;
        self.connecting = None;
        self.backoff.reset();
        self.next_retry_at = None;
        self.started_at = Some(tokio::time::Instant::now());
        self.recovered = 0;
        self.start_seq = start_seq;
        self.gap_checked = false;
    }

    fn finish_episode(&mut self) -> (u64, u128) {
        let recovered = self.recovered;
        let duration_ms = self
            .started_at
            .take()
            .map(|t| t.elapsed().as_millis())
            .unwrap_or(0);
        self.pending = false;
        self.episode_counted = false;
        self.buffer_full_warned = false;
        self.conn = None;
        self.connecting = None;
        self.backoff.reset();
        self.next_retry_at = None;
        self.recovered = 0;
        self.start_seq = None;
        (recovered, duration_ms)
    }
}

struct ShmTransportState {
    reader: ShmRingReader,
    backfill_endpoint: Option<SeedLinkEndpoint>,
    backfill: ShmBackfillState,
    filter: ShmStreamFilter,
    /// SHM records read in order while a backfill runs, delivered after it.
    buffer: VecDeque<WaveformEnvelope>,
    /// Payload bytes held in `buffer`.
    buffer_bytes: usize,
    /// An `OverrunGap` seen while buffering, replayed once the buffer drains.
    pending_overrun: Option<u64>,
    shm_synced: bool,
    /// The ring was recreated by a restarted writer; the next frame may carry a reset sequence.
    writer_replaced: bool,
    last_seen_shm_seq: Option<u64>,
    epoch_probe_due: bool,
    /// Set after a failed probe so an unreachable server is retried once per backoff step, not per poll.
    epoch_probe_retry_at: Option<tokio::time::Instant>,
}

impl ShmTransportState {
    fn push_buffered(&mut self, env: WaveformEnvelope) {
        self.buffer_bytes = self.buffer_bytes.saturating_add(env.record.len());
        self.buffer.push_back(env);
    }

    fn pop_buffered(&mut self) -> Option<WaveformEnvelope> {
        let env = self.buffer.pop_front()?;
        self.buffer_bytes = self.buffer_bytes.saturating_sub(env.record.len());
        if self.buffer.is_empty() {
            // Release the deque's capacity once drained.
            self.buffer = VecDeque::new();
            self.buffer_bytes = 0;
        }
        Some(env)
    }

    /// Read SHM into the buffer while a backfill runs, so the ring keeps draining and the
    /// backfill only fetches what the ring no longer holds.
    ///
    /// Stops on `Empty`, on an overrun (stored in `pending_overrun` and replayed once the buffer
    /// drains), and on a full buffer. Never appends after `pending_overrun` is set, so the buffer
    /// stays contiguous from one SHM file. Overflow keeps the oldest records and drops nothing:
    /// SHM reading just pauses until the buffer drains.
    fn fill_buffer(
        &mut self,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<(), RecordStreamError> {
        if self.pending_overrun.is_some() {
            return Ok(());
        }
        for _ in 0..MAX_FILL_PER_CALL {
            if self.buffer.len() >= max_records || self.buffer_bytes >= max_bytes {
                if !self.backfill.buffer_full_warned {
                    self.backfill.buffer_full_warned = true;
                    warn!(
                        kind = "backfill_buffer_full",
                        records = self.buffer.len(),
                        bytes = self.buffer_bytes,
                        max_records,
                        max_bytes,
                        "shm:// backfill buffer full; pausing SHM reads until it drains"
                    );
                }
                break;
            }
            match self.reader.try_read()? {
                ReadOutcome::Frame(frame) => {
                    let env = WaveformEnvelope::from_ipc_frame(&frame)?;
                    self.shm_synced = true;
                    self.push_buffered(env);
                }
                ReadOutcome::Empty => break,
                ReadOutcome::OverrunGap { missed } => {
                    self.pending_overrun = Some(missed);
                    break;
                }
            }
        }
        Ok(())
    }
}

struct SeedLinkTransportState {
    endpoint: SeedLinkEndpoint,
    conn: Option<ActiveSeedLinkConn>,
    connecting: Option<ConnectFuture>,
    backoff: BackoffState,
    next_retry_at: Option<tokio::time::Instant>,
    idle_deadline: Option<tokio::time::Instant>,
    awaiting_keepalive: bool,
    finished: bool,
    pending_records: VecDeque<StreamRecord>,
}

enum TransportState {
    Shm(Box<ShmTransportState>),
    SeedLink(Box<SeedLinkTransportState>),
}

/// Transport-transparent async waveform consumer across `shm://`, `slink://`, `slinks://`, and `auto`.
pub struct RecordStream {
    config: RecordStreamConfig,
    session: ClientSession,
    transport: TransportState,
    last_seq: Option<u64>,
    backfill_events: u64,
    /// Last known server ring identity (opaque string); persisted in the state file.
    ring_epoch: Option<String>,
    /// Stations refused by the latest connection, so reconnects only log changes.
    rejected_stations: Vec<String>,
}

impl RecordStream {
    /// Open a [`RecordStream`], resolving `auto` mode (local `shm://` if present, otherwise remote
    /// `slink://`/`slinks://`) and performing initial SeedLink connection when using SeedLink.
    pub async fn connect(config: RecordStreamConfig) -> Result<Self, RecordStreamError> {
        let mut hs = ClientHandshake::new(config.user_agent.clone(), config.streams.clone());
        hs.dialup = config.dialup;
        hs.batch_mode = config.batch_mode;
        hs.start_time = config.start_time.clone();
        hs.end_time = config.end_time.clone();

        let initial_last_seq = config
            .streams
            .iter()
            .filter_map(|st| st.last_seq)
            .filter(|&seq| seq != SL_UNSET_SEQUENCE && seq != SL_ALL_DATA_SEQUENCE)
            .max();
        let session = ClientSession::new(hs);

        match &config.endpoint {
            StreamEndpoint::Shm { path, backfill } => {
                let filter = ShmStreamFilter::from_configs(&config.streams)?;
                let reader = open_shm_reader(path, config.shm_overrun_headroom)?;
                let backoff_policy = config.backoff;
                Ok(Self {
                    transport: TransportState::Shm(Box::new(ShmTransportState {
                        reader,
                        backfill_endpoint: backfill.as_deref().cloned(),
                        backfill: ShmBackfillState::new(backoff_policy),
                        filter,
                        buffer: VecDeque::new(),
                        buffer_bytes: 0,
                        pending_overrun: None,
                        shm_synced: false,
                        writer_replaced: false,
                        last_seen_shm_seq: None,
                        epoch_probe_due: config.check_ring_epoch && backfill.is_some(),
                        epoch_probe_retry_at: None,
                    })),
                    config,
                    session,
                    last_seq: initial_last_seq,
                    backfill_events: 0,
                    ring_epoch: None,
                    rejected_stations: Vec::new(),
                })
            }
            StreamEndpoint::Auto { shm_path, remote } => {
                if shm_path.exists()
                    && let Ok(reader) = open_shm_reader(shm_path, config.shm_overrun_headroom)
                {
                    let filter = ShmStreamFilter::from_configs(&config.streams)?;
                    let backoff_policy = config.backoff;
                    info!(path = %shm_path.display(), "RecordStream auto attached to local shm://");
                    return Ok(Self {
                        transport: TransportState::Shm(Box::new(ShmTransportState {
                            reader,
                            backfill_endpoint: Some(remote.clone()),
                            backfill: ShmBackfillState::new(backoff_policy),
                            filter,
                            buffer: VecDeque::new(),
                            buffer_bytes: 0,
                            pending_overrun: None,
                            shm_synced: false,
                            writer_replaced: false,
                            last_seen_shm_seq: None,
                            epoch_probe_due: config.check_ring_epoch,
                            epoch_probe_retry_at: None,
                        })),
                        config,
                        session,
                        last_seq: initial_last_seq,
                        backfill_events: 0,
                        ring_epoch: None,
                        rejected_stations: Vec::new(),
                    });
                }

                info!(
                    host = %remote.host,
                    port = remote.port,
                    tls = remote.tls,
                    "RecordStream auto falling back to remote SeedLink"
                );
                let mut stream = Self {
                    transport: TransportState::SeedLink(Box::new(SeedLinkTransportState {
                        endpoint: remote.clone(),
                        conn: None,
                        connecting: None,
                        backoff: BackoffState::new(config.backoff),
                        next_retry_at: None,
                        idle_deadline: None,
                        awaiting_keepalive: false,
                        finished: false,
                        pending_records: VecDeque::new(),
                    })),
                    config,
                    session,
                    last_seq: initial_last_seq,
                    backfill_events: 0,
                    ring_epoch: None,
                    rejected_stations: Vec::new(),
                };
                stream.ensure_seedlink_connected(None).await?;
                Ok(stream)
            }
            StreamEndpoint::SeedLink(endpoint) => {
                let mut stream = Self {
                    transport: TransportState::SeedLink(Box::new(SeedLinkTransportState {
                        endpoint: endpoint.clone(),
                        conn: None,
                        connecting: None,
                        backoff: BackoffState::new(config.backoff),
                        next_retry_at: None,
                        idle_deadline: None,
                        awaiting_keepalive: false,
                        finished: false,
                        pending_records: VecDeque::new(),
                    })),
                    config,
                    session,
                    last_seq: initial_last_seq,
                    backfill_events: 0,
                    ring_epoch: None,
                    rejected_stations: Vec::new(),
                };
                stream.ensure_seedlink_connected(None).await?;
                Ok(stream)
            }
        }
    }

    /// Open a SeedLink connection strictly for `INFO` queries without negotiating station
    /// streams (`STATION`/`SELECT`/`DATA`/`FETCH`/`END`/`BATCH`).
    pub async fn connect_info_only(config: RecordStreamConfig) -> Result<Self, RecordStreamError> {
        let endpoint = match &config.endpoint {
            StreamEndpoint::SeedLink(ep) => ep.clone(),
            StreamEndpoint::Auto { remote, .. } => remote.clone(),
            StreamEndpoint::Shm { .. } => {
                return Err(RecordStreamError::InvalidConfig(
                    "connect_info_only requires a SeedLink or Auto endpoint".into(),
                ));
            }
        };

        let mut hs = ClientHandshake::new(config.user_agent.clone(), Vec::new());
        hs.info_only = true;
        hs.preferred_protocol = match endpoint.protocol {
            ProtocolPreference::Auto => None,
            ProtocolPreference::PinV4 => Some(ProtocolVersion::V4_0),
            ProtocolPreference::PinV3 => Some(ProtocolVersion::V3_1),
        };
        hs.auth = endpoint.auth.clone();

        let backoff = config.backoff;
        let mut session = ClientSession::new(hs);
        let conn = connect_and_negotiate(&endpoint, &session.handshake, config.io_timeout).await?;
        session.protocol = Some(conn.protocol);

        Ok(Self {
            config,
            session,
            transport: TransportState::SeedLink(Box::new(SeedLinkTransportState {
                endpoint,
                conn: Some(conn),
                connecting: None,
                backoff: BackoffState::new(backoff),
                next_retry_at: None,
                idle_deadline: None,
                awaiting_keepalive: false,
                finished: false,
                pending_records: VecDeque::new(),
            })),
            last_seq: None,
            backfill_events: 0,
            ring_epoch: None,
            rejected_stations: Vec::new(),
        })
    }

    /// Return the active primary transport origin (`Shm` or `SeedLink`).
    pub fn active_origin(&self) -> StreamOrigin {
        match &self.transport {
            TransportState::Shm(_) => StreamOrigin::Shm,
            TransportState::SeedLink(_) => StreamOrigin::SeedLink,
        }
    }

    /// Return `true` when the primary transport currently holds an active connection (always `true`
    /// for `shm://`; `true` for SeedLink only when a negotiated TCP/TLS connection is open).
    pub fn is_connected(&self) -> bool {
        match &self.transport {
            TransportState::Shm(_) => true,
            TransportState::SeedLink(sl) => sl.conn.is_some(),
        }
    }

    /// Return the negotiated SeedLink protocol version if connected or known.
    pub fn protocol_version(&self) -> Option<ProtocolVersion> {
        match &self.transport {
            TransportState::SeedLink(sl) => sl
                .conn
                .as_ref()
                .map(|c| c.protocol)
                .or(self.session.protocol),
            TransportState::Shm(_) => None,
        }
    }

    /// Gracefully close the underlying SeedLink connection with `BYE`.
    pub async fn close(&mut self) {
        self.disconnect_seedlink_cleanly(self.config.io_timeout)
            .await;
    }
    /// Last global [`Sequence`](u64) consumed by this stream, if any.
    pub fn last_sequence(&self) -> Option<u64> {
        self.last_seq
    }

    /// Number of `OverrunGap` backfill runs executed on this stream.
    pub fn backfill_events(&self) -> u64 {
        self.backfill_events
    }

    /// Per-station [`StreamProgress`] tracked across packets and reconnects.
    pub fn stream_progress(&self) -> Vec<StreamProgress> {
        let mut items: Vec<StreamProgress> = self.session.progress.values().cloned().collect();
        items.sort_by(|a, b| a.station_id.cmp(&b.station_id));
        items
    }

    /// Checkpoint entries for wildcard stream configs, which carry no per-packet progress.
    pub fn wildcard_state_entries(&self) -> Vec<StateEntry> {
        self.session
            .handshake
            .streams
            .iter()
            .filter(|st| st.is_wildcard())
            .map(|st| StateEntry {
                station_id: st.station_id.clone(),
                // `ALL` (e.g. after a ring reset) is saved as `0` = "nothing seen": `None` would
                // restart without a backfill and skip what the SHM window no longer holds.
                sequence: st
                    .last_seq
                    .filter(|&s| s != SL_UNSET_SEQUENCE)
                    .map(|s| if s == SL_ALL_DATA_SEQUENCE { 0 } else { s }),
                timestamp: st.last_timestamp.clone(),
            })
            .collect()
    }

    /// Checkpoint entry for one station as of the last record this stream returned for it.
    pub fn progress_entry(&self, station_id: &str) -> Option<StateEntry> {
        self.session.progress.get(station_id).map(|p| StateEntry {
            station_id: p.station_id.clone(),
            sequence: Some(p.last_seq),
            timestamp: p.last_timestamp.clone(),
        })
    }

    /// Last known server ring identity, if any.
    pub fn ring_epoch(&self) -> Option<&str> {
        self.ring_epoch.as_deref()
    }

    /// Stations the upstream refused during the latest connection.
    pub fn rejected_stations(&self) -> &[String] {
        &self.rejected_stations
    }

    /// Export current per-stream progress as a [`StateFile`] and write it atomically to `path`.
    pub fn save_state(
        &self,
        path: impl AsRef<Path>,
        format: StateFileFormat,
    ) -> Result<(), RecordStreamError> {
        let mut entries = self.wildcard_state_entries();
        for prog in self.stream_progress() {
            entries.push(StateEntry {
                station_id: prog.station_id,
                sequence: Some(prog.last_seq),
                timestamp: prog.last_timestamp,
            });
        }
        let mut state = StateFile::new(entries);
        state.ring_epoch = self.ring_epoch.clone();
        state.write_atomic(path, format)
    }

    /// Apply previously recovered [`StateFile`] checkpoints to the stream configurations.
    pub fn apply_state_file(&mut self, state: &StateFile) {
        if state.ring_epoch.is_some() {
            self.ring_epoch = state.ring_epoch.clone();
        }
        for entry in &state.entries {
            let mut matched = self.session.handshake.streams.is_empty();
            if let Some(st) = self
                .session
                .handshake
                .streams
                .iter_mut()
                .find(|s| s.station_id == entry.station_id)
            {
                st.last_seq = entry.sequence;
                st.last_timestamp = entry.timestamp.clone();
                matched = true;
            } else if let Some(wild) = self
                .session
                .handshake
                .streams
                .iter()
                .find(|s| {
                    s.is_wildcard()
                        && crust_slink_proto::glob_match(&entry.station_id, &s.station_id)
                })
                .cloned()
            {
                self.session.handshake.streams.push(StreamConfig {
                    station_id: entry.station_id.clone(),
                    selectors: wild.selectors,
                    last_seq: entry.sequence,
                    last_timestamp: entry.timestamp.clone(),
                });
                matched = true;
            }

            if matched
                && let Some(seq) = entry.sequence
                && seq != SL_UNSET_SEQUENCE
                && seq != SL_ALL_DATA_SEQUENCE
            {
                self.session.progress.insert(
                    entry.station_id.clone(),
                    StreamProgress {
                        station_id: entry.station_id.clone(),
                        last_seq: seq,
                        last_timestamp: entry.timestamp.clone(),
                    },
                );
                self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
            }
        }
    }

    /// Receive the next waveform record across `shm://`, `OverrunGap` backfill, or `slink://`/`slinks://`.
    ///
    /// Returns `Ok(None)` cleanly when a dial-up/fetch session reaches `"END"`.
    pub async fn next_record(&mut self) -> Result<Option<StreamRecord>, RecordStreamError> {
        match &self.transport {
            TransportState::Shm(_) => self.next_shm_or_backfill_record().await,
            TransportState::SeedLink(_) => self.next_seedlink_record().await,
        }
    }

    /// Issue an inline `INFO <level>` request on a SeedLink stream and reassemble the full XML/JSON body.
    pub async fn request_info(&mut self, level: InfoLevel) -> Result<Vec<u8>, RecordStreamError> {
        let io_timeout = self.config.io_timeout;
        let max_records = self.config.max_info_pending_records;
        let max_bytes = self.config.max_info_pending_bytes;
        let TransportState::SeedLink(_) = &self.transport else {
            return Err(RecordStreamError::InvalidConfig(
                "INFO query requires a SeedLink transport".into(),
            ));
        };
        self.ensure_seedlink_connected(None).await?;

        let TransportState::SeedLink(sl) = &mut self.transport else {
            return Err(RecordStreamError::InvalidConfig(
                "expected SeedLink transport".into(),
            ));
        };
        let info_deadline = tokio::time::Instant::now() + io_timeout;
        let active = sl.conn.as_mut().ok_or_else(|| {
            RecordStreamError::Io(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "SeedLink connection unavailable",
            ))
        })?;
        let pending_records = &mut sl.pending_records;
        let awaiting_keepalive = &mut sl.awaiting_keepalive;

        if *awaiting_keepalive {
            if active
                .pending_write
                .as_ref()
                .is_some_and(|pw| pw.written == 0)
            {
                active.pending_write = None;
                *awaiting_keepalive = false;
            } else {
                flush_pending_write(active).await?;
                loop {
                    match read_next_seedlink_packet(active, io_timeout, None).await? {
                        RawPacket::V3Info {
                            continued: false, ..
                        }
                        | RawPacket::V4Packet {
                            format: PAYLOAD_FMT_JSON,
                            subformat: PAYLOAD_SUB_JSON_INFO | PAYLOAD_SUB_JSON_ERROR,
                            ..
                        } => {
                            *awaiting_keepalive = false;
                            break;
                        }
                        RawPacket::V3Info {
                            continued: true, ..
                        } => {}
                        RawPacket::End => {
                            *awaiting_keepalive = false;
                            return Err(RecordStreamError::Io(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "stream ended before keepalive INFO response",
                            )));
                        }
                        other @ (RawPacket::V3Data { .. } | RawPacket::V4Packet { .. }) => {
                            if let Some(rec) = raw_packet_to_record(other)? {
                                pending_records.push_back(rec);
                            }
                        }
                    }
                }
            }
        } else {
            flush_pending_write(active).await?;
        }

        let res: Result<Vec<u8>, RecordStreamError> = async {
            let mut pending_bytes: usize = pending_records
                .iter()
                .map(|r| r.envelope.record.len())
                .sum();

            let remaining = info_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(RecordStreamError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "INFO request timed out before send",
                )));
            }
            let wire = Command::Info {
                level,
                filter: None,
            }
            .to_wire(active.protocol)?;
            write_all_timed(&mut active.stream, wire.as_bytes(), remaining).await?;
            active.read_deadline = None;

            let mut assembled = Vec::new();
            loop {
                let remaining =
                    info_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(RecordStreamError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "INFO response exceeded overall io_timeout deadline",
                    )));
                }
                match read_next_seedlink_packet(active, remaining, None).await? {
                    RawPacket::V3Info { continued, payload } => {
                        let xml = extract_v3_info_xml(&payload)?;
                        assembled.extend_from_slice(xml);
                        if !continued {
                            return Ok(assembled);
                        }
                    }
                    RawPacket::V4Packet {
                        format: PAYLOAD_FMT_JSON,
                        subformat: PAYLOAD_SUB_JSON_INFO,
                        payload,
                        ..
                    } => {
                        return Ok(payload);
                    }
                    RawPacket::V4Packet {
                        format: PAYLOAD_FMT_JSON,
                        subformat: PAYLOAD_SUB_JSON_ERROR,
                        payload,
                        ..
                    } => {
                        return Err(RecordStreamError::Protocol(ProtoError::InvalidReply(
                            String::from_utf8_lossy(&payload).into_owned(),
                        )));
                    }
                    RawPacket::End => {
                        return Err(RecordStreamError::Io(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "stream ended before INFO response",
                        )));
                    }
                    // Buffer interleaved waveform packets so callers do not miss records while awaiting INFO
                    other @ (RawPacket::V3Data { .. } | RawPacket::V4Packet { .. }) => {
                        if let Some(rec) = raw_packet_to_record(other)? {
                            let rec_len = rec.envelope.record.len();
                            if pending_records.len() + 1 > max_records
                                || pending_bytes.saturating_add(rec_len) > max_bytes
                            {
                                return Err(RecordStreamError::BufferLimitExceeded {
                                    max_records,
                                    max_bytes,
                                });
                            }
                            pending_bytes = pending_bytes.saturating_add(rec_len);
                            pending_records.push_back(rec);
                        }
                    }
                }
            }
        }
        .await;

        if let Err(ref e) = res
            && !matches!(e, RecordStreamError::Protocol(ProtoError::InvalidReply(_)))
        {
            sl.conn = None;
            sl.awaiting_keepalive = false;
        }
        res
    }

    async fn next_shm_or_backfill_record(
        &mut self,
    ) -> Result<Option<StreamRecord>, RecordStreamError> {
        let poll_interval = self.config.shm_poll_interval;
        let io_timeout = self.config.io_timeout;

        loop {
            // 0. Ring identity check. The flag is cleared only after the probe completes, so a
            // cancelled `select!` branch simply probes again on the next call.
            let probe_ep = match &self.transport {
                TransportState::Shm(shm)
                    if shm.epoch_probe_due
                        && shm
                            .epoch_probe_retry_at
                            .is_none_or(|t| tokio::time::Instant::now() >= t) =>
                {
                    shm.backfill_endpoint.clone()
                }
                _ => None,
            };
            if let Some(ep) = probe_ep {
                match fetch_ring_epoch(&self.config, ep).await {
                    Ok(server_epoch) => self.adopt_server_epoch(server_epoch),
                    // Unreachable: the flag stays set, so the new ring is not judged by the old watermark for good.
                    Err(()) => {
                        let retry_at = tokio::time::Instant::now() + self.config.backoff.initial;
                        if let TransportState::Shm(shm) = &mut self.transport {
                            shm.epoch_probe_retry_at = Some(retry_at);
                        }
                    }
                }
            }

            // 1. Lazily stream one backfill record at a time (O(1) RAM, cancel-safe across select!).
            let backfill_pending = match &self.transport {
                TransportState::Shm(shm) => shm.backfill.pending,
                _ => {
                    return Err(RecordStreamError::InvalidConfig(
                        "expected SHM transport".into(),
                    ));
                }
            };

            if backfill_pending {
                if let TransportState::Shm(shm) = &mut self.transport {
                    shm.fill_buffer(
                        self.config.max_backfill_buffer_records,
                        self.config.max_backfill_buffer_bytes,
                    )?;
                }
                // Cancel-safe: connect, retry deadline and recv state live in the backfill state.
                if let Ok(res) = timeout(poll_interval, self.step_shm_backfill(io_timeout)).await
                    && let Some(rec) = res?
                {
                    return Ok(Some(rec));
                }
                continue;
            }

            // 2. Read from the backfill buffer or the local SHM ringbuffer.
            let should_sleep = {
                let TransportState::Shm(shm) = &mut self.transport else {
                    return Err(RecordStreamError::InvalidConfig(
                        "expected SHM transport".into(),
                    ));
                };

                let mut sleep = false;
                let pending_overrun = if shm.buffer.is_empty() {
                    shm.pending_overrun.take()
                } else {
                    None
                };
                let maybe_env = if let Some(env) = shm.pop_buffered() {
                    Some(env)
                } else if let Some(missed) = pending_overrun {
                    // Replay an overrun seen while buffering, now that the buffer is drained.
                    handle_shm_overrun(
                        shm,
                        missed,
                        &mut self.last_seq,
                        &mut self.session,
                        self.config.check_ring_epoch,
                    )?;
                    None
                } else {
                    match shm.reader.try_read()? {
                        ReadOutcome::Frame(frame) => {
                            let env = WaveformEnvelope::from_ipc_frame(&frame)?;
                            if std::mem::take(&mut shm.writer_replaced)
                                && is_sequence_reset(self.last_seq, shm, env.sequence)
                            {
                                reset_watermark(&mut self.last_seq, shm, &mut self.session);
                            }
                            // Detect startup StateFile -> SHM gap on the first surviving SHM frame.
                            if !shm.shm_synced {
                                shm.shm_synced = true;
                                if let Some(last) = self.last_seq
                                    && env.sequence > last.saturating_add(1)
                                {
                                    let missed =
                                        env.sequence.saturating_sub(last.saturating_add(1));
                                    warn!(
                                        missed,
                                        last_seq = ?self.last_seq,
                                        shm_seq = env.sequence,
                                        "shm:// startup gap detected relative to checkpointed last_seq"
                                    );
                                    if let Some(ep) = shm.backfill_endpoint.as_ref() {
                                        let (host, port, tls) = (ep.host.clone(), ep.port, ep.tls);
                                        shm.push_buffered(env);
                                        shm.backfill.start_episode(self.last_seq);
                                        info!(
                                            host = %host,
                                            port,
                                            tls,
                                            last_seq = ?self.last_seq,
                                            "starting shm:// SeedLink backfill"
                                        );
                                        None
                                    } else {
                                        warn!(
                                            missed,
                                            last_seq = ?self.last_seq,
                                            "shm:// OverrunGap cannot be backfilled: no backfill endpoint configured"
                                        );
                                        Some(env)
                                    }
                                } else {
                                    Some(env)
                                }
                            } else {
                                Some(env)
                            }
                        }
                        ReadOutcome::Empty => {
                            sleep = true;
                            None
                        }
                        ReadOutcome::OverrunGap { missed } => {
                            handle_shm_overrun(
                                shm,
                                missed,
                                &mut self.last_seq,
                                &mut self.session,
                                self.config.check_ring_epoch,
                            )?;
                            None
                        }
                    }
                };

                if let Some(env) = maybe_env {
                    shm.last_seen_shm_seq = Some(
                        shm.last_seen_shm_seq
                            .map_or(env.sequence, |cur| cur.max(env.sequence)),
                    );
                    let station_id =
                        format!("{}_{}", env.source_id.network(), env.source_id.station());
                    let last_known = self
                        .session
                        .progress
                        .get(&station_id)
                        .map(|p| p.last_seq)
                        .or(self.last_seq);
                    let already_seen = last_known.is_some_and(|last| env.sequence <= last);
                    if let Some(last) = last_known
                        && is_seq_regression(env.sequence, last)
                    {
                        note_seq_regressed(&station_id, env.sequence, last, "shm");
                    }
                    if !already_seen {
                        let (data_type, ts) = parse_header_meta(&env.record);
                        if shm.filter.matches(&station_id, &env.source_id, data_type) {
                            let seq = env.sequence;
                            self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
                            self.session.record_packet(&station_id, seq, ts);
                            return Ok(Some(StreamRecord {
                                envelope: env,
                                origin: StreamOrigin::Shm,
                                station_id,
                            }));
                        }
                    }
                }
                sleep
            };

            if should_sleep {
                tokio::time::sleep(poll_interval).await;
            }
        }
    }

    /// Compare the server's ring epoch with the checkpointed one. A mismatch means the ring was
    /// recreated: its sequences restart at 1, so every watermark is meaningless. Drop them and
    /// backfill from the oldest packet instead of silently discarding the new ring as "already seen".
    /// A reachable server that advertises no epoch keeps the seq-regression heuristic.
    fn adopt_server_epoch(&mut self, server_epoch: Option<String>) {
        if let TransportState::Shm(shm) = &mut self.transport {
            shm.epoch_probe_due = false;
            shm.epoch_probe_retry_at = None;
        }
        let Some(new) = server_epoch else { return };
        let Some(old) = self.ring_epoch.replace(new.clone()) else {
            return;
        };
        if old == new {
            return;
        }
        let buffered_dropped = match &self.transport {
            TransportState::Shm(shm) => shm.buffer.len(),
            _ => 0,
        };
        warn!(
            kind = "ring_reset",
            old_epoch = %old,
            new_epoch = %new,
            last_seq = ?self.last_seq,
            buffered_dropped,
            "ring_loss"
        );
        self.last_seq = None;
        self.session.progress.clear();
        for st in self
            .config
            .streams
            .iter_mut()
            .chain(self.session.handshake.streams.iter_mut())
        {
            st.last_seq = Some(SL_ALL_DATA_SEQUENCE);
            st.last_timestamp = None;
        }
        let shm_path = match &self.config.endpoint {
            StreamEndpoint::Shm { path, .. } => Some(path),
            StreamEndpoint::Auto { shm_path, .. } => Some(shm_path),
            StreamEndpoint::SeedLink(_) => None,
        };
        if let (TransportState::Shm(shm), Some(path)) = (&mut self.transport, shm_path) {
            shm.last_seen_shm_seq = None;
            // Frames buffered from the old ring carry its Sequences: keep none of them.
            shm.buffer = VecDeque::new();
            shm.buffer_bytes = 0;
            shm.pending_overrun = None;
            // The server recreates its SHM file before it listens, so the path already names the
            // new ring. Read it from its oldest frame: the server's ring may hold less.
            match open_shm_reader(path, self.config.shm_overrun_headroom) {
                Ok(reader) => shm.reader = reader,
                Err(err) => {
                    warn!(error = %err, "shm:// could not reopen the recreated ring");
                    // Never deliver what is left of the old ring under the new epoch.
                    if let Err(err) = shm.reader.seek_to_head() {
                        warn!(error = %err, "shm:// could not skip the old ring");
                    }
                }
            }
            shm.backfill.start_episode(None);
        }
    }

    fn build_backfill_handshake(&self, endpoint: &SeedLinkEndpoint) -> ClientHandshake {
        let resume_from = self.last_seq;
        let mut backfill_streams = self.config.streams.clone();
        if backfill_streams.is_empty() {
            backfill_streams.push(StreamConfig {
                station_id: "*".to_string(),
                selectors: Vec::new(),
                last_seq: resume_from.or(Some(SL_ALL_DATA_SEQUENCE)),
                last_timestamp: None,
            });
        } else {
            for st in &mut backfill_streams {
                let clean_st_seq = st.last_seq.filter(|&s| s != SL_UNSET_SEQUENCE);
                if !st.is_wildcard() {
                    if let Some(prog) = self.session.progress.get(&st.station_id) {
                        st.last_seq = Some(prog.last_seq);
                    } else {
                        st.last_seq = resume_from.or(clean_st_seq).or(Some(SL_ALL_DATA_SEQUENCE));
                    }
                } else {
                    st.last_seq = resume_from.or(clean_st_seq).or(Some(SL_ALL_DATA_SEQUENCE));
                }
            }
        }

        let mut hs = ClientHandshake::new(self.config.user_agent.clone(), backfill_streams);
        hs.dialup = true;
        hs.batch_mode = self.config.batch_mode;
        hs.preferred_protocol = match endpoint.protocol {
            ProtocolPreference::Auto => None,
            ProtocolPreference::PinV4 => Some(ProtocolVersion::V4_0),
            ProtocolPreference::PinV3 => Some(ProtocolVersion::V3_1),
        };
        hs.auth = endpoint.auth.clone();
        hs
    }

    async fn step_shm_backfill(
        &mut self,
        io_timeout: Duration,
    ) -> Result<Option<StreamRecord>, RecordStreamError> {
        let retry_at = match &self.transport {
            TransportState::Shm(shm) => shm.backfill.next_retry_at,
            _ => None,
        };
        if let Some(deadline) = retry_at {
            if deadline > tokio::time::Instant::now() {
                tokio::time::sleep_until(deadline).await;
            }
            if let TransportState::Shm(shm) = &mut self.transport {
                shm.backfill.next_retry_at = None;
            }
        }

        let needs_connect = match &self.transport {
            TransportState::Shm(shm) => shm.backfill.conn.is_none(),
            _ => false,
        };
        if needs_connect {
            let has_endpoint = {
                let mut missing_endpoint = false;
                let endpoint_and_hs = {
                    let TransportState::Shm(shm) = &mut self.transport else {
                        return Err(RecordStreamError::InvalidConfig(
                            "expected SHM transport".into(),
                        ));
                    };
                    if shm.backfill.connecting.is_some() {
                        None
                    } else if let Some(ep) = shm.backfill_endpoint.as_ref() {
                        Some(ep.clone())
                    } else {
                        let _ = shm.backfill.finish_episode();
                        missing_endpoint = true;
                        None
                    }
                };
                if missing_endpoint {
                    false
                } else if let Some(endpoint) = endpoint_and_hs {
                    let hs = self.build_backfill_handshake(&endpoint);
                    if let TransportState::Shm(shm) = &mut self.transport {
                        shm.backfill.connecting = Some(Box::pin(connect_and_negotiate_owned(
                            endpoint, hs, io_timeout,
                        )));
                    }
                    true
                } else {
                    true
                }
            };
            if !has_endpoint {
                return Ok(None);
            }

            let connect_res = {
                let TransportState::Shm(shm) = &mut self.transport else {
                    return Err(RecordStreamError::InvalidConfig(
                        "expected SHM transport".into(),
                    ));
                };
                match shm.backfill.connecting.as_mut() {
                    Some(fut) => {
                        let res = fut.as_mut().await;
                        shm.backfill.connecting = None;
                        res
                    }
                    None => return Ok(None),
                }
            };

            match connect_res {
                Ok(new_conn) => {
                    note_rejected_stations(&mut self.rejected_stations, &new_conn.rejected);
                    let should_count = if let TransportState::Shm(shm) = &mut self.transport {
                        shm.backfill
                            .rejected
                            .extend(new_conn.rejected.iter().map(|(id, _)| id.clone()));
                        shm.backfill.conn = Some(new_conn);
                        if !shm.backfill.episode_counted {
                            shm.backfill.episode_counted = true;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if should_count {
                        self.backfill_events = self.backfill_events.saturating_add(1);
                    }
                }
                Err(e @ RecordStreamError::AuthFailed(_))
                | Err(e @ RecordStreamError::InvalidConfig(_))
                | Err(e @ RecordStreamError::TlsConfig(_)) => {
                    return Err(e);
                }
                Err(e) => {
                    if let TransportState::Shm(shm) = &mut self.transport {
                        let delay = shm.backfill.backoff.next_delay();
                        warn!(
                            error = %e,
                            attempt = shm.backfill.backoff.attempts(),
                            delay_ms = delay.as_millis(),
                            recovered = shm.backfill.recovered,
                            last_seq = ?self.last_seq,
                            "shm:// SeedLink backfill connect failed; retrying after backoff"
                        );
                        shm.backfill.next_retry_at = Some(tokio::time::Instant::now() + delay);
                    }
                    return Ok(None);
                }
            }
        }

        let (pkt_res, conn_proto) = {
            let TransportState::Shm(shm) = &mut self.transport else {
                return Err(RecordStreamError::InvalidConfig(
                    "expected SHM transport".into(),
                ));
            };
            match shm.backfill.conn.as_mut() {
                Some(conn) => {
                    let proto = conn.protocol;
                    (
                        read_next_seedlink_packet(conn, io_timeout, None).await,
                        proto,
                    )
                }
                None => return Ok(None),
            }
        };

        match pkt_res {
            Ok(RawPacket::End) => {
                if let TransportState::Shm(shm) = &mut self.transport {
                    complete_shm_backfill(shm, self.last_seq);
                }
                Ok(None)
            }
            Ok(raw) => {
                let skip_meta = raw_packet_skip_meta(&raw);
                let mut rec = match raw_packet_to_record(raw) {
                    Ok(Some(rec)) => rec,
                    Ok(None) => {
                        if let TransportState::Shm(shm) = &mut self.transport {
                            finish_shm_backfill_if_trailing_end(shm, self.last_seq);
                        }
                        return Ok(None);
                    }
                    Err(
                        e @ (RecordStreamError::Mseed(_) | RecordStreamError::InvalidEnvelope(_)),
                    ) => {
                        if let Some(meta) = skip_meta {
                            let start_seq = match &self.transport {
                                TransportState::Shm(shm) => shm.backfill.start_seq,
                                _ => None,
                            };
                            let station_ref = meta
                                .station_id
                                .as_deref()
                                .and_then(|s| self.session.progress.get(s).map(|p| p.last_seq))
                                .or(self.last_seq)
                                .or(start_seq);
                            let resolved_seq =
                                resolve_backfill_sequence(conn_proto, meta.seq, station_ref);
                            warn!(
                                error = %e,
                                raw_seq = meta.seq,
                                resolved_seq = ?resolved_seq,
                                station_id = ?meta.station_id,
                                payload_len = meta.payload_len,
                                "skipping corrupt miniSEED record during shm:// SeedLink backfill"
                            );
                            if let Some(seq) = resolved_seq {
                                let hand_over = match &self.transport {
                                    TransportState::Shm(shm) => shm
                                        .buffer
                                        .front()
                                        .is_some_and(|front| seq >= front.sequence),
                                    _ => false,
                                };
                                if hand_over {
                                    if let TransportState::Shm(shm) = &mut self.transport {
                                        complete_shm_backfill(shm, self.last_seq);
                                    }
                                    return Ok(None);
                                }
                                self.advance_skipped_sequence(seq, meta.station_id.as_deref());
                            }
                        }
                        if let TransportState::Shm(shm) = &mut self.transport {
                            finish_shm_backfill_if_trailing_end(shm, self.last_seq);
                        }
                        return Ok(None);
                    }
                    Err(e) => return Err(e),
                };

                let (start_seq, matches, ts) = {
                    let TransportState::Shm(shm) = &mut self.transport else {
                        return Err(RecordStreamError::InvalidConfig(
                            "expected SHM transport".into(),
                        ));
                    };
                    shm.backfill.backoff.reset();
                    let (data_type, ts) = parse_header_meta(&rec.envelope.record);
                    let matches =
                        shm.filter
                            .matches(&rec.station_id, &rec.envelope.source_id, data_type);
                    (shm.backfill.start_seq, matches, ts)
                };

                let station_ref = self
                    .session
                    .progress
                    .get(&rec.station_id)
                    .map(|p| p.last_seq)
                    .or(start_seq);
                let Some(resolved_seq) =
                    resolve_backfill_sequence(conn_proto, rec.envelope.sequence, station_ref)
                else {
                    // v3 sequences wrap, so only v4 drops can be classified as a ring reset.
                    if conn_proto == ProtocolVersion::V4_0
                        && let Some(last) = station_ref
                        && is_seq_regression(rec.envelope.sequence, last)
                    {
                        note_seq_regressed(
                            &rec.station_id,
                            rec.envelope.sequence,
                            last,
                            "backfill",
                        );
                    }
                    if let TransportState::Shm(shm) = &mut self.transport {
                        finish_shm_backfill_if_trailing_end(shm, self.last_seq);
                    }
                    return Ok(None);
                };

                if let TransportState::Shm(shm) = &mut self.transport
                    && !shm.backfill.gap_checked
                {
                    shm.backfill.gap_checked = true;
                    // Only count the gap up to the buffer's front: the buffer covers the rest.
                    let gap_seq = shm
                        .buffer
                        .front()
                        .map_or(resolved_seq, |front| resolved_seq.min(front.sequence));
                    if conn_proto == ProtocolVersion::V4_0
                        && is_plain_wildcard(&self.config.streams)
                        && let Some(resume) = shm.backfill.start_seq
                        && let Some(skipped) = backfill_gap_skipped(resume, gap_seq)
                    {
                        let total = record_ring_loss("backfill_gap", skipped);
                        warn!(
                            kind = "backfill_gap",
                            skipped,
                            total,
                            resume_seq = resume,
                            first_seq = gap_seq,
                            station_id = %rec.station_id,
                            protocol = "v4",
                            "ring_loss"
                        );
                    }
                }

                // The buffer already holds this Sequence and everything after it: hand over.
                if let TransportState::Shm(shm) = &mut self.transport
                    && shm
                        .buffer
                        .front()
                        .is_some_and(|front| resolved_seq >= front.sequence)
                {
                    complete_shm_backfill(shm, self.last_seq);
                    return Ok(None);
                }

                if !matches {
                    if let TransportState::Shm(shm) = &mut self.transport {
                        finish_shm_backfill_if_trailing_end(shm, self.last_seq);
                    }
                    return Ok(None);
                }

                rec.envelope.sequence = resolved_seq;
                rec.origin = StreamOrigin::Backfill;

                // Defer checkpoint updates until right before yielding the record to the caller.
                self.last_seq = Some(
                    self.last_seq
                        .map_or(resolved_seq, |cur| cur.max(resolved_seq)),
                );
                self.session
                    .record_packet(&rec.station_id, resolved_seq, ts);

                if let TransportState::Shm(shm) = &mut self.transport {
                    shm.backfill.recovered = shm.backfill.recovered.saturating_add(1);
                    finish_shm_backfill_if_trailing_end(shm, self.last_seq);
                }

                Ok(Some(rec))
            }
            Err(e @ RecordStreamError::AuthFailed(_))
            | Err(e @ RecordStreamError::InvalidConfig(_))
            | Err(e @ RecordStreamError::TlsConfig(_)) => Err(e),
            Err(e) => {
                if let TransportState::Shm(shm) = &mut self.transport {
                    shm.backfill.conn = None;
                    shm.backfill.connecting = None;
                    let delay = shm.backfill.backoff.next_delay();
                    warn!(
                        error = %e,
                        attempt = shm.backfill.backoff.attempts(),
                        delay_ms = delay.as_millis(),
                        recovered = shm.backfill.recovered,
                        last_seq = ?self.last_seq,
                        "shm:// SeedLink backfill interrupted; retrying after backoff"
                    );
                    shm.backfill.next_retry_at = Some(tokio::time::Instant::now() + delay);
                }
                Ok(None)
            }
        }
    }

    async fn ensure_seedlink_connected(
        &mut self,
        cap_deadline: Option<tokio::time::Instant>,
    ) -> Result<bool, RecordStreamError> {
        let io_timeout = self.config.io_timeout;
        let TransportState::SeedLink(sl) = &mut self.transport else {
            return Ok(true);
        };
        if sl.finished || sl.conn.is_some() {
            return Ok(true);
        }

        self.session.handshake.preferred_protocol = match sl.endpoint.protocol {
            ProtocolPreference::Auto => None,
            ProtocolPreference::PinV4 => Some(ProtocolVersion::V4_0),
            ProtocolPreference::PinV3 => Some(ProtocolVersion::V3_1),
        };
        self.session.handshake.auth = sl.endpoint.auth.clone();

        loop {
            if let Some(retry_dl) = sl.next_retry_at {
                if let Some(cap) = cap_deadline
                    && cap <= retry_dl
                {
                    if cap > tokio::time::Instant::now() {
                        tokio::time::sleep_until(cap).await;
                    }
                    return Ok(false);
                }
                if retry_dl > tokio::time::Instant::now() {
                    tokio::time::sleep_until(retry_dl).await;
                }
                sl.next_retry_at = None;
            }

            if sl.connecting.is_none() {
                let endpoint = sl.endpoint.clone();
                let hs = self.session.handshake.clone();
                sl.connecting = Some(Box::pin(connect_and_negotiate_owned(
                    endpoint, hs, io_timeout,
                )));
            }

            let connect_res = match sl.connecting.as_mut() {
                Some(fut) => {
                    if let Some(cap) = cap_deadline {
                        tokio::select! {
                            biased;
                            _ = tokio::time::sleep_until(cap) => return Ok(false),
                            res = fut.as_mut() => {
                                sl.connecting = None;
                                res
                            }
                        }
                    } else {
                        let res = fut.as_mut().await;
                        sl.connecting = None;
                        res
                    }
                }
                None => continue,
            };

            match connect_res {
                Ok(new_conn) => {
                    note_rejected_stations(&mut self.rejected_stations, &new_conn.rejected);
                    self.session.protocol = Some(new_conn.protocol);
                    sl.next_retry_at = None;
                    sl.awaiting_keepalive = false;
                    sl.conn = Some(new_conn);
                    return Ok(true);
                }
                Err(e @ RecordStreamError::AuthFailed(_))
                | Err(e @ RecordStreamError::InvalidConfig(_))
                | Err(e @ RecordStreamError::TlsConfig(_)) => {
                    return Err(e);
                }
                // At startup this is a configuration mistake; later it may be an upstream hiccup.
                Err(e @ RecordStreamError::NoStationsAccepted(_))
                    if self.session.protocol.is_none() =>
                {
                    return Err(e);
                }
                Err(e) => {
                    let delay = sl.backoff.next_delay();
                    warn!(
                        error = %e,
                        delay_ms = delay.as_millis(),
                        attempt = sl.backoff.attempts(),
                        "SeedLink connect/negotiate failed; backing off"
                    );
                    sl.next_retry_at = Some(tokio::time::Instant::now() + delay);
                }
            }
        }
    }

    async fn next_seedlink_record(&mut self) -> Result<Option<StreamRecord>, RecordStreamError> {
        if self.session.handshake.info_only {
            return Err(RecordStreamError::InvalidConfig(
                "next_record() is not supported on an info-only RecordStream".into(),
            ));
        }
        let io_timeout = self.config.io_timeout;
        let idle_timeout = self.config.idle_timeout;
        let keepalive_interval = self.config.keepalive_interval.filter(|d| !d.is_zero());

        loop {
            if let TransportState::SeedLink(sl) = &mut self.transport
                && let Some(rec) = sl.pending_records.pop_front()
            {
                sl.backoff.reset();
                sl.idle_deadline = None;
                let ts = parse_header(&rec.envelope.record)
                    .ok()
                    .map(|h| h.start_time.to_string());
                let seq = rec.envelope.sequence;
                self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
                self.session.record_packet(&rec.station_id, seq, ts);
                return Ok(Some(rec));
            }
            if let TransportState::SeedLink(sl) = &mut self.transport
                && sl.finished
            {
                sl.idle_deadline = None;
                return Ok(None);
            }

            let idle_deadline = if let TransportState::SeedLink(sl) = &mut self.transport {
                if sl.idle_deadline.is_none() {
                    sl.idle_deadline = idle_timeout.map(|d| tokio::time::Instant::now() + d);
                }
                sl.idle_deadline
            } else {
                None
            };

            if let Some(dl) = idle_deadline
                && tokio::time::Instant::now() >= dl
            {
                self.disconnect_seedlink_cleanly(io_timeout).await;
                return Ok(None);
            }

            if !self.ensure_seedlink_connected(idle_deadline).await? {
                continue;
            }

            let flush_res = {
                let TransportState::SeedLink(sl) = &mut self.transport else {
                    return Ok(None);
                };
                match sl.conn.as_mut() {
                    Some(c) if c.pending_write.is_some() => Some(flush_pending_write(c).await),
                    _ => None,
                }
            };
            if let Some(Err(send_err)) = flush_res {
                self.schedule_seedlink_disconnect(send_err);
                if let TransportState::SeedLink(sl) = &mut self.transport {
                    sl.idle_deadline = idle_timeout.map(|d| tokio::time::Instant::now() + d);
                }
                continue;
            }

            let awaiting_keepalive = match &self.transport {
                TransportState::SeedLink(sl) => sl.awaiting_keepalive,
                _ => false,
            };
            let mut wait_timeout = if !awaiting_keepalive
                && let Some(ka) = keepalive_interval
                && ka <= io_timeout
            {
                ka
            } else {
                io_timeout
            };
            if let Some(dl) = idle_deadline {
                let remaining = dl.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    self.disconnect_seedlink_cleanly(io_timeout).await;
                    return Ok(None);
                }
                wait_timeout = wait_timeout.min(remaining);
            }

            let pkt_res = {
                let TransportState::SeedLink(sl) = &mut self.transport else {
                    return Ok(None);
                };
                match sl.conn.as_mut() {
                    Some(c) => read_next_seedlink_packet(c, wait_timeout, idle_deadline).await,
                    None => continue,
                }
            };

            match pkt_res {
                Ok(RawPacket::End) => {
                    if let TransportState::SeedLink(sl) = &mut self.transport {
                        sl.backoff.reset();
                        sl.conn = None;
                        sl.connecting = None;
                        sl.next_retry_at = None;
                        sl.idle_deadline = None;
                        sl.awaiting_keepalive = false;
                        sl.finished = true;
                    }
                    return Ok(None);
                }
                Ok(raw) => {
                    if let TransportState::SeedLink(sl) = &mut self.transport {
                        sl.awaiting_keepalive = false;
                    }
                    let skip_meta = raw_packet_skip_meta(&raw);
                    match raw_packet_to_record(raw) {
                        Ok(Some(rec)) => {
                            if let TransportState::SeedLink(sl) = &mut self.transport {
                                sl.backoff.reset();
                                sl.idle_deadline = None;
                            }
                            let ts = parse_header(&rec.envelope.record)
                                .ok()
                                .map(|h| h.start_time.to_string());
                            let seq = rec.envelope.sequence;
                            self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
                            self.session.record_packet(&rec.station_id, seq, ts);
                            return Ok(Some(rec));
                        }
                        Ok(None) => {}
                        Err(
                            e @ (RecordStreamError::Mseed(_)
                            | RecordStreamError::InvalidEnvelope(_)),
                        ) => {
                            if let Some(meta) = skip_meta {
                                warn!(
                                    error = %e,
                                    seq = meta.seq,
                                    station_id = ?meta.station_id,
                                    payload_len = meta.payload_len,
                                    "skipping corrupt miniSEED record on SeedLink stream"
                                );
                                self.advance_skipped_sequence(meta.seq, meta.station_id.as_deref());
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }
                Err(e)
                    if matches!(
                        &e,
                        RecordStreamError::Io(io_err)
                            if io_err.kind() == std::io::ErrorKind::TimedOut
                    ) =>
                {
                    if let Some(dl) = idle_deadline
                        && tokio::time::Instant::now() >= dl
                    {
                        self.disconnect_seedlink_cleanly(io_timeout).await;
                        return Ok(None);
                    }
                    if !awaiting_keepalive
                        && let Some(ka) = keepalive_interval
                        && ka <= io_timeout
                    {
                        let queue_res = {
                            let TransportState::SeedLink(sl) = &mut self.transport else {
                                return Ok(None);
                            };
                            match sl.conn.as_mut() {
                                Some(c) => queue_keepalive_probe(c, io_timeout),
                                None => Ok(()),
                            }
                        };
                        match queue_res {
                            Ok(()) => {
                                if let TransportState::SeedLink(sl) = &mut self.transport {
                                    sl.awaiting_keepalive = true;
                                }
                                continue;
                            }
                            Err(send_err) => {
                                self.schedule_seedlink_disconnect(send_err);
                                if let TransportState::SeedLink(sl) = &mut self.transport {
                                    sl.idle_deadline =
                                        idle_timeout.map(|d| tokio::time::Instant::now() + d);
                                }
                                continue;
                            }
                        }
                    }
                    self.schedule_seedlink_disconnect(e);
                }
                Err(e @ RecordStreamError::AuthFailed(_))
                | Err(e @ RecordStreamError::InvalidConfig(_)) => return Err(e),
                Err(e) => {
                    self.schedule_seedlink_disconnect(e);
                }
            }
        }
    }

    async fn disconnect_seedlink_cleanly(&mut self, io_timeout: Duration) {
        if let TransportState::SeedLink(sl) = &mut self.transport {
            sl.finished = true;
            sl.connecting = None;
            sl.next_retry_at = None;
            sl.idle_deadline = None;
            sl.awaiting_keepalive = false;
            if let Some(mut c) = sl.conn.take() {
                let bye_timeout = io_timeout.min(Duration::from_millis(100));
                if let Ok(wire) = Command::Bye.to_wire(c.protocol) {
                    let _ = write_all_timed(&mut c.stream, wire.as_bytes(), bye_timeout).await;
                }
                let _ = timeout(bye_timeout, c.stream.shutdown()).await;
            }
        }
    }

    fn schedule_seedlink_disconnect(&mut self, err: RecordStreamError) {
        if let TransportState::SeedLink(sl) = &mut self.transport {
            sl.conn = None;
            sl.connecting = None;
            sl.awaiting_keepalive = false;
            let delay = sl.backoff.next_delay();
            warn!(
                error = %err,
                delay_ms = delay.as_millis(),
                attempt = sl.backoff.attempts(),
                "SeedLink stream interrupted; reconnecting after backoff"
            );
            sl.next_retry_at = Some(tokio::time::Instant::now() + delay);
        }
    }

    fn advance_skipped_sequence(&mut self, seq: u64, station_id: Option<&str>) {
        self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
        if let Some(sta) = station_id {
            self.session.record_packet(sta, seq, None);
        } else if self.session.handshake.streams.len() == 1
            && !self.session.handshake.streams[0].is_wildcard()
        {
            let sole_sta = self.session.handshake.streams[0].station_id.clone();
            self.session.record_packet(&sole_sta, seq, None);
        }
    }
}

struct SkippedPacketMeta {
    seq: u64,
    station_id: Option<String>,
    payload_len: usize,
}

fn raw_packet_skip_meta(raw: &RawPacket) -> Option<SkippedPacketMeta> {
    match raw {
        RawPacket::V3Data { seq, payload } => Some(SkippedPacketMeta {
            seq: u64::from(*seq),
            station_id: None,
            payload_len: payload.len(),
        }),
        RawPacket::V4Packet {
            seq,
            station_id,
            payload,
            ..
        } => Some(SkippedPacketMeta {
            seq: *seq,
            station_id: (!station_id.is_empty()).then(|| station_id.clone()),
            payload_len: payload.len(),
        }),
        RawPacket::V3Info { .. } | RawPacket::End => None,
    }
}

fn finish_shm_backfill_if_trailing_end(shm: &mut ShmTransportState, last_seq: Option<u64>) {
    if let Some(conn) = shm.backfill.conn.as_mut()
        && conn.recv_buf.len() >= 3
        && &conn.recv_buf[..3] == b"END"
    {
        conn.recv_buf.drain(..3);
        complete_shm_backfill(shm, last_seq);
    }
}

/// End the current backfill episode. The buffer stays: its records are still delivered next.
fn complete_shm_backfill(shm: &mut ShmTransportState, last_seq: Option<u64>) {
    // Waiting for a refused station would stall every other one, so report its hole every time.
    if !shm.backfill.rejected.is_empty() {
        warn!(
            kind = "backfill_station_rejected",
            stations = ?shm.backfill.rejected,
            resume_seq = ?shm.backfill.start_seq,
            "shm:// backfill finished, but the server rejected stations during it; their missed records may not be recovered"
        );
    }
    let (recovered, duration_ms) = shm.backfill.finish_episode();
    info!(
        recovered,
        duration_ms,
        last_seq = ?last_seq,
        "completed shm:// SeedLink backfill"
    );
}

fn parse_header_meta(record: &[u8]) -> (char, Option<String>) {
    match parse_header(record) {
        Ok(hdr) => {
            let data_type = hdr.v2.as_ref().map(|v| v.data_quality).unwrap_or('D');
            (data_type, Some(hdr.start_time.to_string()))
        }
        Err(_) => ('D', None),
    }
}

/// Resolve a backfill packet's effective 64-bit sequence relative to `last_known`.
///
/// Returns `None` when the packet is a duplicate or older than `last_known`.
/// For SeedLink v3.1 (24-bit wrapping wire sequences), reconstructs the 64-bit sequence via
/// modular 24-bit forward distance so sequences above `0x00FF_FFFF` and wraparounds across
/// `0x0100_0000` are neither dropped nor allowed to regress `last_seq`.
fn resolve_backfill_sequence(
    protocol: ProtocolVersion,
    packet_seq: u64,
    last_known: Option<u64>,
) -> Option<u64> {
    let Some(last) = last_known else {
        return Some(packet_seq);
    };
    match protocol {
        ProtocolVersion::V4_0 => (packet_seq > last).then_some(packet_seq),
        ProtocolVersion::V3_1 => {
            let last_24 = last & V3_SEQ_MASK;
            let wire_24 = packet_seq & V3_SEQ_MASK;
            let forward_dist = wire_24.wrapping_sub(last_24) & V3_SEQ_MASK;
            if forward_dist == 0 || forward_dist >= V3_SEQ_HALF {
                None
            } else {
                Some(last.saturating_add(forward_dist))
            }
        }
    }
}

fn queue_keepalive_probe(
    conn: &mut ActiveSeedLinkConn,
    io_timeout: Duration,
) -> Result<(), RecordStreamError> {
    let wire = Command::Info {
        level: InfoLevel::Id,
        filter: None,
    }
    .to_wire(conn.protocol)?;
    conn.pending_write = Some(PendingWrite {
        bytes: wire.into_bytes(),
        written: 0,
        deadline: tokio::time::Instant::now() + io_timeout,
    });
    conn.read_deadline = None;
    Ok(())
}

async fn flush_pending_write(conn: &mut ActiveSeedLinkConn) -> Result<(), RecordStreamError> {
    let Some(pw) = conn.pending_write.as_mut() else {
        return Ok(());
    };
    while pw.written < pw.bytes.len() {
        match tokio::time::timeout_at(pw.deadline, conn.stream.write(&pw.bytes[pw.written..])).await
        {
            Ok(Ok(0)) => {
                conn.pending_write = None;
                return Err(RecordStreamError::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "SeedLink socket write returned 0 bytes",
                )));
            }
            Ok(Ok(n)) => pw.written += n,
            Ok(Err(e)) => {
                conn.pending_write = None;
                return Err(e.into());
            }
            Err(_) => {
                conn.pending_write = None;
                return Err(RecordStreamError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "SeedLink socket write timed out",
                )));
            }
        }
    }
    match tokio::time::timeout_at(pw.deadline, conn.stream.flush()).await {
        Ok(Ok(())) => {
            conn.pending_write = None;
            Ok(())
        }
        Ok(Err(e)) => {
            conn.pending_write = None;
            Err(e.into())
        }
        Err(_) => {
            conn.pending_write = None;
            Err(RecordStreamError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "SeedLink socket write timed out",
            )))
        }
    }
}

async fn connect_and_negotiate_owned(
    endpoint: SeedLinkEndpoint,
    mut hs: ClientHandshake,
    io_timeout: Duration,
) -> Result<ActiveSeedLinkConn, RecordStreamError> {
    let mut rejected = Vec::new();
    loop {
        let mut conn = connect_and_negotiate(&endpoint, &hs, io_timeout).await?;
        // v3 skips a refused station in place; only v4 has to start over.
        if conn.protocol == ProtocolVersion::V3_1 || conn.rejected.is_empty() {
            conn.rejected.append(&mut rejected);
            return Ok(conn);
        }
        // The pipelined SELECT/DATA of a refused v4 station may have changed the previous
        // station's subscription, so negotiate the accepted ones on a clean connection.
        hs.streams
            .retain(|st| !conn.rejected.iter().any(|(id, _)| *id == st.station_id));
        rejected.append(&mut conn.rejected);
        if hs.streams.is_empty() {
            return Err(no_stations_accepted(&rejected));
        }
    }
}

fn no_stations_accepted(rejected: &[(String, String)]) -> RecordStreamError {
    let list: Vec<String> = rejected
        .iter()
        .map(|(id, reason)| format!("{id} ({reason})"))
        .collect();
    RecordStreamError::NoStationsAccepted(list.join(", "))
}

/// Log stations that became refused or accepted since the previous connection.
fn note_rejected_stations(known: &mut Vec<String>, rejected: &[(String, String)]) {
    for (station_id, reason) in rejected {
        if !known.contains(station_id) {
            warn!(%station_id, %reason, "SeedLink server rejected station; continuing without it");
        }
    }
    for station_id in known.iter() {
        if !rejected.iter().any(|(id, _)| id == station_id) {
            info!(%station_id, "SeedLink server accepts station again");
        }
    }
    *known = rejected.iter().map(|(id, _)| id.clone()).collect();
}

fn reject_reason(reply: ServerReply) -> Option<String> {
    match reply {
        ServerReply::Error {
            message, extended, ..
        } => Some(message.or(extended).unwrap_or_else(|| "ERROR".into())),
        _ => None,
    }
}

enum RawPacket {
    V3Data {
        seq: u32,
        payload: Vec<u8>,
    },
    V3Info {
        continued: bool,
        payload: Vec<u8>,
    },
    V4Packet {
        format: u8,
        subformat: u8,
        seq: u64,
        station_id: String,
        payload: Vec<u8>,
    },
    End,
}

fn raw_packet_to_record(raw: RawPacket) -> Result<Option<StreamRecord>, RecordStreamError> {
    match raw {
        RawPacket::V3Data { seq, payload } => {
            let env = WaveformEnvelope::from_mseed_record(u64::from(seq), payload)?;
            let station_id = format!("{}_{}", env.source_id.network(), env.source_id.station());
            Ok(Some(StreamRecord {
                envelope: env,
                origin: StreamOrigin::SeedLink,
                station_id,
            }))
        }
        RawPacket::V4Packet {
            format,
            subformat: _,
            seq,
            station_id,
            payload,
        } => {
            if format == PAYLOAD_FMT_MSEED2 || format == PAYLOAD_FMT_MSEED3 {
                let env = WaveformEnvelope::from_mseed_record(seq, payload)?;
                let sid_station = if station_id.is_empty() {
                    format!("{}_{}", env.source_id.network(), env.source_id.station())
                } else {
                    station_id
                };
                Ok(Some(StreamRecord {
                    envelope: env,
                    origin: StreamOrigin::SeedLink,
                    station_id: sid_station,
                }))
            } else {
                debug!(
                    format = %char::from(format),
                    seq, "skipping non-waveform SeedLink v4 packet"
                );
                Ok(None)
            }
        }
        RawPacket::V3Info { .. } | RawPacket::End => Ok(None),
    }
}

async fn connect_and_negotiate(
    endpoint: &SeedLinkEndpoint,
    hs: &ClientHandshake,
    io_timeout: Duration,
) -> Result<ActiveSeedLinkConn, RecordStreamError> {
    let addr = endpoint.socket_addr_str();
    let tcp = timeout(io_timeout, TcpStream::connect(&addr))
        .await
        .map_err(|_| {
            RecordStreamError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("TCP connect to {addr} timed out"),
            ))
        })??;

    let mut stream: Box<dyn AsyncByteStream> = if endpoint.tls {
        let (tls_cfg, _skipped) = build_rustls_client_config(&endpoint.tls_options)?;
        let connector = TlsConnector::from(Arc::clone(&tls_cfg));
        let server_name_str = endpoint
            .tls_options
            .server_name_override
            .as_deref()
            .unwrap_or(&endpoint.host);
        let server_name = ServerName::try_from(server_name_str.to_string()).map_err(|e| {
            RecordStreamError::TlsConfig(format!(
                "invalid TLS server name '{server_name_str}': {e}"
            ))
        })?;
        let tls_stream = timeout(
            endpoint.tls_options.handshake_timeout,
            connector.connect(server_name, tcp),
        )
        .await
        .map_err(|_| RecordStreamError::TlsTimeout(endpoint.tls_options.handshake_timeout))??;
        Box::new(tls_stream)
    } else {
        Box::new(tcp)
    };

    let mut recv_buf = Vec::with_capacity(16384);

    // 1. HELLO
    write_all_timed(&mut stream, b"HELLO\r\n", io_timeout).await?;
    let line1 = read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?;
    let line2 = read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?;
    let hello = HelloResponse::parse(&line1, &line2)?;
    let proto = hs.select_protocol(&hello).map_err(|e| {
        if hs.preferred_protocol.is_some() {
            RecordStreamError::InvalidConfig(e.to_string())
        } else {
            RecordStreamError::Protocol(e)
        }
    })?;

    // 2. SLPROTO / CAPABILITIES / USERAGENT / AUTH / BATCH
    let mut batch_active = false;
    if proto == ProtocolVersion::V4_0 {
        let cmd = Command::SlProto { major: 4, minor: 0 }.to_wire(proto)?;
        write_all_timed(&mut stream, cmd.as_bytes(), io_timeout).await?;
        let reply =
            ServerReply::parse(&read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?)?;
        if !reply.is_ok() {
            return Err(RecordStreamError::Protocol(
                ProtoError::UnsupportedProtocol("SLPROTO 4.0 rejected by server".into()),
            ));
        }

        let ua_cmd = Command::UserAgent(hs.user_agent.clone()).to_wire(proto)?;
        write_all_timed(&mut stream, ua_cmd.as_bytes(), io_timeout).await?;
        let _ua_reply =
            ServerReply::parse(&read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?)?;

        if let Some(auth) = &hs.auth {
            let auth_cmd = Command::Auth(auth.clone()).to_wire(proto)?;
            write_all_timed(&mut stream, auth_cmd.as_bytes(), io_timeout).await?;
            let reply =
                ServerReply::parse(&read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?)?;
            if let ServerReply::Error { message, .. } = reply {
                return Err(RecordStreamError::AuthFailed(
                    message.unwrap_or_else(|| "AUTH rejected".into()),
                ));
            }
        }
    } else {
        if hello.has_cap_flag() {
            let cap_cmd = Command::Capabilities(vec!["EXTREPLY".into()]).to_wire(proto)?;
            write_all_timed(&mut stream, cap_cmd.as_bytes(), io_timeout).await?;
            let _cap_reply =
                ServerReply::parse(&read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?)?;
        }
        if hs.batch_mode && !hs.info_only {
            let batch_cmd = Command::Batch.to_wire(proto)?;
            write_all_timed(&mut stream, batch_cmd.as_bytes(), io_timeout).await?;
            let reply =
                ServerReply::parse(&read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?)?;
            // A rejected BATCH is not an error: the server stays in acknowledged mode and
            // replies to every command, so keep reading acks (mirrors libslink).
            batch_active = reply.is_ok();
        }
    }

    let mut rejected: Vec<(String, String)> = Vec::new();

    // 3. Stream negotiation (STATION / SELECT / DATA / FETCH / TIME / END / ENDFETCH)
    if !hs.info_only {
        let commands = hs.build_stream_commands(proto)?;
        if proto == ProtocolVersion::V4_0 {
            // Pipeline commands in batches (excluding trailing END/ENDFETCH), then read all replies.
            let (pipeline, terminator) = if commands
                .last()
                .is_some_and(|c| matches!(c, Command::End | Command::EndFetch))
            {
                (&commands[..commands.len() - 1], commands.last())
            } else {
                (&commands[..], None)
            };

            let mut skipping = false;
            for chunk in pipeline.chunks(100) {
                let mut batch_wire = String::new();
                for c in chunk {
                    batch_wire.push_str(&c.to_wire(proto)?);
                }
                write_all_timed(&mut stream, batch_wire.as_bytes(), io_timeout).await?;
                for c in chunk {
                    let reply = ServerReply::parse(
                        &read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?,
                    )?;
                    if let Command::Station(arg) = c {
                        let reason = reject_reason(reply);
                        skipping = reason.is_some();
                        rejected.extend(reason.map(|r| (arg.to_station_id(), r)));
                        continue;
                    }
                    if !skipping && let ServerReply::Error { code, message, .. } = reply {
                        return Err(RecordStreamError::Protocol(ProtoError::InvalidCommand(
                            format!("{c:?} rejected ({code:?}): {}", message.unwrap_or_default()),
                        )));
                    }
                }
            }

            if rejected.is_empty()
                && let Some(end_cmd) = terminator
            {
                let wire = end_cmd.to_wire(proto)?;
                write_all_timed(&mut stream, wire.as_bytes(), io_timeout).await?;
            }
        } else {
            let is_uni = !commands.is_empty()
                && !commands
                    .iter()
                    .any(|c| matches!(c, Command::Station(_) | Command::End));
            let mut skipping = false;
            let mut accepted = 0usize;
            for cmd in &commands {
                match cmd {
                    Command::Station(_) => skipping = false,
                    Command::End if accepted == 0 && !rejected.is_empty() => {
                        return Err(no_stations_accepted(&rejected));
                    }
                    Command::End => {}
                    // Some servers would apply this to the previously accepted station.
                    _ if skipping => continue,
                    _ => {}
                }
                let wire = cmd.to_wire(proto)?;
                write_all_timed(&mut stream, wire.as_bytes(), io_timeout).await?;
                let expects_ack = match cmd {
                    Command::Select(_) => !batch_active || is_uni,
                    Command::Station(_) => !batch_active,
                    Command::Data { .. } | Command::Fetch { .. } | Command::Time { .. } => {
                        !is_uni && !batch_active
                    }
                    Command::End => false,
                    _ => false,
                };
                if expects_ack {
                    let reply = ServerReply::parse(
                        &read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?,
                    )?;
                    if let Command::Station(arg) = cmd {
                        match reject_reason(reply) {
                            Some(reason) => {
                                skipping = true;
                                rejected.push((arg.to_station_id(), reason));
                            }
                            None => accepted += 1,
                        }
                    } else if !reply.is_ok()
                        && matches!(
                            cmd,
                            Command::Select(_)
                                | Command::Data { .. }
                                | Command::Fetch { .. }
                                | Command::Time { .. }
                        )
                    {
                        return Err(RecordStreamError::Protocol(ProtoError::InvalidCommand(
                            format!("v3 command rejected: {cmd:?}"),
                        )));
                    }
                }
            }
        }
    }

    Ok(ActiveSeedLinkConn {
        stream,
        protocol: proto,
        recv_buf,
        read_deadline: None,
        pending_write: None,
        rejected,
    })
}

async fn write_all_timed(
    stream: &mut Box<dyn AsyncByteStream>,
    bytes: &[u8],
    io_timeout: Duration,
) -> Result<(), RecordStreamError> {
    timeout(io_timeout, async {
        stream.write_all(bytes).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| {
        RecordStreamError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "SeedLink socket write timed out",
        ))
    })??;
    Ok(())
}

async fn read_crlf_line(
    stream: &mut Box<dyn AsyncByteStream>,
    recv_buf: &mut Vec<u8>,
    io_timeout: Duration,
) -> Result<String, RecordStreamError> {
    loop {
        if let Some(pos) = recv_buf.windows(2).position(|w| w == b"\r\n") {
            if pos + 2 > MAX_CRLF_LINE_BYTES {
                return Err(RecordStreamError::Protocol(ProtoError::InvalidReply(
                    format!("SeedLink response line exceeds {MAX_CRLF_LINE_BYTES} byte limit"),
                )));
            }
            let line_bytes: Vec<u8> = recv_buf.drain(..pos + 2).collect();
            return Ok(String::from_utf8_lossy(&line_bytes).into_owned());
        }
        if recv_buf.len() >= MAX_CRLF_LINE_BYTES {
            return Err(RecordStreamError::Protocol(ProtoError::InvalidReply(
                format!("SeedLink response line exceeds {MAX_CRLF_LINE_BYTES} byte limit"),
            )));
        }
        let mut tmp = [0u8; 4096];
        let max_read = (MAX_CRLF_LINE_BYTES - recv_buf.len()).min(tmp.len());
        let n = timeout(io_timeout, stream.read(&mut tmp[..max_read]))
            .await
            .map_err(|_| {
                RecordStreamError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "SeedLink response read timed out",
                ))
            })??;
        if n == 0 {
            return Err(RecordStreamError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed while reading SeedLink response line",
            )));
        }
        recv_buf.extend_from_slice(&tmp[..n]);
    }
}

async fn read_next_seedlink_packet(
    conn: &mut ActiveSeedLinkConn,
    wait_timeout: Duration,
    cap_deadline: Option<tokio::time::Instant>,
) -> Result<RawPacket, RecordStreamError> {
    loop {
        match conn.protocol {
            ProtocolVersion::V3_1 => {
                if let Some((frame, consumed)) = V3Frame::try_decode(&conn.recv_buf)? {
                    conn.recv_buf.drain(..consumed);
                    conn.read_deadline = None;
                    return Ok(match frame {
                        V3Frame::Data { seq, payload } => RawPacket::V3Data { seq, payload },
                        V3Frame::Info { continued, payload } => {
                            RawPacket::V3Info { continued, payload }
                        }
                        V3Frame::End => RawPacket::End,
                    });
                }
            }
            ProtocolVersion::V4_0 => {
                if let Some((frame, consumed)) = V4Frame::try_decode(&conn.recv_buf)? {
                    conn.recv_buf.drain(..consumed);
                    conn.read_deadline = None;
                    return Ok(match frame {
                        V4Frame::Packet {
                            format,
                            subformat,
                            seq,
                            station_id,
                            payload,
                        } => RawPacket::V4Packet {
                            format,
                            subformat,
                            seq,
                            station_id,
                            payload,
                        },
                        V4Frame::End => RawPacket::End,
                    });
                }
            }
        }

        if conn.recv_buf.len() >= MAX_RECV_BUF_BYTES {
            conn.read_deadline = None;
            return Err(RecordStreamError::Protocol(ProtoError::InvalidFrame(
                format!("SeedLink receive buffer exceeds {MAX_RECV_BUF_BYTES} byte limit"),
            )));
        }

        let mut tmp = [0u8; 8192];
        let max_read = (MAX_RECV_BUF_BYTES - conn.recv_buf.len()).min(tmp.len());
        let base_deadline = *conn
            .read_deadline
            .get_or_insert_with(|| tokio::time::Instant::now() + wait_timeout);
        let effective_deadline = match cap_deadline {
            Some(cap) => base_deadline.min(cap),
            None => base_deadline,
        };
        let n = tokio::time::timeout_at(effective_deadline, conn.stream.read(&mut tmp[..max_read]))
            .await
            .map_err(|_| {
                conn.read_deadline = None;
                RecordStreamError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "SeedLink packet read timed out",
                ))
            })?
            .inspect_err(|_| {
                conn.read_deadline = None;
            })?;
        conn.read_deadline = None;
        if n == 0 {
            return Err(RecordStreamError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "SeedLink connection closed by peer",
            )));
        }
        conn.recv_buf.extend_from_slice(&tmp[..n]);
    }
}

fn open_shm_reader(
    path: &Path,
    configured_headroom: Option<u32>,
) -> Result<ShmRingReader, RecordStreamError> {
    let reader = ShmRingReader::open(path)?;
    let headroom = configured_headroom.unwrap_or_else(|| {
        let slots = reader.slot_count();
        if slots >= 16 { (slots / 4).min(256) } else { 0 }
    });
    Ok(reader.with_overrun_headroom(headroom))
}

/// A restarted writer (ring replaced) that numbers below everything already seen has lost its
/// persistent state: the old watermark would drop all of its records as duplicates.
fn is_sequence_reset(last_seq: Option<u64>, shm: &ShmTransportState, seq: u64) -> bool {
    last_seq
        .into_iter()
        .chain(shm.last_seen_shm_seq)
        .max()
        .is_some_and(|wm| seq < wm)
}

fn reset_watermark(
    last_seq: &mut Option<u64>,
    shm: &mut ShmTransportState,
    session: &mut ClientSession,
) {
    warn!(last_seq = ?last_seq, "shm:// writer restarted with lower sequence; resetting watermark");
    *last_seq = None;
    shm.last_seen_shm_seq = None;
    session.progress.clear();
}

/// Normal SHM/backfill overlap drops are small; a drop this far below `last_seq` means the ring was reset.
const SEQ_REGRESSION_THRESHOLD: u64 = 1_000_000;
const RING_EPOCH_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const SEQ_REGRESSION_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Ask the server for its ring identity via `INFO ID`. `Err` when unreachable (retry later),
/// `Ok(None)` when it answered without an epoch.
async fn fetch_ring_epoch(
    config: &RecordStreamConfig,
    endpoint: SeedLinkEndpoint,
) -> Result<Option<String>, ()> {
    // Short bound: SHM reading is paused while probing, so a mute server must not stall it for `io_timeout`.
    let limit = config.io_timeout.min(RING_EPOCH_PROBE_TIMEOUT);
    let mut cfg = config.clone();
    cfg.endpoint = StreamEndpoint::SeedLink(endpoint);
    tokio::time::timeout(limit, async {
        let mut probe = RecordStream::connect_info_only(cfg).await.map_err(drop)?;
        let body = probe.request_info(InfoLevel::Id).await.map_err(drop)?;
        Ok(parse_ring_epoch(&body))
    })
    .await
    .unwrap_or(Err(()))
}

/// Extracts `"ring_epoch":"<hex>"` from the v4 `INFO ID` JSON (no JSON dependency for one field).
fn parse_ring_epoch(body: &[u8]) -> Option<String> {
    let rest = std::str::from_utf8(body)
        .ok()?
        .split_once("\"ring_epoch\"")?
        .1
        .trim_start()
        .strip_prefix(':')?
        .trim_start()
        .strip_prefix('"')?;
    let epoch = rest.split('"').next()?;
    (!epoch.is_empty() && epoch.bytes().all(|b| b.is_ascii_alphanumeric()))
        .then(|| epoch.to_string())
}

fn record_ring_loss(kind: &'static str, skipped: u64) -> u64 {
    static BACKFILL_GAP: AtomicU64 = AtomicU64::new(0);
    static SEQ_REGRESSED: AtomicU64 = AtomicU64::new(0);
    let c = if kind == "backfill_gap" {
        &BACKFILL_GAP
    } else {
        &SEQ_REGRESSED
    };
    c.fetch_add(skipped, Ordering::Relaxed) + skipped
}

fn is_seq_regression(seq: u64, last: u64) -> bool {
    seq <= last && last - seq >= SEQ_REGRESSION_THRESHOLD
}

/// Single wildcard stream without selectors (the default crustarc setup, see `build_backfill_handshake`).
fn is_plain_wildcard(streams: &[StreamConfig]) -> bool {
    streams.is_empty()
        || (streams.len() == 1 && streams[0].is_wildcard() && streams[0].selectors.is_empty())
}

fn backfill_gap_skipped(resume: u64, first_seq: u64) -> Option<u64> {
    (first_seq > resume.saturating_add(1)).then(|| first_seq - (resume + 1))
}

/// Counts every regressed drop; releases the count at most once per interval.
#[derive(Default)]
struct SeqRegressLimiter {
    pending: u64,
    last_warn: Option<std::time::Instant>,
}

impl SeqRegressLimiter {
    fn note(&mut self, now: std::time::Instant) -> Option<u64> {
        self.pending += 1;
        if self
            .last_warn
            .is_some_and(|t| now.duration_since(t) < SEQ_REGRESSION_WARN_INTERVAL)
        {
            return None;
        }
        self.last_warn = Some(now);
        Some(std::mem::take(&mut self.pending))
    }
}

fn note_seq_regressed(station_id: &str, seq: u64, last_seq: u64, path: &'static str) {
    static LIMITER: Mutex<SeqRegressLimiter> = Mutex::new(SeqRegressLimiter {
        pending: 0,
        last_warn: None,
    });
    let skipped = match LIMITER.lock() {
        Ok(mut l) => l.note(std::time::Instant::now()),
        Err(_) => return,
    };
    if let Some(skipped) = skipped {
        let total = record_ring_loss("seq_regressed", skipped);
        warn!(
            kind = "seq_regressed",
            skipped, total, station_id, seq, last_seq, path, "ring_loss"
        );
    }
}

/// An `OverrunGap` was seen: re-verify the ring identity, probe for the first surviving frame,
/// and start a backfill when the gap is real.
fn handle_shm_overrun(
    shm: &mut ShmTransportState,
    missed: u64,
    last_seq_ref: &mut Option<u64>,
    session: &mut ClientSession,
    check_ring_epoch: bool,
) -> Result<(), RecordStreamError> {
    // A recreated ring reattaches as an overrun; re-verify its identity.
    shm.epoch_probe_due = check_ring_epoch && shm.backfill_endpoint.is_some();
    let last_seq = *last_seq_ref;
    // missed == 0 signals ring replacement; probe reads may overrun before a frame lands.
    let mut writer_replaced = std::mem::take(&mut shm.writer_replaced) || missed == 0;
    let watermark = last_seq.into_iter().chain(shm.last_seen_shm_seq).max();
    let mut initiate_backfill = false;
    let mut total_missed = missed;
    let mut probe_retries = 0usize;

    loop {
        match shm.reader.try_read()? {
            ReadOutcome::Frame(frame) => {
                let env = WaveformEnvelope::from_ipc_frame(&frame)?;
                shm.shm_synced = true;
                if writer_replaced && is_sequence_reset(last_seq, shm, env.sequence) {
                    reset_watermark(last_seq_ref, shm, session);
                    shm.push_buffered(env);
                } else if let Some(wm) = watermark {
                    if env.sequence > wm.saturating_add(1) {
                        warn!(
                            missed = total_missed,
                            last_seq = ?last_seq,
                            shm_seq = env.sequence,
                            "shm:// OverrunGap detected"
                        );
                        shm.push_buffered(env);
                        initiate_backfill = true;
                    } else {
                        info!(
                            missed = total_missed,
                            last_seq = ?last_seq,
                            shm_seq = env.sequence,
                            "shm:// OverrunGap already covered by last_seq; draining SHM without backfill"
                        );
                        shm.push_buffered(env);
                    }
                } else {
                    warn!(
                        missed = total_missed,
                        last_seq = ?last_seq,
                        shm_seq = env.sequence,
                        "shm:// OverrunGap detected"
                    );
                    shm.push_buffered(env);
                    initiate_backfill = true;
                }
                break;
            }
            ReadOutcome::OverrunGap { missed: more } => {
                writer_replaced |= more == 0;
                total_missed = total_missed.saturating_add(more);
                probe_retries += 1;
                if probe_retries >= MAX_OVERRUN_PROBE_RETRIES {
                    shm.shm_synced = true;
                    shm.writer_replaced = writer_replaced;
                    warn!(
                        missed = total_missed,
                        last_seq = ?last_seq,
                        "shm:// OverrunGap detected under sustained write pressure"
                    );
                    initiate_backfill = true;
                    break;
                }
            }
            ReadOutcome::Empty if writer_replaced => {
                // New ring still empty: nothing is known missed, so let the next frame run the
                // startup gap check against `last_seq` instead of backfilling now.
                shm.shm_synced = false;
                shm.writer_replaced = true;
                break;
            }
            ReadOutcome::Empty => {
                shm.shm_synced = true;
                warn!(
                    missed = total_missed,
                    last_seq = ?last_seq,
                    "shm:// OverrunGap detected"
                );
                initiate_backfill = true;
                break;
            }
        }
    }

    if initiate_backfill {
        if let Some(ep) = shm.backfill_endpoint.as_ref() {
            let (host, port, tls) = (ep.host.clone(), ep.port, ep.tls);
            shm.backfill.start_episode(last_seq);
            info!(
                host = %host,
                port,
                tls,
                last_seq = ?last_seq,
                "starting shm:// SeedLink backfill"
            );
        } else {
            warn!(
                missed = total_missed,
                last_seq = ?last_seq,
                "shm:// OverrunGap cannot be backfilled: no backfill endpoint configured"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ring_epoch_reads_info_id_json() {
        let body = br#"{"software":"x","ring_epoch": "00ab12cd34ef5678","started":"t"}"#;
        assert_eq!(parse_ring_epoch(body).as_deref(), Some("00ab12cd34ef5678"));
        assert_eq!(parse_ring_epoch(br#"{"software":"x"}"#), None);
        assert_eq!(parse_ring_epoch(br#"{"ring_epoch":""}"#), None);
    }

    #[test]
    fn seq_regression_threshold_and_rate_limit() {
        assert!(!is_seq_regression(5, 10));
        assert!(!is_seq_regression(11, 10));
        assert!(is_seq_regression(1, 1 + SEQ_REGRESSION_THRESHOLD));
        let t0 = std::time::Instant::now();
        let mut l = SeqRegressLimiter::default();
        assert_eq!(l.note(t0), Some(1));
        assert_eq!(l.note(t0 + Duration::from_secs(1)), None);
        assert_eq!(l.note(t0 + Duration::from_secs(59)), None);
        assert_eq!(l.note(t0 + Duration::from_secs(61)), Some(3));
    }

    #[test]
    fn backfill_gap_detection() {
        assert_eq!(backfill_gap_skipped(10, 11), None);
        assert_eq!(backfill_gap_skipped(10, 15), Some(4));
        assert!(is_plain_wildcard(&[]));
    }

    #[tokio::test]
    async fn read_crlf_line_rejects_oversized_line_with_protocol_error() {
        let (client_io, mut server_io) = tokio::io::duplex(16 * 1024);
        let mut stream: Box<dyn AsyncByteStream> = Box::new(client_io);
        let mut recv_buf = Vec::new();

        tokio::spawn(async move {
            let payload = vec![b'A'; 5000];
            let _ = server_io.write_all(&payload).await;
        });

        let err = read_crlf_line(&mut stream, &mut recv_buf, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(err, RecordStreamError::Protocol(_)),
            "expected Protocol error for >4 KiB CRLF line, got {err:?}"
        );
        assert!(recv_buf.len() <= 4096);
    }

    #[tokio::test]
    async fn read_next_seedlink_packet_bounds_recv_buf_and_oversized_v4_header() {
        // 1. Oversized V4Frame header (payload_len > 16 MiB) fails immediately on 17 bytes.
        let (client_io, mut server_io) = tokio::io::duplex(4096);
        let mut conn = ActiveSeedLinkConn {
            stream: Box::new(client_io),
            protocol: ProtocolVersion::V4_0,
            recv_buf: Vec::new(),
            read_deadline: None,
            pending_write: None,
            rejected: Vec::new(),
        };
        tokio::spawn(async move {
            let mut hdr = Vec::with_capacity(17);
            hdr.extend_from_slice(b"SE3D");
            hdr.extend_from_slice(&((16u32 * 1024 * 1024) + 1).to_le_bytes());
            hdr.extend_from_slice(&1u64.to_le_bytes());
            hdr.push(0);
            let _ = server_io.write_all(&hdr).await;
        });
        let err = read_next_seedlink_packet(&mut conn, Duration::from_secs(2), None)
            .await
            .err()
            .expect("oversized V4 header must fail");
        assert!(
            matches!(
                err,
                RecordStreamError::Protocol(ProtoError::InvalidFrame(_))
            ),
            "expected Protocol(InvalidFrame), got {err:?}"
        );

        // 2. Maximum valid V4Frame (16 MiB payload + header + 255-byte station_id) decodes cleanly
        // without triggering MAX_RECV_BUF_BYTES rejection.
        let (client_stream, mut server_stream) = tokio::io::duplex(64 * 1024);
        let mut conn_stream = ActiveSeedLinkConn {
            stream: Box::new(client_stream),
            protocol: ProtocolVersion::V4_0,
            recv_buf: Vec::new(),
            read_deadline: None,
            pending_write: None,
            rejected: Vec::new(),
        };
        let writer = tokio::spawn(async move {
            let mut hdr = Vec::with_capacity(17 + 255);
            hdr.extend_from_slice(b"SE3D");
            hdr.extend_from_slice(&(SL_MAX_PAYLOAD_LEN_V4 as u32).to_le_bytes());
            hdr.extend_from_slice(&1u64.to_le_bytes());
            hdr.push(255);
            hdr.extend_from_slice(&[b'A'; 255]);
            let _ = server_stream.write_all(&hdr).await;
            let chunk = vec![0xAAu8; 64 * 1024];
            for _ in 0..(SL_MAX_PAYLOAD_LEN_V4 / (64 * 1024)) {
                if server_stream.write_all(&chunk).await.is_err() {
                    break;
                }
            }
        });
        let pkt = read_next_seedlink_packet(&mut conn_stream, Duration::from_secs(5), None)
            .await
            .expect("maximum-size valid V4Frame must succeed within MAX_RECV_BUF_BYTES");
        writer.abort();
        match pkt {
            RawPacket::V4Packet {
                station_id,
                payload,
                ..
            } => {
                assert_eq!(station_id.len(), 255);
                assert_eq!(payload.len(), SL_MAX_PAYLOAD_LEN_V4);
            }
            _ => panic!("unexpected decoded non-V4Packet"),
        }
        assert!(conn_stream.recv_buf.len() <= MAX_RECV_BUF_BYTES);
    }

    #[test]
    fn resolve_backfill_sequence_handles_v4_and_v3_24bit_wraparound() {
        // v4 64-bit monotonic comparison
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V4_0, 10, None),
            Some(10)
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V4_0, 10, Some(10)),
            None
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V4_0, 9, Some(10)),
            None
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V4_0, 11, Some(10)),
            Some(11)
        );

        // v3 24-bit modular arithmetic above 0x00FF_FFFF and across wrap boundary
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V3_1, 0x0000_0006, Some(0x0100_0005)),
            Some(0x0100_0006)
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V3_1, 0x0000_0005, Some(0x0100_0005)),
            None
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V3_1, 0x0000_0004, Some(0x0100_0005)),
            None
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V3_1, 0x00FF_FFFF, Some(0x00FF_FFFE)),
            Some(0x00FF_FFFF)
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V3_1, 0x0000_0000, Some(0x00FF_FFFF)),
            Some(0x0100_0000)
        );
        assert_eq!(
            resolve_backfill_sequence(ProtocolVersion::V3_1, 0x0000_0001, Some(0x0100_0000)),
            Some(0x0100_0001)
        );
    }

    #[test]
    fn shm_stream_filter_enforces_station_selector_and_prior_exclusion() {
        let sid_keep_bhz = SourceId::parse("FDSN:XX_KEEP_00_B_H_Z").unwrap();
        let sid_keep_lhz = SourceId::parse("FDSN:XX_KEEP_00_L_H_Z").unwrap();
        let sid_other_lhz = SourceId::parse("FDSN:YY_OTHER_00_L_H_Z").unwrap();

        let filter = ShmStreamFilter::from_configs(&[
            StreamConfig {
                station_id: "*".into(),
                selectors: vec![],
                last_seq: None,
                last_timestamp: None,
            },
            StreamConfig {
                station_id: "XX_KEEP".into(),
                selectors: vec!["00_B_H_Z".into()],
                last_seq: None,
                last_timestamp: None,
            },
        ])
        .unwrap();

        assert!(filter.matches("XX_KEEP", &sid_keep_bhz, 'D'));
        // Concrete station XX_KEEP excludes it from the wildcard "*" slot.
        assert!(!filter.matches("XX_KEEP", &sid_keep_lhz, 'D'));
        // Other stations still match "*".
        assert!(filter.matches("YY_OTHER", &sid_other_lhz, 'D'));
    }
}
