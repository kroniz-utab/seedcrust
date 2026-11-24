use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crust_ipc::{ReadOutcome, ShmRingReader};
use crust_mseed::parse_header;
use crust_slink_proto::{
    ClientHandshake, ClientSession, Command, HelloResponse, InfoLevel, PAYLOAD_FMT_JSON,
    PAYLOAD_FMT_MSEED2, PAYLOAD_FMT_MSEED3, PAYLOAD_SUB_JSON_ERROR, PAYLOAD_SUB_JSON_INFO,
    ProtoError, ProtocolVersion, SL_ALL_DATA_SEQUENCE, SL_HEAD_SIZE_V4, SL_MAX_PAYLOAD_LEN_V4,
    SL_UNSET_SEQUENCE, ServerReply, StreamConfig, StreamProgress, V3Frame, V4Frame,
    extract_v3_info_xml,
};

const MAX_CRLF_LINE_BYTES: usize = 4 * 1024;
const MAX_RECV_BUF_BYTES: usize = SL_HEAD_SIZE_V4 + 255 + SL_MAX_PAYLOAD_LEN_V4;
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
        }
    }
}

trait AsyncByteStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncByteStream for T {}

struct ActiveSeedLinkConn {
    stream: Box<dyn AsyncByteStream>,
    protocol: ProtocolVersion,
    recv_buf: Vec<u8>,
}

enum TransportState {
    Shm {
        reader: ShmRingReader,
        backfill: Option<SeedLinkEndpoint>,
        pending_backfill: VecDeque<StreamRecord>,
    },
    SeedLink {
        endpoint: SeedLinkEndpoint,
        conn: Option<ActiveSeedLinkConn>,
        backoff: BackoffState,
        finished: bool,
        pending_records: VecDeque<StreamRecord>,
    },
}

/// Transport-transparent async waveform consumer across `shm://`, `slink://`, `slinks://`, and `auto`.
pub struct RecordStream {
    config: RecordStreamConfig,
    session: ClientSession,
    transport: TransportState,
    last_seq: Option<u64>,
    backfill_events: u64,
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

        let session = ClientSession::new(hs);

        match &config.endpoint {
            StreamEndpoint::Shm { path, backfill } => {
                let reader = ShmRingReader::open(path)?;
                Ok(Self {
                    transport: TransportState::Shm {
                        reader,
                        backfill: backfill.as_deref().cloned(),
                        pending_backfill: VecDeque::new(),
                    },
                    config,
                    session,
                    last_seq: None,
                    backfill_events: 0,
                })
            }
            StreamEndpoint::Auto { shm_path, remote } => {
                if shm_path.exists()
                    && let Ok(reader) = ShmRingReader::open(shm_path)
                {
                    info!(path = %shm_path.display(), "RecordStream auto attached to local shm://");
                    return Ok(Self {
                        transport: TransportState::Shm {
                            reader,
                            backfill: Some(remote.clone()),
                            pending_backfill: VecDeque::new(),
                        },
                        config,
                        session,
                        last_seq: None,
                        backfill_events: 0,
                    });
                }

                info!(
                    host = %remote.host,
                    port = remote.port,
                    tls = remote.tls,
                    "RecordStream auto falling back to remote SeedLink"
                );
                let mut stream = Self {
                    transport: TransportState::SeedLink {
                        endpoint: remote.clone(),
                        conn: None,
                        backoff: BackoffState::new(config.backoff),
                        finished: false,
                        pending_records: VecDeque::new(),
                    },
                    config,
                    session,
                    last_seq: None,
                    backfill_events: 0,
                };
                stream.ensure_seedlink_connected().await?;
                Ok(stream)
            }
            StreamEndpoint::SeedLink(endpoint) => {
                let mut stream = Self {
                    transport: TransportState::SeedLink {
                        endpoint: endpoint.clone(),
                        conn: None,
                        backoff: BackoffState::new(config.backoff),
                        finished: false,
                        pending_records: VecDeque::new(),
                    },
                    config,
                    session,
                    last_seq: None,
                    backfill_events: 0,
                };
                stream.ensure_seedlink_connected().await?;
                Ok(stream)
            }
        }
    }

    /// Return the active primary transport origin (`Shm` or `SeedLink`).
    pub fn active_origin(&self) -> StreamOrigin {
        match &self.transport {
            TransportState::Shm { .. } => StreamOrigin::Shm,
            TransportState::SeedLink { .. } => StreamOrigin::SeedLink,
        }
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

    /// Export current per-stream progress as a [`StateFile`] and write it atomically to `path`.
    pub fn save_state(
        &self,
        path: impl AsRef<Path>,
        format: StateFileFormat,
    ) -> Result<(), RecordStreamError> {
        let mut entries = Vec::new();
        for st in &self.session.handshake.streams {
            if st.is_wildcard() {
                entries.push(StateEntry {
                    station_id: st.station_id.clone(),
                    sequence: st
                        .last_seq
                        .filter(|&s| s != SL_UNSET_SEQUENCE && s != SL_ALL_DATA_SEQUENCE),
                    timestamp: st.last_timestamp.clone(),
                });
            }
        }
        for prog in self.stream_progress() {
            entries.push(StateEntry {
                station_id: prog.station_id,
                sequence: Some(prog.last_seq),
                timestamp: prog.last_timestamp,
            });
        }
        StateFile::new(entries).write_atomic(path, format)
    }

    /// Apply previously recovered [`StateFile`] checkpoints to the stream configurations.
    pub fn apply_state_file(&mut self, state: &StateFile) {
        for entry in &state.entries {
            if let Some(st) = self
                .session
                .handshake
                .streams
                .iter_mut()
                .find(|s| s.station_id == entry.station_id)
            {
                st.last_seq = entry.sequence;
                st.last_timestamp = entry.timestamp.clone();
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
            }

            if let Some(seq) = entry.sequence {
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
            TransportState::Shm { .. } => self.next_shm_or_backfill_record().await,
            TransportState::SeedLink { .. } => self.next_seedlink_record().await,
        }
    }

    /// Issue an inline `INFO <level>` request on a SeedLink stream and reassemble the full XML/JSON body.
    pub async fn request_info(&mut self, level: InfoLevel) -> Result<Vec<u8>, RecordStreamError> {
        let io_timeout = self.config.io_timeout;
        let TransportState::SeedLink { .. } = &self.transport else {
            return Err(RecordStreamError::InvalidConfig(
                "INFO query requires a SeedLink transport".into(),
            ));
        };
        self.ensure_seedlink_connected().await?;

        let TransportState::SeedLink {
            conn,
            pending_records,
            ..
        } = &mut self.transport
        else {
            return Err(RecordStreamError::InvalidConfig(
                "expected SeedLink transport".into(),
            ));
        };
        let active = conn.as_mut().ok_or_else(|| {
            RecordStreamError::Io(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "SeedLink connection unavailable",
            ))
        })?;

        let wire = Command::Info {
            level,
            filter: None,
        }
        .to_wire(active.protocol)?;
        write_all_timed(&mut active.stream, wire.as_bytes(), io_timeout).await?;

        let mut assembled = Vec::new();
        loop {
            match read_next_seedlink_packet(active, io_timeout).await? {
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
                        pending_records.push_back(rec);
                    }
                }
            }
        }
    }

    async fn next_shm_or_backfill_record(
        &mut self,
    ) -> Result<Option<StreamRecord>, RecordStreamError> {
        let poll_interval = self.config.shm_poll_interval;

        loop {
            let gap_info = {
                let TransportState::Shm {
                    reader,
                    backfill,
                    pending_backfill,
                } = &mut self.transport
                else {
                    return Err(RecordStreamError::InvalidConfig(
                        "expected SHM transport".into(),
                    ));
                };

                if let Some(rec) = pending_backfill.pop_front() {
                    return Ok(Some(rec));
                }

                match reader.try_read()? {
                    ReadOutcome::Frame(frame) => {
                        let env = WaveformEnvelope::from_ipc_frame(&frame)?;
                        if self.last_seq.is_some_and(|last| env.sequence <= last) {
                            // SHM cursor may still sit behind backfill's high-water sequence.
                            continue;
                        }
                        let station_id =
                            format!("{}_{}", env.source_id.network(), env.source_id.station());
                        let seq = env.sequence;
                        let ts = parse_header(&env.record)
                            .ok()
                            .map(|h| h.start_time.to_string());
                        self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
                        self.session.record_packet(&station_id, seq, ts);
                        return Ok(Some(StreamRecord {
                            envelope: env,
                            origin: StreamOrigin::Shm,
                            station_id,
                        }));
                    }
                    ReadOutcome::Empty => None,
                    ReadOutcome::OverrunGap { missed } => {
                        warn!(
                            missed,
                            last_seq = ?self.last_seq,
                            "shm:// OverrunGap detected"
                        );
                        Some((missed, backfill.clone()))
                    }
                }
            };

            if let Some((_missed, Some(endpoint))) = gap_info {
                self.run_overrun_backfill(&endpoint).await?;
                continue;
            }
            if gap_info.is_some() {
                // No backfill endpoint configured: continue reading from resynchronized cursor.
                continue;
            }

            tokio::time::sleep(poll_interval).await;
        }
    }

    async fn run_overrun_backfill(
        &mut self,
        endpoint: &SeedLinkEndpoint,
    ) -> Result<(), RecordStreamError> {
        let resume_from = self.last_seq;
        let mut backfill_streams = self.session.handshake.streams.clone();
        if backfill_streams.is_empty() {
            backfill_streams.push(StreamConfig {
                station_id: "*".to_string(),
                selectors: Vec::new(),
                last_seq: resume_from.or(Some(SL_ALL_DATA_SEQUENCE)),
                last_timestamp: None,
            });
        } else {
            for st in &mut backfill_streams {
                if !st.is_wildcard() {
                    if let Some(prog) = self.session.progress.get(&st.station_id) {
                        st.last_seq = Some(prog.last_seq);
                    } else if st.last_seq.is_none() {
                        st.last_seq = resume_from.or(Some(SL_ALL_DATA_SEQUENCE));
                    }
                } else if st.last_seq.is_none() {
                    st.last_seq = resume_from.or(Some(SL_ALL_DATA_SEQUENCE));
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

        let mut conn = connect_and_negotiate(endpoint, &hs, self.config.io_timeout).await?;
        let mut recovered = VecDeque::new();

        loop {
            let pkt = read_next_seedlink_packet(&mut conn, self.config.io_timeout).await;
            match pkt {
                Ok(RawPacket::End) => break,
                Ok(raw) => {
                    if let Some(rec) = raw_packet_to_record(raw)? {
                        let dominated =
                            resume_from.is_some_and(|last| rec.envelope.sequence <= last);
                        if !dominated {
                            let ts = parse_header(&rec.envelope.record)
                                .ok()
                                .map(|h| h.start_time.to_string());
                            let seq = rec.envelope.sequence;
                            self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
                            self.session.record_packet(&rec.station_id, seq, ts);
                            recovered.push_back(StreamRecord {
                                envelope: rec.envelope,
                                origin: StreamOrigin::Backfill,
                                station_id: rec.station_id,
                            });
                        }
                    }
                }
                Err(RecordStreamError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    break;
                }
                Err(e) => return Err(e),
            }
        }

        self.backfill_events = self.backfill_events.saturating_add(1);
        if let TransportState::Shm {
            pending_backfill, ..
        } = &mut self.transport
        {
            pending_backfill.extend(recovered);
        }
        Ok(())
    }

    async fn ensure_seedlink_connected(&mut self) -> Result<(), RecordStreamError> {
        let io_timeout = self.config.io_timeout;
        let TransportState::SeedLink {
            endpoint,
            conn,
            backoff,
            finished,
            ..
        } = &mut self.transport
        else {
            return Ok(());
        };
        if *finished || conn.is_some() {
            return Ok(());
        }

        self.session.handshake.preferred_protocol = match endpoint.protocol {
            ProtocolPreference::Auto => None,
            ProtocolPreference::PinV4 => Some(ProtocolVersion::V4_0),
            ProtocolPreference::PinV3 => Some(ProtocolVersion::V3_1),
        };
        self.session.handshake.auth = endpoint.auth.clone();

        loop {
            match connect_and_negotiate(endpoint, &self.session.handshake, io_timeout).await {
                Ok(new_conn) => {
                    self.session.protocol = Some(new_conn.protocol);
                    backoff.reset();
                    *conn = Some(new_conn);
                    return Ok(());
                }
                Err(e @ RecordStreamError::AuthFailed(_))
                | Err(e @ RecordStreamError::InvalidConfig(_))
                | Err(e @ RecordStreamError::TlsConfig(_)) => {
                    return Err(e);
                }
                Err(e) => {
                    let delay = backoff.next_delay();
                    warn!(
                        error = %e,
                        delay_ms = delay.as_millis(),
                        attempt = backoff.attempts(),
                        "SeedLink connect/negotiate failed; backing off"
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    async fn next_seedlink_record(&mut self) -> Result<Option<StreamRecord>, RecordStreamError> {
        let io_timeout = self.config.io_timeout;
        let idle_timeout = self.config.idle_timeout;
        let keepalive_interval = self.config.keepalive_interval.filter(|d| !d.is_zero());
        let mut idle_deadline = idle_timeout.map(|d| tokio::time::Instant::now() + d);
        let mut awaiting_keepalive = false;

        loop {
            if let TransportState::SeedLink {
                pending_records, ..
            } = &mut self.transport
                && let Some(rec) = pending_records.pop_front()
            {
                let ts = parse_header(&rec.envelope.record)
                    .ok()
                    .map(|h| h.start_time.to_string());
                let seq = rec.envelope.sequence;
                self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
                self.session.record_packet(&rec.station_id, seq, ts);
                return Ok(Some(rec));
            }
            if let TransportState::SeedLink { finished: true, .. } = &self.transport {
                return Ok(None);
            }

            if let Some(dl) = idle_deadline
                && tokio::time::Instant::now() >= dl
            {
                self.disconnect_seedlink_cleanly(io_timeout).await;
                return Ok(None);
            }

            self.ensure_seedlink_connected().await?;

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
                let TransportState::SeedLink { conn, .. } = &mut self.transport else {
                    return Ok(None);
                };
                match conn.as_mut() {
                    Some(c) => read_next_seedlink_packet(c, wait_timeout).await,
                    None => continue,
                }
            };

            match pkt_res {
                Ok(RawPacket::End) => {
                    if let TransportState::SeedLink { conn, finished, .. } = &mut self.transport {
                        *conn = None;
                        *finished = true;
                    }
                    return Ok(None);
                }
                Ok(raw) => {
                    awaiting_keepalive = false;
                    if let Some(rec) = raw_packet_to_record(raw)? {
                        let ts = parse_header(&rec.envelope.record)
                            .ok()
                            .map(|h| h.start_time.to_string());
                        let seq = rec.envelope.sequence;
                        self.last_seq = Some(self.last_seq.map_or(seq, |cur| cur.max(seq)));
                        self.session.record_packet(&rec.station_id, seq, ts);
                        return Ok(Some(rec));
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
                        let send_res = {
                            let TransportState::SeedLink { conn, .. } = &mut self.transport else {
                                return Ok(None);
                            };
                            match conn.as_mut() {
                                Some(c) => send_keepalive_probe(c, io_timeout).await,
                                None => Ok(()),
                            }
                        };
                        match send_res {
                            Ok(()) => {
                                awaiting_keepalive = true;
                                continue;
                            }
                            Err(send_err) => {
                                self.handle_seedlink_disconnect(send_err).await;
                                awaiting_keepalive = false;
                                idle_deadline =
                                    idle_timeout.map(|d| tokio::time::Instant::now() + d);
                                continue;
                            }
                        }
                    }
                    self.handle_seedlink_disconnect(e).await;
                    awaiting_keepalive = false;
                }
                Err(e @ RecordStreamError::AuthFailed(_))
                | Err(e @ RecordStreamError::InvalidConfig(_)) => return Err(e),
                Err(e) => {
                    self.handle_seedlink_disconnect(e).await;
                    awaiting_keepalive = false;
                }
            }
        }
    }

    async fn disconnect_seedlink_cleanly(&mut self, io_timeout: Duration) {
        if let TransportState::SeedLink { conn, finished, .. } = &mut self.transport {
            if let Some(mut c) = conn.take() {
                let bye_timeout = io_timeout.min(Duration::from_millis(100));
                if let Ok(wire) = Command::Bye.to_wire(c.protocol) {
                    let _ = write_all_timed(&mut c.stream, wire.as_bytes(), bye_timeout).await;
                }
            }
            *finished = true;
        }
    }

    async fn handle_seedlink_disconnect(&mut self, err: RecordStreamError) {
        let delay = if let TransportState::SeedLink { conn, backoff, .. } = &mut self.transport {
            *conn = None;
            backoff.next_delay()
        } else {
            Duration::from_secs(1)
        };
        warn!(
            error = %err,
            delay_ms = delay.as_millis(),
            "SeedLink stream interrupted; reconnecting after backoff"
        );
        tokio::time::sleep(delay).await;
    }
}

async fn send_keepalive_probe(
    conn: &mut ActiveSeedLinkConn,
    io_timeout: Duration,
) -> Result<(), RecordStreamError> {
    let wire = Command::Info {
        level: InfoLevel::Id,
        filter: None,
    }
    .to_wire(conn.protocol)?;
    write_all_timed(&mut conn.stream, wire.as_bytes(), io_timeout).await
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
        if hs.batch_mode {
            let batch_cmd = Command::Batch.to_wire(proto)?;
            write_all_timed(&mut stream, batch_cmd.as_bytes(), io_timeout).await?;
            let _ =
                ServerReply::parse(&read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?)?;
        }
    }

    // 3. Stream negotiation (STATION / SELECT / DATA / FETCH / TIME / END / ENDFETCH)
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
                if let ServerReply::Error { code, message, .. } = reply {
                    return Err(RecordStreamError::Protocol(ProtoError::InvalidCommand(
                        format!("{c:?} rejected ({code:?}): {}", message.unwrap_or_default()),
                    )));
                }
            }
        }

        if let Some(end_cmd) = terminator {
            let wire = end_cmd.to_wire(proto)?;
            write_all_timed(&mut stream, wire.as_bytes(), io_timeout).await?;
        }
    } else {
        let is_uni = !commands.is_empty()
            && !commands
                .iter()
                .any(|c| matches!(c, Command::Station(_) | Command::End));
        for cmd in &commands {
            let wire = cmd.to_wire(proto)?;
            write_all_timed(&mut stream, wire.as_bytes(), io_timeout).await?;
            let expects_ack = match cmd {
                Command::Select(_) => !hs.batch_mode || is_uni,
                Command::Station(_) => !hs.batch_mode,
                Command::Data { .. } | Command::Fetch { .. } | Command::Time { .. } => {
                    !is_uni && !hs.batch_mode
                }
                Command::End => false,
                _ => false,
            };
            if expects_ack {
                let reply = ServerReply::parse(
                    &read_crlf_line(&mut stream, &mut recv_buf, io_timeout).await?,
                )?;
                if !reply.is_ok()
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

    Ok(ActiveSeedLinkConn {
        stream,
        protocol: proto,
        recv_buf,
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
    io_timeout: Duration,
) -> Result<RawPacket, RecordStreamError> {
    loop {
        match conn.protocol {
            ProtocolVersion::V3_1 => {
                if let Some((frame, consumed)) = V3Frame::try_decode(&conn.recv_buf)? {
                    conn.recv_buf.drain(..consumed);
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
            return Err(RecordStreamError::Protocol(ProtoError::InvalidFrame(
                format!("SeedLink receive buffer exceeds {MAX_RECV_BUF_BYTES} byte limit"),
            )));
        }

        let mut tmp = [0u8; 8192];
        let max_read = (MAX_RECV_BUF_BYTES - conn.recv_buf.len()).min(tmp.len());
        let n = timeout(io_timeout, conn.stream.read(&mut tmp[..max_read]))
            .await
            .map_err(|_| {
                RecordStreamError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "SeedLink packet read timed out",
                ))
            })??;
        if n == 0 {
            return Err(RecordStreamError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "SeedLink connection closed by peer",
            )));
        }
        conn.recv_buf.extend_from_slice(&tmp[..n]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        };
        tokio::spawn(async move {
            let mut hdr = Vec::with_capacity(17);
            hdr.extend_from_slice(b"SE3D");
            hdr.extend_from_slice(&((16u32 * 1024 * 1024) + 1).to_le_bytes());
            hdr.extend_from_slice(&1u64.to_le_bytes());
            hdr.push(0);
            let _ = server_io.write_all(&hdr).await;
        });
        let err = read_next_seedlink_packet(&mut conn, Duration::from_secs(2))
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
        let pkt = read_next_seedlink_packet(&mut conn_stream, Duration::from_secs(5))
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
}
