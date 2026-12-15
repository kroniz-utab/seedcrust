use std::collections::HashMap;

use crust_mseed::{SourceId, parse_header, repack_to_v2_records};

use crate::command::{Command, DataSeq, StationArg};
use crate::error::ProtoError;
use crate::frame::{SL_RECORD_SIZE_V3, V3Frame, V4Frame};
use crate::glob::glob_match;
use crate::types::{
    AuthCredentials, HelloResponse, InfoLevel, ProtocolVersion, ServerReply, StreamSelector,
    V4ErrorCode, selectors_match,
};
use crate::utils::{SL_ALL_DATA_SEQUENCE, SL_UNSET_SEQUENCE, v3_wire_seq};

/// Stream subscription configuration used by client handshakes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamConfig {
    /// Canonical station ID (`NET_STA`) or glob pattern (`XX_*`, `*`).
    pub station_id: String,
    /// Space-separated selectors (v3 or v4 format). Empty = all streams.
    pub selectors: Vec<String>,
    /// Last consumed sequence number (`None` = live edge, `Some(SL_ALL_DATA_SEQUENCE)` = `ALL`,
    /// `Some(n)` = resume from `n + 1`).
    pub last_seq: Option<u64>,
    /// Last packet timestamp (used when `last_packet_time` is enabled in v3).
    pub last_timestamp: Option<String>,
}

impl StreamConfig {
    pub fn is_wildcard(&self) -> bool {
        self.station_id.contains('*') || self.station_id.contains('?')
    }
}

/// Per-station progress tracked by [`ClientSession`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamProgress {
    pub station_id: String,
    pub last_seq: u64,
    pub last_timestamp: Option<String>,
}

/// Protocol phase of [`ClientSession`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientPhase {
    Init,
    AwaitingHello,
    AwaitingPreCommands,
    Negotiating,
    Streaming,
    Finished,
}

/// Client-side SeedLink v3.1 / v4.0 protocol state machine & negotiation planner.
#[derive(Debug, Clone)]
pub struct ClientHandshake {
    pub streams: Vec<StreamConfig>,
    pub preferred_protocol: Option<ProtocolVersion>,
    pub user_agent: String,
    pub auth: Option<AuthCredentials>,
    pub dialup: bool,
    pub batch_mode: bool,
    pub info_only: bool,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub last_packet_time: bool,
    pub force_multi_station_v3: bool,
}

impl ClientHandshake {
    pub fn new(user_agent: impl Into<String>, streams: Vec<StreamConfig>) -> Self {
        Self {
            streams,
            preferred_protocol: None,
            user_agent: user_agent.into(),
            auth: None,
            dialup: false,
            batch_mode: false,
            info_only: false,
            start_time: None,
            end_time: None,
            last_packet_time: false,
            force_multi_station_v3: false,
        }
    }

    /// Decide protocol version from server `HELLO` response and caller constraints.
    pub fn select_protocol(&self, hello: &HelloResponse) -> Result<ProtocolVersion, ProtoError> {
        match self.preferred_protocol {
            Some(ProtocolVersion::V4_0) => {
                if hello.supports_v4() {
                    Ok(ProtocolVersion::V4_0)
                } else {
                    Err(ProtoError::UnsupportedProtocol(
                        "server does not advertise SLPROTO:4.x".into(),
                    ))
                }
            }
            Some(ProtocolVersion::V3_1) => {
                if hello.supports_v3() {
                    Ok(ProtocolVersion::V3_1)
                } else {
                    Err(ProtoError::UnsupportedProtocol(
                        "server does not support SeedLink v3.1".into(),
                    ))
                }
            }
            None => {
                if hello.supports_v4() {
                    Ok(ProtocolVersion::V4_0)
                } else {
                    Ok(ProtocolVersion::V3_1)
                }
            }
        }
    }

    /// Build ordered negotiation commands after `HELLO` and `SLPROTO`/`USERAGENT`/`AUTH`/`BATCH`.
    ///
    /// Orders concrete non-wildcard stations before wildcard entries, and requests live-edge `DATA`
    /// (without a stale sequence) on overlapping wildcard entries per `libslink` semantics.
    pub fn build_stream_commands(
        &self,
        proto: ProtocolVersion,
    ) -> Result<Vec<Command>, ProtoError> {
        if self.info_only {
            return Ok(Vec::new());
        }
        let mut cmds = Vec::new();
        let is_uni_v3 = proto == ProtocolVersion::V3_1
            && !self.force_multi_station_v3
            && self.streams.len() == 1
            && self.streams[0].station_id == "*";

        if is_uni_v3 {
            let st = &self.streams[0];
            for sel in &st.selectors {
                cmds.push(Command::Select(Some(sel.clone())));
            }
            cmds.push(self.build_action_command(proto, st, false)?);
            return Ok(cmds);
        }

        let mut concrete = Vec::new();
        let mut wildcards = Vec::new();
        for st in &self.streams {
            if st.is_wildcard() {
                wildcards.push(st);
            } else {
                concrete.push(st);
            }
        }

        for st in concrete.iter().chain(wildcards.iter()) {
            let overlaps_concrete = !self.dialup
                && st.is_wildcard()
                && concrete
                    .iter()
                    .any(|c| glob_match(&c.station_id, &st.station_id));

            cmds.push(Command::Station(StationArg::from_station_id(
                &st.station_id,
                proto,
            )?));
            for sel in &st.selectors {
                cmds.push(Command::Select(Some(sel.clone())));
            }
            cmds.push(self.build_action_command(proto, st, overlaps_concrete)?);
        }

        cmds.push(if proto == ProtocolVersion::V4_0 && self.dialup {
            Command::EndFetch
        } else {
            Command::End
        });

        Ok(cmds)
    }

    fn build_action_command(
        &self,
        proto: ProtocolVersion,
        st: &StreamConfig,
        suppress_seq_for_overlap: bool,
    ) -> Result<Command, ProtoError> {
        if let Some(start) = &self.start_time {
            return match proto {
                ProtocolVersion::V3_1 => Ok(Command::Time {
                    start_time: start.clone(),
                    end_time: self.end_time.clone(),
                }),
                ProtocolVersion::V4_0 => {
                    let seq = if suppress_seq_for_overlap {
                        Some(DataSeq::All)
                    } else {
                        match st.last_seq {
                            None | Some(SL_UNSET_SEQUENCE) | Some(SL_ALL_DATA_SEQUENCE) => {
                                Some(DataSeq::All)
                            }
                            Some(n) => Some(DataSeq::Seq(n.saturating_add(1))),
                        }
                    };
                    Ok(Command::Data {
                        seq,
                        start_time: Some(start.clone()),
                        end_time: self.end_time.clone(),
                    })
                }
            };
        }

        let resume_seq = if suppress_seq_for_overlap {
            None
        } else {
            st.last_seq
        };

        let ts = if self.last_packet_time {
            st.last_timestamp.clone()
        } else {
            None
        };

        match proto {
            ProtocolVersion::V3_1 => {
                let wire_seq = match resume_seq {
                    None | Some(SL_UNSET_SEQUENCE) => None,
                    Some(SL_ALL_DATA_SEQUENCE) => Some(0),
                    Some(n) => Some(u64::from(v3_wire_seq(n.saturating_add(1)))),
                };
                if self.dialup {
                    Ok(Command::Fetch {
                        seq: wire_seq,
                        start_time: ts,
                    })
                } else {
                    Ok(Command::Data {
                        seq: wire_seq.map(DataSeq::Seq),
                        start_time: ts,
                        end_time: None,
                    })
                }
            }
            ProtocolVersion::V4_0 => {
                let seq = match resume_seq {
                    None | Some(SL_UNSET_SEQUENCE) => None,
                    Some(SL_ALL_DATA_SEQUENCE) => Some(DataSeq::All),
                    Some(n) => Some(DataSeq::Seq(n.saturating_add(1))),
                };
                Ok(Command::Data {
                    seq,
                    start_time: None,
                    end_time: None,
                })
            }
        }
    }
}

/// Stateful SeedLink client session tracking negotiated protocol and per-station sequences.
#[derive(Debug, Clone)]
pub struct ClientSession {
    pub handshake: ClientHandshake,
    pub phase: ClientPhase,
    pub protocol: Option<ProtocolVersion>,
    pub hello: Option<HelloResponse>,
    pub batch_active: bool,
    pub progress: HashMap<String, StreamProgress>,
}

impl ClientSession {
    pub fn new(handshake: ClientHandshake) -> Self {
        let mut progress = HashMap::new();
        for st in &handshake.streams {
            if !st.is_wildcard()
                && let Some(seq) = st.last_seq
                && seq != SL_UNSET_SEQUENCE
                && seq != SL_ALL_DATA_SEQUENCE
            {
                progress.insert(
                    st.station_id.clone(),
                    StreamProgress {
                        station_id: st.station_id.clone(),
                        last_seq: seq,
                        last_timestamp: st.last_timestamp.clone(),
                    },
                );
            }
        }
        Self {
            handshake,
            phase: ClientPhase::Init,
            protocol: None,
            hello: None,
            batch_active: false,
            progress,
        }
    }

    /// Record a received packet's sequence and optional timestamp for resume tracking.
    pub fn record_packet(&mut self, station_id: &str, seq: u64, timestamp: Option<String>) {
        let entry = self
            .progress
            .entry(station_id.to_string())
            .or_insert_with(|| StreamProgress {
                station_id: station_id.to_string(),
                last_seq: seq,
                last_timestamp: None,
            });
        entry.last_seq = seq;
        if timestamp.is_some() {
            entry.last_timestamp = timestamp;
        }

        // Also update or materialize matching non-wildcard entry in handshake.streams for reconnects.
        if let Some(st) = self
            .handshake
            .streams
            .iter_mut()
            .find(|s| s.station_id == station_id)
        {
            st.last_seq = Some(seq);
            if entry.last_timestamp.is_some() {
                st.last_timestamp = entry.last_timestamp.clone();
            }
        } else if let Some(wild) = self
            .handshake
            .streams
            .iter()
            .find(|s| s.is_wildcard() && glob_match(station_id, &s.station_id))
            .cloned()
        {
            self.handshake.streams.push(StreamConfig {
                station_id: station_id.to_string(),
                selectors: wild.selectors,
                last_seq: Some(seq),
                last_timestamp: entry.last_timestamp.clone(),
            });
        }
    }
}

/// True when `raw_line` is a `STATION` command line, parsed or not.
fn line_is_station(raw_line: &str) -> bool {
    let trimmed = raw_line.trim_end_matches(['\r', '\n']).trim();
    let verb = trimmed
        .split_once(char::is_whitespace)
        .map_or(trimmed, |(v, _)| v);
    verb.eq_ignore_ascii_case("STATION")
}

/// Phase of a server-side SeedLink session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerPhase {
    Handshaking,
    Streaming,
    Fetching,
    Closed,
}

/// Per-station subscription configured on [`ServerSession`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerStationSlot {
    /// Canonical pattern (`NET_STA`, `XX_*`, `*`).
    pub station_pattern: String,
    /// Selectors attached to this station slot.
    pub selectors: Vec<StreamSelector>,
    /// Requested start sequence (`None` = live edge, `Some(SL_ALL_DATA_SEQUENCE)` = all buffered).
    pub start_seq: Option<u64>,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub fetch_mode: bool,
}

impl ServerStationSlot {
    /// Check whether a candidate `(station_id, source_id, data_type)` matches this slot's own
    /// pattern and selectors. Prior-match exclusion is the caller's job: only the first slot
    /// whose pattern matches the station may deliver (see [`ServerSession::matches_packet`]).
    pub fn matches(&self, station_id: &str, sid: &SourceId, data_type: char) -> bool {
        glob_match(station_id, &self.station_pattern)
            && selectors_match(&self.selectors, sid, data_type)
    }
}

/// Action emitted by [`ServerSession::handle_command`] for the server I/O loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerAction {
    /// Send two-line `HELLO` response.
    SendHello,
    /// Send a command reply (suppressed automatically when `BATCH` mode is active).
    SendReply(ServerReply),
    /// Verify `AUTH` credentials via server authenticator and reply `OK` / `ERROR AUTH`.
    VerifyAuth(AuthCredentials),
    /// Send `CAT` station list followed by 3-byte `"END"`.
    SendCat,
    /// Send `INFO` response (v3 `SLINFO` XML frames or v4 `J`/`I` JSON frame).
    SendInfo {
        level: InfoLevel,
        filter: Option<String>,
    },
    /// Transition into real-time streaming or finite fetch mode.
    StartTransfer { fetch_only: bool },
    /// Close the connection cleanly.
    Close,
}

/// Sans-I/O SeedLink v3.1 & v4.0 server protocol state machine.
#[derive(Debug, Clone)]
pub struct ServerSession {
    pub phase: ServerPhase,
    pub protocol: ProtocolVersion,
    pub protocol_locked: bool,
    pub batch_mode: bool,
    pub ext_reply: bool,
    pub user_agent: Option<String>,
    pub authenticated: bool,
    pub auth_required: bool,
    /// Consecutive failed `AUTH` verifications.
    pub auth_failures: u32,
    pub single_station_default: Option<String>,
    pub slots: Vec<ServerStationSlot>,
    current_slot: Option<ServerStationSlot>,
    /// Max `STATION` slots per session (`0` = unlimited).
    max_slots: usize,
    /// Max v4 `AUTH` line length in bytes.
    max_auth_line_bytes: usize,
    has_station_cmd: bool,
    /// Set while the latest `STATION` was rejected (auth, visibility, limit or parse error): stream
    /// commands change no slot until the next accepted `STATION`.
    station_rejected: bool,
}

impl ServerSession {
    pub fn new(auth_required: bool) -> Self {
        Self {
            phase: ServerPhase::Handshaking,
            protocol: ProtocolVersion::V3_1,
            protocol_locked: false,
            batch_mode: false,
            ext_reply: false,
            user_agent: None,
            authenticated: !auth_required,
            auth_required,
            auth_failures: 0,
            single_station_default: None,
            slots: Vec::new(),
            current_slot: None,
            max_slots: 0,
            max_auth_line_bytes: crate::command::DEFAULT_MAX_AUTH_LINE_BYTES,
            has_station_cmd: false,
            station_rejected: false,
        }
    }

    /// Cap the number of `STATION` slots per session (`0` = unlimited).
    pub fn with_max_slots(mut self, max_slots: usize) -> Self {
        self.max_slots = max_slots;
        self
    }

    /// Set the maximum v4 `AUTH` line length in bytes (default 8192).
    pub fn with_max_auth_line_bytes(mut self, max_auth_line_bytes: usize) -> Self {
        self.max_auth_line_bytes = max_auth_line_bytes;
        self
    }

    /// Set the implicit station ID used if a v3 client enters single-station mode
    /// (`DATA`/`FETCH`/`TIME` directly without `STATION`).
    pub fn with_single_station(mut self, station_id: impl Into<String>) -> Self {
        self.single_station_default = Some(station_id.into());
        self
    }

    /// Mark authentication result after handling [`ServerAction::VerifyAuth`].
    pub fn set_authenticated(&mut self, ok: bool) -> ServerReply {
        self.authenticated = ok;
        if ok {
            ServerReply::Ok { extended: None }
        } else {
            ServerReply::Error {
                code: Some(V4ErrorCode::Auth),
                message: Some("invalid credentials".into()),
                extended: None,
            }
        }
    }

    /// [`Self::set_authenticated`] plus failure accounting. The `bool` asks the caller to close the
    /// session after sending the reply (`max_failures` `0` = never).
    pub fn record_auth_result(&mut self, ok: bool, max_failures: u32) -> (ServerReply, bool) {
        self.auth_failures = if ok {
            0
        } else {
            self.auth_failures.saturating_add(1)
        };
        let close = max_failures != 0 && self.auth_failures >= max_failures;
        (self.set_authenticated(ok), close)
    }

    /// Process one client command line and return the next [`ServerAction`].
    pub fn handle_command(&mut self, raw_line: &str) -> Vec<ServerAction> {
        let parse_proto = if self.protocol_locked {
            Some(self.protocol)
        } else {
            let trimmed = raw_line.trim_end_matches(['\r', '\n']).trim();
            let verb = trimmed
                .split_once(char::is_whitespace)
                .map_or(trimmed, |(v, _)| v);
            if verb.eq_ignore_ascii_case("HELLO") || verb.eq_ignore_ascii_case("SLPROTO") {
                None
            } else {
                Some(self.protocol)
            }
        };
        let cmd =
            match Command::parse_with_auth_limit(raw_line, parse_proto, self.max_auth_line_bytes) {
                Ok(c) => c,
                Err(e) => {
                    if self.phase == ServerPhase::Handshaking && line_is_station(raw_line) {
                        self.station_rejected = true;
                    }
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Arguments),
                        message: Some(e.to_string()),
                        extended: Some(e.to_string()),
                    })];
                }
            };

        if matches!(cmd, Command::Bye) {
            self.phase = ServerPhase::Closed;
            return vec![ServerAction::Close];
        }

        if let Command::Info { level, filter } = cmd {
            return vec![ServerAction::SendInfo { level, filter }];
        }

        if self.phase != ServerPhase::Handshaking {
            return vec![ServerAction::SendReply(ServerReply::Error {
                code: Some(V4ErrorCode::Unexpected),
                message: Some("only INFO and BYE are valid during streaming".into()),
                extended: None,
            })];
        }

        match cmd {
            Command::Hello => vec![ServerAction::SendHello],
            Command::SlProto { major, minor } => {
                if major == 4 {
                    self.protocol = ProtocolVersion::V4_0;
                    self.protocol_locked = true;
                    vec![self.ack_ok(Some(format!("SLPROTO {major}.{minor}")))]
                } else if major == 3 {
                    self.protocol = ProtocolVersion::V3_1;
                    self.protocol_locked = true;
                    vec![self.ack_ok(None)]
                } else {
                    vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unsupported),
                        message: Some(format!("unsupported SLPROTO {major}.{minor}")),
                        extended: None,
                    })]
                }
            }
            Command::Capabilities(flags) => {
                if flags.iter().any(|f| f.eq_ignore_ascii_case("EXTREPLY")) {
                    self.ext_reply = true;
                }
                vec![self.ack_ok(None)]
            }
            Command::UserAgent(ua) => {
                self.user_agent = Some(ua);
                vec![self.ack_ok(None)]
            }
            Command::Auth(creds) => vec![ServerAction::VerifyAuth(creds)],
            Command::Cat => {
                if !self.authenticated {
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                vec![ServerAction::SendCat]
            }
            Command::Batch => {
                self.batch_mode = true;
                vec![ServerAction::SendReply(ServerReply::Ok { extended: None })]
            }
            Command::Station(arg) => {
                if !self.authenticated {
                    self.station_rejected = true;
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                // Checked before flushing so a rejected STATION leaves the pending slot alone.
                if self.max_slots != 0
                    && self.slots.len() + usize::from(self.current_slot.is_some()) >= self.max_slots
                {
                    self.station_rejected = true;
                    return self.maybe_batch_err(
                        V4ErrorCode::Limit,
                        format!("too many STATION slots (max {})", self.max_slots),
                    );
                }
                self.has_station_cmd = true;
                self.station_rejected = false;
                self.flush_current_slot();
                let pat = arg.to_station_id();
                self.current_slot = Some(ServerStationSlot {
                    station_pattern: pat,
                    selectors: Vec::new(),
                    start_seq: None,
                    start_time: None,
                    end_time: None,
                    fetch_mode: false,
                });
                self.maybe_batch_ok()
            }
            Command::Select(opt_pat) => {
                if !self.authenticated {
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                if let Some(err) = self.station_rejected_error() {
                    return err;
                }
                let slot = self.ensure_current_slot();
                match opt_pat {
                    None => {
                        slot.selectors.clear();
                        self.maybe_batch_ok()
                    }
                    Some(raw) => {
                        let mut parsed = Vec::new();
                        for token in raw.split_ascii_whitespace() {
                            match StreamSelector::parse(token) {
                                Ok(sel) => parsed.push(sel),
                                Err(e) => {
                                    return self
                                        .maybe_batch_err(V4ErrorCode::Arguments, e.to_string());
                                }
                            }
                        }
                        slot.selectors.extend(parsed);
                        self.maybe_batch_ok()
                    }
                }
            }
            Command::Data {
                seq,
                start_time,
                end_time,
            } => {
                if !self.authenticated {
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                if let Some(err) = self.station_rejected_error() {
                    return err;
                }
                let single_station = !self.has_station_cmd && self.slots.is_empty();
                let slot = self.ensure_current_slot();
                slot.start_seq = seq.map(|s| match s {
                    DataSeq::Seq(n) => n,
                    DataSeq::All => SL_ALL_DATA_SEQUENCE,
                });
                slot.start_time = start_time;
                slot.end_time = end_time;
                slot.fetch_mode = false;
                if single_station && self.protocol == ProtocolVersion::V3_1 {
                    self.flush_current_slot();
                    self.phase = ServerPhase::Streaming;
                    vec![ServerAction::StartTransfer { fetch_only: false }]
                } else {
                    self.maybe_batch_ok()
                }
            }
            Command::Time {
                start_time,
                end_time,
            } => {
                if !self.authenticated {
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                if let Some(err) = self.station_rejected_error() {
                    return err;
                }
                let single_station = !self.has_station_cmd && self.slots.is_empty();
                let slot = self.ensure_current_slot();
                slot.start_seq = None;
                slot.start_time = Some(start_time);
                slot.end_time = end_time;
                slot.fetch_mode = false;
                if single_station && self.protocol == ProtocolVersion::V3_1 {
                    self.flush_current_slot();
                    self.phase = ServerPhase::Streaming;
                    vec![ServerAction::StartTransfer { fetch_only: false }]
                } else {
                    self.maybe_batch_ok()
                }
            }
            Command::Fetch { seq, start_time } => {
                if !self.authenticated {
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                if let Some(err) = self.station_rejected_error() {
                    return err;
                }
                let single_station = !self.has_station_cmd && self.slots.is_empty();
                let slot = self.ensure_current_slot();
                slot.start_seq = seq;
                slot.start_time = start_time;
                slot.end_time = None;
                slot.fetch_mode = true;
                if single_station && self.protocol == ProtocolVersion::V3_1 {
                    self.flush_current_slot();
                    self.phase = ServerPhase::Fetching;
                    vec![ServerAction::StartTransfer { fetch_only: true }]
                } else {
                    self.maybe_batch_ok()
                }
            }
            Command::End => {
                if !self.authenticated {
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                self.flush_current_slot();
                // Every STATION was rejected: finish at once as an empty fetch, or the
                // Streaming phase would idle on zero slots until the client times out.
                let empty_after_rejection = self.station_rejected && self.slots.is_empty();
                let fetch_only = empty_after_rejection
                    || (!self.slots.is_empty() && self.slots.iter().all(|s| s.fetch_mode));
                self.phase = if fetch_only {
                    ServerPhase::Fetching
                } else {
                    ServerPhase::Streaming
                };
                vec![ServerAction::StartTransfer { fetch_only }]
            }
            Command::EndFetch => {
                if !self.authenticated {
                    return vec![ServerAction::SendReply(ServerReply::Error {
                        code: Some(V4ErrorCode::Unauthorized),
                        message: Some("authentication required".into()),
                        extended: None,
                    })];
                }
                self.flush_current_slot();
                self.phase = ServerPhase::Fetching;
                vec![ServerAction::StartTransfer { fetch_only: true }]
            }
            Command::Bye | Command::Info { .. } => Vec::new(),
        }
    }

    /// Evaluate whether a packet for `station_id` + `SourceId` + `data_type` matches any
    /// configured subscription slot. Prior-match exclusion: the first slot whose station
    /// pattern matches claims the station, even when its selectors then reject the packet.
    pub fn matches_packet(&self, station_id: &str, sid: &SourceId, data_type: char) -> bool {
        self.slots
            .iter()
            .find(|slot| glob_match(station_id, &slot.station_pattern))
            .is_some_and(|slot| slot.matches(station_id, sid, data_type))
    }

    /// Record that the server rejected the latest `STATION` (e.g. out-of-scope station):
    /// `SELECT`/`DATA`/`TIME`/`FETCH` change no slot until the next accepted `STATION`.
    pub fn note_station_rejected(&mut self) {
        self.station_rejected = true;
    }

    /// Error for stream commands arriving after a rejected `STATION`, or `None` when none was.
    fn station_rejected_error(&self) -> Option<Vec<ServerAction>> {
        self.station_rejected.then(|| {
            self.maybe_batch_err(
                V4ErrorCode::Unexpected,
                "ignored: previous STATION was rejected".to_string(),
            )
        })
    }

    fn ensure_current_slot(&mut self) -> &mut ServerStationSlot {
        let pat = self
            .single_station_default
            .clone()
            .unwrap_or_else(|| "*".to_string());
        self.current_slot.get_or_insert_with(|| ServerStationSlot {
            station_pattern: pat,
            selectors: Vec::new(),
            start_seq: None,
            start_time: None,
            end_time: None,
            fetch_mode: false,
        })
    }

    fn flush_current_slot(&mut self) {
        if let Some(slot) = self.current_slot.take() {
            self.slots.push(slot);
        }
    }

    fn ack_ok(&self, ext: Option<String>) -> ServerAction {
        ServerAction::SendReply(ServerReply::Ok {
            extended: if self.ext_reply { ext } else { None },
        })
    }

    fn maybe_batch_ok(&self) -> Vec<ServerAction> {
        if self.batch_mode {
            Vec::new()
        } else {
            vec![self.ack_ok(None)]
        }
    }

    fn maybe_batch_err(&self, code: V4ErrorCode, msg: String) -> Vec<ServerAction> {
        if self.batch_mode {
            Vec::new()
        } else {
            vec![ServerAction::SendReply(ServerReply::Error {
                code: Some(code),
                message: Some(msg.clone()),
                extended: if self.ext_reply { Some(msg) } else { None },
            })]
        }
    }
}

/// Framed wire output produced by [`encode_packet_for_protocol`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedPacket {
    pub bytes: Vec<u8>,
}

/// Reusable cross-version packet encoder bridging miniSEED v2/v3 records to SeedLink v3.1 / v4.0.
#[derive(Debug, Default, Clone, Copy)]
pub struct CrossVersionEncoder;

impl CrossVersionEncoder {
    /// Encode a raw miniSEED v2 or v3 record for delivery over `proto` (`V3_1` or `V4_0`).
    ///
    /// - For `V4_0`: emits one `"SE"` frame preserving native miniSEED v2 (`'2'`) or v3 (`'3'`).
    /// - For `V3_1`:
    ///   - If the input is a 512-byte miniSEED v2 record, emits one 520-byte `"SL"` frame directly.
    ///   - If the input is miniSEED v3 (or non-512B v2), repacks to 512-byte miniSEED v2 via
    ///     `crust_mseed::repack_to_v2_records`; records that cannot be represented in v2 (e.g.
    ///     `SourceIdExceedsV2`) are cleanly skipped (returns `Ok(Vec::new())`).
    pub fn encode(
        proto: ProtocolVersion,
        seq: u64,
        station_id: &str,
        raw_mseed: &[u8],
    ) -> Result<Vec<EncodedPacket>, ProtoError> {
        encode_packet_for_protocol(proto, seq, station_id, raw_mseed)
    }
}

/// Encode a raw miniSEED v2 or v3 record into wire frames for `proto`.
pub fn encode_packet_for_protocol(
    proto: ProtocolVersion,
    seq: u64,
    station_id: &str,
    raw_mseed: &[u8],
) -> Result<Vec<EncodedPacket>, ProtoError> {
    let hdr = parse_header(raw_mseed)?;
    match proto {
        ProtocolVersion::V4_0 => {
            let frame =
                V4Frame::mseed_data(hdr.format_version, seq, station_id, raw_mseed.to_vec())?;
            Ok(vec![EncodedPacket {
                bytes: frame.encode()?,
            }])
        }
        ProtocolVersion::V3_1 => {
            if hdr.format_version == 2 && raw_mseed.len() == SL_RECORD_SIZE_V3 {
                let frame = V3Frame::Data {
                    seq: v3_wire_seq(seq),
                    payload: raw_mseed.to_vec(),
                };
                return Ok(vec![EncodedPacket {
                    bytes: frame.encode()?,
                }]);
            }

            let repacked = match repack_to_v2_records(raw_mseed, SL_RECORD_SIZE_V3) {
                Ok(recs) => recs,
                Err(crust_mseed::MseedError::SourceIdExceedsV2 { .. }) => {
                    return Ok(Vec::new());
                }
                Err(e) => return Err(ProtoError::Mseed(e)),
            };

            let mut out = Vec::with_capacity(repacked.len());
            let wire_seq = v3_wire_seq(seq);
            for rec in repacked {
                let frame = V3Frame::Data {
                    seq: wire_seq,
                    payload: rec,
                };
                out.push(EncodedPacket {
                    bytes: frame.encode()?,
                });
            }
            Ok(out)
        }
    }
}
