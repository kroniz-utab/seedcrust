use std::str::FromStr;

use crate::error::ProtoError;
use crate::types::{AuthCredentials, InfoLevel, ProtocolVersion};
use crate::utils::{
    format_v3_seq, parse_v3_seq, parse_v4_seq, to_comma_datetime, to_iso_datetime,
    v3_to_v4_selector,
};

/// Maximum SeedLink v4 command line length in bytes including terminator.
pub const V4_MAX_COMMAND_LEN: usize = 255;

/// Default maximum length of an `AUTH` line (verb, arguments and whitespace, excluding
/// CR/LF terminators) in SeedLink v4.
pub const DEFAULT_MAX_AUTH_LINE_BYTES: usize = 8192;

/// Minimum configurable `AUTH` line limit: the ordinary 255-byte command cap.
pub const MIN_MAX_AUTH_LINE_BYTES: usize = V4_MAX_COMMAND_LEN;

/// Maximum configurable `AUTH` line limit.
pub const MAX_MAX_AUTH_LINE_BYTES: usize = 65_536;

/// Sequence specifier for `DATA`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataSeq {
    Seq(u64),
    All,
}

/// Station argument for `STATION`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StationArg {
    /// SeedLink v3 syntax: `STATION <sta> [<net>]`
    V3 {
        station: String,
        network: Option<String>,
    },
    /// FDSN SeedLink v4 syntax: `STATION <pattern>` (e.g. `IU_ANMO`, `XX_*`, `*`)
    V4Pattern(String),
}

impl StationArg {
    /// Construct from canonical `NET_STA` (or wildcard pattern) for the target protocol.
    pub fn from_station_id(station_id: &str, proto: ProtocolVersion) -> Result<Self, ProtoError> {
        if station_id.is_empty() || station_id.chars().any(char::is_whitespace) {
            return Err(ProtoError::InvalidStationId(format!(
                "invalid station id '{station_id}'"
            )));
        }
        match proto {
            ProtocolVersion::V3_1 => match station_id.split_once('_') {
                Some((net, sta)) => Ok(Self::V3 {
                    station: sta.to_string(),
                    network: if net.is_empty() {
                        None
                    } else {
                        Some(net.to_string())
                    },
                }),
                None => Ok(Self::V3 {
                    station: station_id.to_string(),
                    network: None,
                }),
            },
            ProtocolVersion::V4_0 => Ok(Self::V4Pattern(station_id.to_string())),
        }
    }

    /// Normalize to canonical `NET_STA` (or wildcard pattern).
    pub fn to_station_id(&self) -> String {
        match self {
            Self::V3 {
                station,
                network: Some(net),
            } if !net.is_empty() => format!("{net}_{station}"),
            Self::V3 { station, .. } => station.clone(),
            Self::V4Pattern(pat) => pat.clone(),
        }
    }
}

/// SeedLink v3.1 & v4.0 ASCII handshake/control command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Hello,
    SlProto {
        major: u8,
        minor: u8,
    },
    Capabilities(Vec<String>),
    UserAgent(String),
    Auth(AuthCredentials),
    Cat,
    Station(StationArg),
    Select(Option<String>),
    Data {
        seq: Option<DataSeq>,
        start_time: Option<String>,
        end_time: Option<String>,
    },
    Time {
        start_time: String,
        end_time: Option<String>,
    },
    Fetch {
        seq: Option<u64>,
        start_time: Option<String>,
    },
    Batch,
    End,
    EndFetch,
    Info {
        level: InfoLevel,
        filter: Option<String>,
    },
    Bye,
}

impl Command {
    /// Parse a single SeedLink command line (with or without trailing `\r\n`, `\r`, `\n`).
    ///
    /// Enforces the 255-byte line length limit (line includes terminator) for every protocol
    /// version and every command, except `AUTH` in an explicit v4 session, which may be up to
    /// [`DEFAULT_MAX_AUTH_LINE_BYTES`]. When `proto` is `Some(ProtocolVersion::V4_0)`, enforces
    /// v4-only command legality; when `Some(V3_1)`, enforces v3-only command legality.
    pub fn parse(raw_line: &str, proto: Option<ProtocolVersion>) -> Result<Self, ProtoError> {
        Self::parse_with_auth_limit(raw_line, proto, DEFAULT_MAX_AUTH_LINE_BYTES)
    }

    /// [`Self::parse`] with a configurable `AUTH` line limit for explicit v4 sessions.
    ///
    /// Every other command, and every command before v4 negotiation or in v3, keeps the
    /// 255-byte limit. `AUTH` counts raw payload bytes (verb, arguments and whitespace),
    /// excluding only CR/LF terminators.
    pub fn parse_with_auth_limit(
        raw_line: &str,
        proto: Option<ProtocolVersion>,
        max_auth_line_bytes: usize,
    ) -> Result<Self, ProtoError> {
        // v3 lines are capped too (a v3 client cannot send more than the v4 limit either).
        let payload = raw_line.trim_end_matches(['\r', '\n']);
        // v4 AUTH counts payload bytes (verb, arguments, whitespace), excluding terminators.
        let is_v4_auth = proto == Some(ProtocolVersion::V4_0) && first_token_is_auth(payload);
        let (limit, len) = if is_v4_auth {
            (max_auth_line_bytes, payload.len())
        } else {
            (V4_MAX_COMMAND_LEN, raw_line.len())
        };
        if len > limit {
            return Err(ProtoError::CommandTooLong { len, max: limit });
        }

        let line = raw_line.trim_end_matches(['\r', '\n']);
        let line = line.trim();
        if line.is_empty() {
            return Err(ProtoError::InvalidCommand("empty command".into()));
        }

        let (verb_raw, rest) = match line.split_once(char::is_whitespace) {
            Some((v, r)) => (v, r.trim()),
            None => (line, ""),
        };
        let verb = verb_raw.to_ascii_uppercase();

        if let Some(p) = proto {
            let allowed = match p {
                ProtocolVersion::V3_1 => matches!(
                    verb.as_str(),
                    "HELLO"
                        | "CAT"
                        | "BYE"
                        | "STATION"
                        | "SELECT"
                        | "DATA"
                        | "FETCH"
                        | "TIME"
                        | "END"
                        | "INFO"
                        | "CAPABILITIES"
                        | "BATCH"
                ),
                ProtocolVersion::V4_0 => matches!(
                    verb.as_str(),
                    "HELLO"
                        | "SLPROTO"
                        | "AUTH"
                        | "USERAGENT"
                        | "STATION"
                        | "SELECT"
                        | "DATA"
                        | "END"
                        | "ENDFETCH"
                        | "INFO"
                        | "BYE"
                ),
            };
            if !allowed {
                return Err(ProtoError::InvalidCommand(format!(
                    "command '{verb}' is not valid in SeedLink {p}"
                )));
            }
        }

        match verb.as_str() {
            "HELLO" => {
                if !rest.is_empty() {
                    return Err(ProtoError::InvalidCommand(
                        "HELLO takes no arguments".into(),
                    ));
                }
                Ok(Self::Hello)
            }
            "SLPROTO" => {
                let (maj_s, min_s) = rest.split_once('.').ok_or_else(|| {
                    ProtoError::InvalidCommand(format!("invalid SLPROTO version '{rest}'"))
                })?;
                let major = maj_s.parse::<u8>().map_err(|_| {
                    ProtoError::InvalidCommand(format!("invalid SLPROTO major '{maj_s}'"))
                })?;
                let minor = min_s.parse::<u8>().map_err(|_| {
                    ProtoError::InvalidCommand(format!("invalid SLPROTO minor '{min_s}'"))
                })?;
                Ok(Self::SlProto { major, minor })
            }
            "CAPABILITIES" => {
                if rest.is_empty() {
                    return Err(ProtoError::InvalidCommand(
                        "CAPABILITIES requires at least one flag".into(),
                    ));
                }
                Ok(Self::Capabilities(
                    rest.split_ascii_whitespace()
                        .map(ToString::to_string)
                        .collect(),
                ))
            }
            "USERAGENT" => {
                if rest.is_empty() {
                    return Err(ProtoError::InvalidCommand(
                        "USERAGENT requires an argument".into(),
                    ));
                }
                Ok(Self::UserAgent(rest.to_string()))
            }
            "AUTH" => Ok(Self::Auth(AuthCredentials::parse_wire_args(rest)?)),
            "CAT" => {
                if !rest.is_empty() {
                    return Err(ProtoError::InvalidCommand("CAT takes no arguments".into()));
                }
                Ok(Self::Cat)
            }
            "STATION" => {
                let parts: Vec<&str> = rest.split_ascii_whitespace().collect();
                match (proto, parts.as_slice()) {
                    (Some(ProtocolVersion::V4_0), [pat]) => {
                        Ok(Self::Station(StationArg::V4Pattern((*pat).to_string())))
                    }
                    (Some(ProtocolVersion::V4_0), _) => Err(ProtoError::InvalidCommand(format!(
                        "v4 STATION expects 1 pattern argument, got '{rest}'"
                    ))),
                    (_, [sta]) => {
                        if proto.is_none() && sta.contains('_') {
                            Ok(Self::Station(StationArg::V4Pattern((*sta).to_string())))
                        } else {
                            Ok(Self::Station(StationArg::V3 {
                                station: (*sta).to_string(),
                                network: None,
                            }))
                        }
                    }
                    (_, [sta, net]) => Ok(Self::Station(StationArg::V3 {
                        station: (*sta).to_string(),
                        network: Some((*net).to_string()),
                    })),
                    _ => Err(ProtoError::InvalidCommand(format!(
                        "invalid STATION arguments '{rest}'"
                    ))),
                }
            }
            "SELECT" => {
                if rest.is_empty() {
                    Ok(Self::Select(None))
                } else if rest.split_ascii_whitespace().count() > 1
                    && proto == Some(ProtocolVersion::V3_1)
                {
                    Err(ProtoError::InvalidCommand(format!(
                        "v3 SELECT expects at most 1 pattern, got '{rest}'"
                    )))
                } else {
                    Ok(Self::Select(Some(rest.to_string())))
                }
            }
            "DATA" => parse_data_args(rest, proto),
            "TIME" => {
                let parts: Vec<&str> = rest.split_ascii_whitespace().collect();
                match parts.as_slice() {
                    [start] => Ok(Self::Time {
                        start_time: (*start).to_string(),
                        end_time: None,
                    }),
                    [start, end] => Ok(Self::Time {
                        start_time: (*start).to_string(),
                        end_time: Some((*end).to_string()),
                    }),
                    _ => Err(ProtoError::InvalidCommand(format!(
                        "invalid TIME arguments '{rest}'"
                    ))),
                }
            }
            "FETCH" => {
                let parts: Vec<&str> = rest.split_ascii_whitespace().collect();
                match parts.as_slice() {
                    [] => Ok(Self::Fetch {
                        seq: None,
                        start_time: None,
                    }),
                    [seq_s] => {
                        let seq = u64::from(parse_v3_seq(seq_s.as_bytes())?);
                        Ok(Self::Fetch {
                            seq: Some(seq),
                            start_time: None,
                        })
                    }
                    [seq_s, start] => {
                        let seq = u64::from(parse_v3_seq(seq_s.as_bytes())?);
                        Ok(Self::Fetch {
                            seq: Some(seq),
                            start_time: Some((*start).to_string()),
                        })
                    }
                    _ => Err(ProtoError::InvalidCommand(format!(
                        "invalid FETCH arguments '{rest}'"
                    ))),
                }
            }
            "BATCH" => {
                if !rest.is_empty() {
                    return Err(ProtoError::InvalidCommand(
                        "BATCH takes no arguments".into(),
                    ));
                }
                Ok(Self::Batch)
            }
            "END" => {
                if !rest.is_empty() {
                    return Err(ProtoError::InvalidCommand("END takes no arguments".into()));
                }
                Ok(Self::End)
            }
            "ENDFETCH" => {
                if !rest.is_empty() {
                    return Err(ProtoError::InvalidCommand(
                        "ENDFETCH takes no arguments".into(),
                    ));
                }
                Ok(Self::EndFetch)
            }
            "INFO" => {
                let mut parts = rest.splitn(2, char::is_whitespace);
                let Some(level_s) = parts.next().filter(|s| !s.is_empty()) else {
                    return Err(ProtoError::InvalidCommand("INFO missing level".into()));
                };
                let level = InfoLevel::from_str(level_s)?;
                let filter = parts
                    .next()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                Ok(Self::Info { level, filter })
            }
            "BYE" => {
                if !rest.is_empty() {
                    return Err(ProtoError::InvalidCommand("BYE takes no arguments".into()));
                }
                Ok(Self::Bye)
            }
            _ => Err(ProtoError::InvalidCommand(format!(
                "unknown command '{verb}'"
            ))),
        }
    }

    /// Format this command for transmission on the wire (including `\r\n` terminator).
    pub fn to_wire(&self, proto: ProtocolVersion) -> Result<String, ProtoError> {
        let line = match (proto, self) {
            (_, Self::Hello) => "HELLO\r\n".to_string(),
            (ProtocolVersion::V4_0, Self::SlProto { major, minor }) => {
                format!("SLPROTO {major}.{minor}\r\n")
            }
            (ProtocolVersion::V3_1, Self::SlProto { .. }) => {
                return Err(ProtoError::InvalidCommand(
                    "SLPROTO is not valid in SeedLink v3.1".into(),
                ));
            }
            (ProtocolVersion::V3_1, Self::Capabilities(flags)) => {
                if flags.is_empty() {
                    return Err(ProtoError::InvalidCommand(
                        "CAPABILITIES requires at least one flag".into(),
                    ));
                }
                format!("CAPABILITIES {}\r\n", flags.join(" "))
            }
            (ProtocolVersion::V4_0, Self::Capabilities(_)) => {
                return Err(ProtoError::InvalidCommand(
                    "CAPABILITIES is not valid in SeedLink v4.0".into(),
                ));
            }
            (ProtocolVersion::V4_0, Self::UserAgent(ua)) => format!("USERAGENT {ua}\r\n"),
            (ProtocolVersion::V3_1, Self::UserAgent(_)) => {
                return Err(ProtoError::InvalidCommand(
                    "USERAGENT is not valid in SeedLink v3.1".into(),
                ));
            }
            (ProtocolVersion::V4_0, Self::Auth(creds)) => {
                format!("AUTH {}\r\n", creds.to_wire_arg()?)
            }
            (ProtocolVersion::V3_1, Self::Auth(_)) => {
                return Err(ProtoError::InvalidCommand(
                    "AUTH is not valid in SeedLink v3.1".into(),
                ));
            }
            (ProtocolVersion::V3_1, Self::Cat) => "CAT\r\n".to_string(),
            (ProtocolVersion::V4_0, Self::Cat) => {
                return Err(ProtoError::InvalidCommand(
                    "CAT is not valid in SeedLink v4.0".into(),
                ));
            }
            (ProtocolVersion::V3_1, Self::Station(arg)) => match arg {
                StationArg::V3 {
                    station,
                    network: Some(net),
                } if !net.is_empty() => format!("STATION {station} {net}\r\n"),
                StationArg::V3 { station, .. } => format!("STATION {station}\r\n"),
                StationArg::V4Pattern(pat) => match pat.split_once('_') {
                    Some((net, sta)) if !net.is_empty() => format!("STATION {sta} {net}\r\n"),
                    _ => format!("STATION {pat}\r\n"),
                },
            },
            (ProtocolVersion::V4_0, Self::Station(arg)) => {
                format!("STATION {}\r\n", arg.to_station_id())
            }
            (ProtocolVersion::V3_1, Self::Select(None))
            | (ProtocolVersion::V4_0, Self::Select(None)) => "SELECT\r\n".to_string(),
            (ProtocolVersion::V3_1, Self::Select(Some(pat))) => format!("SELECT {pat}\r\n"),
            (ProtocolVersion::V4_0, Self::Select(Some(pat))) => {
                let mut converted = Vec::new();
                for token in pat.split_ascii_whitespace() {
                    let v4 = if !token.contains('_')
                        && !token.starts_with(':')
                        && token != "*"
                        && !token.starts_with("*.")
                    {
                        v3_to_v4_selector(token).unwrap_or_else(|_| token.to_string())
                    } else {
                        token.to_string()
                    };
                    converted.push(v4);
                }
                format!("SELECT {}\r\n", converted.join(" "))
            }
            (
                ProtocolVersion::V3_1,
                Self::Data {
                    seq,
                    start_time,
                    end_time: _,
                },
            ) => match (seq, start_time) {
                (None, None) => "DATA\r\n".to_string(),
                (Some(DataSeq::All), None) => "DATA 000000\r\n".to_string(),
                (Some(DataSeq::Seq(n)), None) => {
                    let hex = format_v3_seq(*n);
                    let hex_str = std::str::from_utf8(&hex).unwrap_or("000000");
                    format!("DATA {hex_str}\r\n")
                }
                (Some(DataSeq::Seq(n)), Some(t)) => {
                    let hex = format_v3_seq(*n);
                    let hex_str = std::str::from_utf8(&hex).unwrap_or("000000");
                    let comma_t = to_comma_datetime(t)?;
                    format!("DATA {hex_str} {comma_t}\r\n")
                }
                (Some(DataSeq::All) | None, Some(t)) => {
                    let comma_t = to_comma_datetime(t)?;
                    format!("DATA 000000 {comma_t}\r\n")
                }
            },
            (
                ProtocolVersion::V4_0,
                Self::Data {
                    seq,
                    start_time,
                    end_time,
                },
            ) => match (seq, start_time, end_time) {
                (None, None, None) => "DATA\r\n".to_string(),
                (Some(DataSeq::All), None, None) => "DATA ALL\r\n".to_string(),
                (Some(DataSeq::Seq(n)), None, None) => format!("DATA {n}\r\n"),
                (seq_opt, Some(start), None) => {
                    let s = match seq_opt {
                        Some(DataSeq::Seq(n)) => n.to_string(),
                        Some(DataSeq::All) | None => "ALL".to_string(),
                    };
                    let iso_start = to_iso_datetime(start)?;
                    format!("DATA {s} {iso_start}\r\n")
                }
                (seq_opt, Some(start), Some(end)) => {
                    let s = match seq_opt {
                        Some(DataSeq::Seq(n)) => n.to_string(),
                        Some(DataSeq::All) | None => "ALL".to_string(),
                    };
                    let iso_start = to_iso_datetime(start)?;
                    let iso_end = to_iso_datetime(end)?;
                    format!("DATA {s} {iso_start} {iso_end}\r\n")
                }
                (_, None, Some(_)) => {
                    return Err(ProtoError::InvalidCommand(
                        "v4 DATA cannot specify end_time without start_time".into(),
                    ));
                }
            },
            (
                ProtocolVersion::V3_1,
                Self::Time {
                    start_time,
                    end_time,
                },
            ) => {
                let s = to_comma_datetime(start_time)?;
                match end_time {
                    Some(end) => format!("TIME {s} {}\r\n", to_comma_datetime(end)?),
                    None => format!("TIME {s}\r\n"),
                }
            }
            (ProtocolVersion::V4_0, Self::Time { .. }) => {
                return Err(ProtoError::InvalidCommand(
                    "TIME is not valid in SeedLink v4.0 (use DATA ALL <start> [end])".into(),
                ));
            }
            (ProtocolVersion::V3_1, Self::Fetch { seq, start_time }) => match (seq, start_time) {
                (None, None) => "FETCH\r\n".to_string(),
                (Some(n), None) => {
                    let hex = format_v3_seq(*n);
                    let hex_str = std::str::from_utf8(&hex).unwrap_or("000000");
                    format!("FETCH {hex_str}\r\n")
                }
                (Some(n), Some(t)) => {
                    let hex = format_v3_seq(*n);
                    let hex_str = std::str::from_utf8(&hex).unwrap_or("000000");
                    let comma_t = to_comma_datetime(t)?;
                    format!("FETCH {hex_str} {comma_t}\r\n")
                }
                (None, Some(t)) => {
                    let comma_t = to_comma_datetime(t)?;
                    format!("FETCH 000000 {comma_t}\r\n")
                }
            },
            (ProtocolVersion::V4_0, Self::Fetch { .. }) => {
                return Err(ProtoError::InvalidCommand(
                    "FETCH is not valid in SeedLink v4.0 (use ENDFETCH)".into(),
                ));
            }
            (ProtocolVersion::V3_1, Self::Batch) => "BATCH\r\n".to_string(),
            (ProtocolVersion::V4_0, Self::Batch) => {
                return Err(ProtoError::InvalidCommand(
                    "BATCH is not valid in SeedLink v4.0".into(),
                ));
            }
            (_, Self::End) => "END\r\n".to_string(),
            (ProtocolVersion::V4_0, Self::EndFetch) => "ENDFETCH\r\n".to_string(),
            (ProtocolVersion::V3_1, Self::EndFetch) => {
                return Err(ProtoError::InvalidCommand(
                    "ENDFETCH is not valid in SeedLink v3.1".into(),
                ));
            }
            (_, Self::Info { level, filter }) => match filter {
                Some(f) if proto == ProtocolVersion::V4_0 => {
                    format!("INFO {level} {f}\r\n")
                }
                _ => format!("INFO {level}\r\n"),
            },
            (_, Self::Bye) => "BYE\r\n".to_string(),
        };

        if proto == ProtocolVersion::V4_0 {
            let (len, max) = if matches!(self, Self::Auth(_)) {
                (
                    line.trim_end_matches(['\r', '\n']).len(),
                    DEFAULT_MAX_AUTH_LINE_BYTES,
                )
            } else {
                (line.len(), V4_MAX_COMMAND_LEN)
            };
            if len > max {
                return Err(ProtoError::CommandTooLong { len, max });
            }
        }
        Ok(line)
    }
}

/// Whether the first whitespace-separated token is `AUTH` (case-insensitively).
fn first_token_is_auth(payload: &str) -> bool {
    let trimmed = payload.trim_start();
    let verb = trimmed
        .split_once(char::is_whitespace)
        .map_or(trimmed, |(v, _)| v);
    verb.eq_ignore_ascii_case("AUTH")
}

fn parse_data_args(rest: &str, proto: Option<ProtocolVersion>) -> Result<Command, ProtoError> {
    if rest.is_empty() {
        return Ok(Command::Data {
            seq: None,
            start_time: None,
            end_time: None,
        });
    }

    let parts: Vec<&str> = rest.split_ascii_whitespace().collect();
    let seq = if parts[0].eq_ignore_ascii_case("ALL") {
        if proto == Some(ProtocolVersion::V3_1) {
            return Err(ProtoError::InvalidCommand(
                "DATA ALL is not valid in SeedLink v3.1".into(),
            ));
        }
        DataSeq::All
    } else if proto == Some(ProtocolVersion::V3_1) {
        DataSeq::Seq(u64::from(parse_v3_seq(parts[0].as_bytes())?))
    } else if proto == Some(ProtocolVersion::V4_0) {
        DataSeq::Seq(parse_v4_seq(parts[0])?)
    } else if parts[0].len() == 6
        && parts[0]
            .bytes()
            .any(|b| matches!(b, b'A'..=b'F' | b'a'..=b'f'))
    {
        DataSeq::Seq(u64::from(parse_v3_seq(parts[0].as_bytes())?))
    } else {
        DataSeq::Seq(parse_v4_seq(parts[0])?)
    };

    match parts.as_slice() {
        [_] => Ok(Command::Data {
            seq: Some(seq),
            start_time: None,
            end_time: None,
        }),
        [_, start] => Ok(Command::Data {
            seq: Some(seq),
            start_time: Some((*start).to_string()),
            end_time: None,
        }),
        [_, start, end] => {
            if proto == Some(ProtocolVersion::V3_1) {
                return Err(ProtoError::InvalidCommand(
                    "v3 DATA does not accept an end time".into(),
                ));
            }
            Ok(Command::Data {
                seq: Some(seq),
                start_time: Some((*start).to_string()),
                end_time: Some((*end).to_string()),
            })
        }
        _ => Err(ProtoError::InvalidCommand(format!(
            "too many DATA arguments in '{rest}'"
        ))),
    }
}

/// Extract the next complete command line (terminated by `\r\n`, `\r`, or `\n`) from `buf`,
/// returning `(line_without_terminator, terminator, total_bytes_consumed)`.
///
/// Note: if `buf` ends with a bare `\r`, callers receiving over a stream that might split `\r\n`
/// across reads may want to check if more bytes are immediately arriving; once complete, a bare
/// `\r` is valid in SeedLink v4.
pub fn try_read_command_line(buf: &[u8]) -> Option<(&[u8], &[u8], usize)> {
    for (idx, &b) in buf.iter().enumerate() {
        if b == b'\r' {
            if idx + 1 < buf.len() && buf[idx + 1] == b'\n' {
                return Some((&buf[..idx], &buf[idx..idx + 2], idx + 2));
            }
            return Some((&buf[..idx], &buf[idx..idx + 1], idx + 1));
        } else if b == b'\n' {
            return Some((&buf[..idx], &buf[idx..idx + 1], idx + 1));
        }
    }
    None
}
