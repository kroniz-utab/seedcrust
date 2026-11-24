use std::fmt;
use std::str::FromStr;

use crust_mseed::SourceId;

use crate::error::ProtoError;
use crate::glob::glob_match;
use crate::utils::v3_to_v4_selector;

/// SeedLink wire protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProtocolVersion {
    V3_1,
    V4_0,
}

impl ProtocolVersion {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V3_1 => "3.1",
            Self::V4_0 => "4.0",
        }
    }
}

impl fmt::Display for ProtocolVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Parsed response to a `HELLO` command (2 CRLF-terminated lines).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelloResponse {
    pub software: String,
    pub organization: String,
    pub capabilities: Vec<String>,
}

impl HelloResponse {
    /// Parse the two response lines returned by `HELLO`.
    pub fn parse(line1: &str, line2: &str) -> Result<Self, ProtoError> {
        let l1 = line1.trim_end_matches(['\r', '\n']);
        let l2 = line2.trim_end_matches(['\r', '\n']);

        let (software_part, caps_part) = match l1.split_once("::") {
            Some((left, right)) => (left.trim_end(), Some(right.trim())),
            None => (l1.trim_end(), None),
        };

        if software_part.len() < 8 || !software_part[..8].eq_ignore_ascii_case("SEEDLINK") {
            return Err(ProtoError::InvalidReply(format!(
                "unrecognized HELLO server identification: '{software_part}'"
            )));
        }

        let capabilities = caps_part
            .map(|c| {
                c.split_ascii_whitespace()
                    .map(ToString::to_string)
                    .collect()
            })
            .unwrap_or_default();

        Ok(Self {
            software: software_part.to_string(),
            organization: l2.to_string(),
            capabilities,
        })
    }

    /// Format as two CRLF-terminated SeedLink `HELLO` response lines.
    pub fn to_wire(&self) -> String {
        if self.capabilities.is_empty() {
            format!("{}\r\n{}\r\n", self.software, self.organization)
        } else {
            format!(
                "{} :: {}\r\n{}\r\n",
                self.software,
                self.capabilities.join(" "),
                self.organization
            )
        }
    }

    /// Check if `capability` token appears verbatim in the advertised capability list.
    pub fn has_capability(&self, capability: &str) -> bool {
        self.capabilities.iter().any(|c| c == capability)
    }

    /// Whether the server advertised the v3 `CAP` capability flag.
    pub fn has_cap_flag(&self) -> bool {
        self.capabilities
            .iter()
            .any(|c| c == "CAP" || c.starts_with("CAP"))
    }

    /// Whether the server supports SeedLink v4.0 (`SLPROTO:4.<minor>`).
    pub fn supports_v4(&self) -> bool {
        self.recognized_versions().1
    }

    /// Whether the server supports SeedLink v3.x (`SLPROTO:3.<minor>` or fallback when
    /// no recognized v3/v4 `SLPROTO` token is advertised).
    pub fn supports_v3(&self) -> bool {
        let (v3, v4) = self.recognized_versions();
        v3 || !v4
    }

    fn recognized_versions(&self) -> (bool, bool) {
        let mut v3 = false;
        let mut v4 = false;
        for cap in &self.capabilities {
            if let Some(ver) = cap.strip_prefix("SLPROTO:") {
                let major = ver
                    .split('.')
                    .next()
                    .and_then(|m| m.parse::<u8>().ok())
                    .unwrap_or(0);
                match major {
                    3 => v3 = true,
                    4 => v4 = true,
                    _ => {}
                }
            }
        }
        (v3, v4)
    }
}

/// SeedLink `INFO` request levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InfoLevel {
    Id,
    Capabilities,
    Formats,
    Stations,
    Streams,
    Gaps,
    Connections,
    All,
}

impl InfoLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Id => "ID",
            Self::Capabilities => "CAPABILITIES",
            Self::Formats => "FORMATS",
            Self::Stations => "STATIONS",
            Self::Streams => "STREAMS",
            Self::Gaps => "GAPS",
            Self::Connections => "CONNECTIONS",
            Self::All => "ALL",
        }
    }
}

impl fmt::Display for InfoLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for InfoLevel {
    type Err = ProtoError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "ID" => Ok(Self::Id),
            "CAPABILITIES" | "CAP" => Ok(Self::Capabilities),
            "FORMATS" => Ok(Self::Formats),
            "STATIONS" => Ok(Self::Stations),
            "STREAMS" => Ok(Self::Streams),
            "GAPS" => Ok(Self::Gaps),
            "CONNECTIONS" => Ok(Self::Connections),
            "ALL" => Ok(Self::All),
            _ => Err(ProtoError::InvalidCommand(format!(
                "unknown INFO level '{s}'"
            ))),
        }
    }
}

/// SeedLink v4.0 authentication credentials (`AUTH USERPASS` or `AUTH JWT`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthCredentials {
    UserPass { username: String, password: String },
    Jwt(String),
}

impl AuthCredentials {
    /// Format the argument portion after `AUTH ` (without terminator).
    pub fn to_wire_arg(&self) -> Result<String, ProtoError> {
        match self {
            Self::UserPass { username, password } => {
                if username.is_empty()
                    || password.is_empty()
                    || username.chars().any(char::is_whitespace)
                    || password.chars().any(char::is_whitespace)
                {
                    return Err(ProtoError::AuthFailed(
                        "USERPASS username/password must be non-empty without whitespace".into(),
                    ));
                }
                Ok(format!("USERPASS {username} {password}"))
            }
            Self::Jwt(token) => {
                if token.is_empty() || token.chars().any(char::is_whitespace) {
                    return Err(ProtoError::AuthFailed(
                        "JWT token must be non-empty without whitespace".into(),
                    ));
                }
                Ok(format!("JWT {token}"))
            }
        }
    }

    /// Parse the argument portion following `AUTH `.
    pub fn parse_wire_args(args: &str) -> Result<Self, ProtoError> {
        let mut parts = args.split_ascii_whitespace();
        let Some(scheme) = parts.next() else {
            return Err(ProtoError::InvalidCommand("AUTH missing scheme".into()));
        };
        if scheme.eq_ignore_ascii_case("USERPASS") {
            let Some(user) = parts.next() else {
                return Err(ProtoError::InvalidCommand(
                    "AUTH USERPASS missing username".into(),
                ));
            };
            let Some(pass) = parts.next() else {
                return Err(ProtoError::InvalidCommand(
                    "AUTH USERPASS missing password".into(),
                ));
            };
            if parts.next().is_some() {
                return Err(ProtoError::InvalidCommand(
                    "AUTH USERPASS has unexpected trailing arguments".into(),
                ));
            }
            Ok(Self::UserPass {
                username: user.to_string(),
                password: pass.to_string(),
            })
        } else if scheme.eq_ignore_ascii_case("JWT") {
            let Some(token) = parts.next() else {
                return Err(ProtoError::InvalidCommand("AUTH JWT missing token".into()));
            };
            if parts.next().is_some() {
                return Err(ProtoError::InvalidCommand(
                    "AUTH JWT has unexpected trailing arguments".into(),
                ));
            }
            Ok(Self::Jwt(token.to_string()))
        } else {
            Err(ProtoError::InvalidCommand(format!(
                "unsupported AUTH scheme '{scheme}'"
            )))
        }
    }
}

/// FDSN SeedLink v4.0 standardized error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum V4ErrorCode {
    Unsupported,
    Unexpected,
    Unauthorized,
    Limit,
    Arguments,
    Auth,
    Internal,
}

impl V4ErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unsupported => "UNSUPPORTED",
            Self::Unexpected => "UNEXPECTED",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::Limit => "LIMIT",
            Self::Arguments => "ARGUMENTS",
            Self::Auth => "AUTH",
            Self::Internal => "INTERNAL",
        }
    }
}

impl fmt::Display for V4ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for V4ErrorCode {
    type Err = ProtoError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "UNSUPPORTED" => Ok(Self::Unsupported),
            "UNEXPECTED" => Ok(Self::Unexpected),
            "UNAUTHORIZED" => Ok(Self::Unauthorized),
            "LIMIT" => Ok(Self::Limit),
            "ARGUMENTS" => Ok(Self::Arguments),
            "AUTH" => Ok(Self::Auth),
            "INTERNAL" => Ok(Self::Internal),
            _ => Err(ProtoError::InvalidReply(format!(
                "unknown v4 error code '{s}'"
            ))),
        }
    }
}

/// Server acknowledgement line (`OK` or `ERROR`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerReply {
    Ok {
        extended: Option<String>,
    },
    Error {
        code: Option<V4ErrorCode>,
        message: Option<String>,
        extended: Option<String>,
    },
}

impl ServerReply {
    /// Parse a CRLF-terminated server reply line (which may contain an embedded `\r` for v3
    /// extended replies).
    pub fn parse(line: &str) -> Result<Self, ProtoError> {
        let trimmed = line
            .strip_suffix("\r\n")
            .unwrap_or_else(|| line.trim_end_matches(['\r', '\n']));

        if let Some((status, ext)) = trimmed.split_once('\r') {
            return match status {
                "OK" => Ok(Self::Ok {
                    extended: Some(ext.to_string()),
                }),
                "ERROR" => Ok(Self::Error {
                    code: None,
                    message: None,
                    extended: Some(ext.to_string()),
                }),
                _ => Err(ProtoError::InvalidReply(format!(
                    "unexpected extended status '{status}'"
                ))),
            };
        }

        if trimmed == "OK" {
            return Ok(Self::Ok { extended: None });
        }

        if trimmed == "ERROR" {
            return Ok(Self::Error {
                code: None,
                message: None,
                extended: None,
            });
        }

        if let Some(rest) = trimmed.strip_prefix("ERROR ") {
            let rest = rest.trim();
            if rest.is_empty() {
                return Ok(Self::Error {
                    code: None,
                    message: None,
                    extended: None,
                });
            }
            let (first, tail) = match rest.split_once(' ') {
                Some((f, t)) => (f, Some(t.trim().to_string())),
                None => (rest, None),
            };
            if let Ok(code) = V4ErrorCode::from_str(first) {
                return Ok(Self::Error {
                    code: Some(code),
                    message: tail.filter(|s| !s.is_empty()),
                    extended: None,
                });
            }
            return Ok(Self::Error {
                code: None,
                message: Some(rest.to_string()),
                extended: None,
            });
        }

        Err(ProtoError::InvalidReply(format!(
            "unrecognized server reply: '{trimmed}'"
        )))
    }

    pub fn is_ok(&self) -> bool {
        matches!(self, Self::Ok { .. })
    }

    /// Format as a SeedLink v3.1 reply line (CRLF-terminated, supporting `\r<ext>`).
    pub fn to_wire_v3(&self) -> String {
        match self {
            Self::Ok {
                extended: Some(ext),
            } => format!("OK\r{ext}\r\n"),
            Self::Ok { extended: None } => "OK\r\n".to_string(),
            Self::Error {
                extended: Some(ext),
                ..
            } => format!("ERROR\r{ext}\r\n"),
            Self::Error {
                message: Some(msg), ..
            } => format!("ERROR\r{msg}\r\n"),
            Self::Error { .. } => "ERROR\r\n".to_string(),
        }
    }

    /// Format as an FDSN SeedLink v4.0 reply line (`OK\r\n` or `ERROR <CODE>[ <msg>]\r\n`).
    pub fn to_wire_v4(&self) -> String {
        match self {
            Self::Ok { .. } => "OK\r\n".to_string(),
            Self::Error {
                code,
                message,
                extended,
            } => {
                let code_str = code.unwrap_or(V4ErrorCode::Internal).as_str();
                match message.as_deref().or(extended.as_deref()) {
                    Some(msg) if !msg.is_empty() => format!("ERROR {code_str} {msg}\r\n"),
                    _ => format!("ERROR {code_str}\r\n"),
                }
            }
        }
    }
}

/// Parsed SeedLink v3.1 / v4.0 stream selector (`[!][pattern][.type][:filter]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSelector {
    pub raw: String,
    pub negated: bool,
    pub location: String,
    pub band: String,
    pub source: String,
    pub subsource: String,
    pub data_type: Option<String>,
    pub filter: Option<String>,
}

impl StreamSelector {
    /// Parse either a v3 selector (`[!][LL]CCC[.T]`) or v4 selector (`[!][LL_]B_S_SS[.T][:filter]`).
    pub fn parse(raw: &str) -> Result<Self, ProtoError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ProtoError::InvalidSelector("empty selector".into()));
        }

        let (base_with_bang, filter) = match trimmed.split_once(':') {
            Some((left, right)) => {
                if right.is_empty() {
                    return Err(ProtoError::InvalidSelector(format!(
                        "empty filter in selector '{trimmed}'"
                    )));
                }
                (left, Some(right.to_string()))
            }
            None => (trimmed, None),
        };

        // Filter-only v4 selector (e.g. `:decim` or `!:decim`)
        if base_with_bang.is_empty() || base_with_bang == "!" {
            if filter.is_none() {
                return Err(ProtoError::InvalidSelector(format!(
                    "selector '{trimmed}' has no stream pattern"
                )));
            }
            return Ok(Self {
                raw: trimmed.to_string(),
                negated: base_with_bang == "!",
                location: "*".to_string(),
                band: "*".to_string(),
                source: "*".to_string(),
                subsource: "*".to_string(),
                data_type: None,
                filter,
            });
        }

        // Convert v3 form if it contains no '_' (and is not just a bare wildcard like `*`)
        let normalized = if !base_with_bang.contains('_') {
            let check = base_with_bang.strip_prefix('!').unwrap_or(base_with_bang);
            let check_pat = check.split('.').next().unwrap_or("");
            if check_pat == "*" || check_pat == "*.*" {
                base_with_bang.to_string()
            } else if let Ok(v4) = v3_to_v4_selector(base_with_bang) {
                v4
            } else {
                base_with_bang.to_string()
            }
        } else {
            base_with_bang.to_string()
        };

        let (negated, rest) = match normalized.strip_prefix('!') {
            Some(r) => (true, r),
            None => (false, normalized.as_str()),
        };

        let (pat, data_type) = match rest.split_once('.') {
            Some((p, dt)) => {
                if dt.is_empty() {
                    return Err(ProtoError::InvalidSelector(format!(
                        "empty type suffix in selector '{trimmed}'"
                    )));
                }
                (p, Some(dt.to_string()))
            }
            None => (rest, None),
        };

        if pat == "*" {
            return Ok(Self {
                raw: trimmed.to_string(),
                negated,
                location: "*".to_string(),
                band: "*".to_string(),
                source: "*".to_string(),
                subsource: "*".to_string(),
                data_type,
                filter,
            });
        }

        let parts: Vec<&str> = pat.split('_').collect();
        match parts.as_slice() {
            [loc, b, s, ss] => Ok(Self {
                raw: trimmed.to_string(),
                negated,
                location: (*loc).to_string(),
                band: (*b).to_string(),
                source: (*s).to_string(),
                subsource: (*ss).to_string(),
                data_type,
                filter,
            }),
            [b, s, ss] => Ok(Self {
                raw: trimmed.to_string(),
                negated,
                location: "*".to_string(),
                band: (*b).to_string(),
                source: (*s).to_string(),
                subsource: (*ss).to_string(),
                data_type,
                filter,
            }),
            _ => Err(ProtoError::InvalidSelector(format!(
                "invalid stream selector '{trimmed}'"
            ))),
        }
    }

    /// Whether the underlying stream/type pattern matches `sid` and `data_type` (ignoring `negated`).
    pub fn pattern_matches(&self, sid: &SourceId, data_type: char) -> bool {
        if let Some(dt) = &self.data_type {
            let mut buf = [0u8; 4];
            let dt_str = data_type.encode_utf8(&mut buf);
            if !glob_match(dt_str, dt) {
                return false;
            }
        }

        glob_match(sid.location(), &self.location)
            && glob_match(sid.band(), &self.band)
            && glob_match(sid.source(), &self.source)
            && glob_match(sid.subsource(), &self.subsource)
    }
}

/// Evaluate a slice of SeedLink selectors against a [`SourceId`] and record data type (`'D'`, `'E'`, etc.).
///
/// Empty selector list accepts everything. Positive selectors form a union; negated selectors (`!`)
/// exclude matches. If only negated selectors are supplied, anything not excluded is accepted.
pub fn selectors_match(selectors: &[StreamSelector], sid: &SourceId, data_type: char) -> bool {
    if selectors.is_empty() {
        return true;
    }

    let mut has_positive = false;
    let mut positive_matched = false;

    for sel in selectors {
        if sel.negated {
            if sel.pattern_matches(sid, data_type) {
                return false;
            }
        } else {
            has_positive = true;
            if sel.pattern_matches(sid, data_type) {
                positive_matched = true;
            }
        }
    }

    !has_positive || positive_matched
}
