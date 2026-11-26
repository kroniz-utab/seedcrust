use std::path::PathBuf;

use crust_ipc::parse_shm_uri;
use crust_slink_proto::AuthCredentials;

use crate::error::RecordStreamError;
use crate::tls::TlsClientOptions;

/// SeedLink protocol negotiation preference.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProtocolPreference {
    /// Negotiate v4.0 if advertised by server `HELLO`, falling back to v3.1.
    #[default]
    Auto,
    /// Require FDSN SeedLink v4.0.
    PinV4,
    /// Force SeedLink v3.1.
    PinV3,
}

/// Remote or local SeedLink TCP/TLS endpoint configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedLinkEndpoint {
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub auth: Option<AuthCredentials>,
    pub protocol: ProtocolPreference,
    pub tls_options: TlsClientOptions,
}

impl SeedLinkEndpoint {
    pub fn plaintext(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            tls: false,
            auth: None,
            protocol: ProtocolPreference::Auto,
            tls_options: TlsClientOptions::default(),
        }
    }

    pub fn tls(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            tls: true,
            auth: None,
            protocol: ProtocolPreference::Auto,
            tls_options: TlsClientOptions::default(),
        }
    }

    pub fn socket_addr_str(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// Transport source configuration for [`RecordStream`](crate::RecordStream).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEndpoint {
    /// Local zero-copy shared memory ringbuffer (`shm://<path>`), with optional SeedLink backfill
    /// endpoint triggered automatically when `ReadOutcome::OverrunGap` occurs.
    Shm {
        path: PathBuf,
        backfill: Option<Box<SeedLinkEndpoint>>,
    },
    /// Direct SeedLink TCP (`slink://`) or TLS (`slinks://`) endpoint.
    SeedLink(SeedLinkEndpoint),
    /// Prefer local `shm://` when present; otherwise connect transparently to `remote`
    /// (`slink://` or `slinks://`), enabling processing-only nodes without local `seedcrust`.
    Auto {
        shm_path: PathBuf,
        remote: SeedLinkEndpoint,
    },
}

/// Parse `shm://<path>`, `slink://host[:port]`, or `slinks://host[:port]` URI.
pub fn parse_stream_uri(uri: &str) -> Result<StreamEndpoint, RecordStreamError> {
    if uri.starts_with("shm://") {
        let path = parse_shm_uri(uri)?;
        return Ok(StreamEndpoint::Shm {
            path,
            backfill: None,
        });
    }
    if let Some(rest) = uri.strip_prefix("slink://") {
        let (host, port) = parse_host_port(rest, 18000, uri)?;
        return Ok(StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext(
            host, port,
        )));
    }
    if let Some(rest) = uri.strip_prefix("slinks://") {
        let (host, port) = parse_host_port(rest, 18500, uri)?;
        return Ok(StreamEndpoint::SeedLink(SeedLinkEndpoint::tls(host, port)));
    }

    Err(RecordStreamError::InvalidUri(uri.to_string()))
}

fn parse_host_port(
    authority: &str,
    default_port: u16,
    full_uri: &str,
) -> Result<(String, u16), RecordStreamError> {
    let authority = authority.trim_end_matches('/');
    if authority.is_empty() {
        return Err(RecordStreamError::InvalidUri(full_uri.to_string()));
    }

    if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((host, tail)) = bracketed.split_once(']') else {
            return Err(RecordStreamError::InvalidUri(full_uri.to_string()));
        };
        if host.is_empty() {
            return Err(RecordStreamError::InvalidUri(full_uri.to_string()));
        }
        if tail.is_empty() {
            return Ok((host.to_string(), default_port));
        }
        let Some(port_str) = tail.strip_prefix(':') else {
            return Err(RecordStreamError::InvalidUri(full_uri.to_string()));
        };
        let port = port_str
            .parse::<u16>()
            .map_err(|_| RecordStreamError::InvalidUri(full_uri.to_string()))?;
        return Ok((host.to_string(), port));
    }

    // Bare IPv6 address (multiple colons without brackets)
    if authority.matches(':').count() > 1 {
        return Ok((authority.to_string(), default_port));
    }

    if let Some((host, port_str)) = authority.rsplit_once(':') {
        let host_out = if host.is_empty() { "localhost" } else { host };
        let port = if port_str.is_empty() {
            default_port
        } else {
            port_str
                .parse::<u16>()
                .map_err(|_| RecordStreamError::InvalidUri(full_uri.to_string()))?
        };
        Ok((host_out.to_string(), port))
    } else {
        Ok((authority.to_string(), default_port))
    }
}
