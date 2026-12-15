use thiserror::Error;

/// Errors returned by `crust-recordstream`.
#[derive(Debug, Error)]
pub enum RecordStreamError {
    #[error("invalid stream URI '{0}'")]
    InvalidUri(String),

    #[error("invalid WaveformEnvelope: {0}")]
    InvalidEnvelope(String),

    #[error("invalid state file: {0}")]
    InvalidStateFile(String),

    #[error("TLS configuration error: {0}")]
    TlsConfig(String),

    #[error("TLS handshake timed out after {0:?}")]
    TlsTimeout(std::time::Duration),

    #[error("SeedLink authentication failed: {0}")]
    AuthFailed(String),

    #[error("invalid configuration (not retrying): {0}")]
    InvalidConfig(String),

    #[error("SeedLink server accepted none of the configured stations: {0}")]
    NoStationsAccepted(String),

    #[error("SeedLink protocol error: {0}")]
    Protocol(#[from] crust_slink_proto::ProtoError),

    #[error("miniSEED error: {0}")]
    Mseed(#[from] crust_mseed::MseedError),

    #[error("IPC error: {0}")]
    Ipc(#[from] crust_ipc::IpcError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error(
        "INFO pending record buffer limit exceeded (max {max_records} records, {max_bytes} bytes)"
    )]
    BufferLimitExceeded {
        max_records: usize,
        max_bytes: usize,
    },
}
