//! Reusable, transport-transparent async waveform consumer (`shm://`, `slink://`, `slinks://`,
//! `auto`), canonical `TOPIC_WAVEFORM` [`WaveformEnvelope`] binary framing, and atomic `#V2` / legacy
//! [`StateFile`] persistence.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod backoff;
pub mod client;
pub mod envelope;
pub mod error;
pub mod statefile;
pub mod tls;
pub mod uri;

pub use backoff::{BackoffPolicy, BackoffState};
pub use client::{
    DEFAULT_MAX_BACKFILL_BUFFER_BYTES, DEFAULT_MAX_BACKFILL_BUFFER_RECORDS,
    DEFAULT_MAX_INFO_PENDING_BYTES, DEFAULT_MAX_INFO_PENDING_RECORDS, RecordStream,
    RecordStreamConfig, StreamOrigin, StreamRecord,
};
pub use envelope::{
    MseedFormatVersion, WAVEFORM_ENVELOPE_HEADER_LEN, WAVEFORM_ENVELOPE_MAGIC, WaveformEnvelope,
    WaveformEnvelopeRef,
};
pub use error::RecordStreamError;
pub use statefile::{StateEntry, StateFile, StateFileFormat, StateParseWarning};
pub use tls::{TlsClientOptions, build_rustls_client_config};
pub use uri::{ProtocolPreference, SeedLinkEndpoint, StreamEndpoint, parse_stream_uri};
