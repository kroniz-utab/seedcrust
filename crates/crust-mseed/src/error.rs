use thiserror::Error;

/// Typed errors returned by `crust-mseed` parsing, validation, and encoding operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MseedError {
    /// Input does not begin with a valid miniSEED v2 or v3 header.
    #[error("input is not a valid miniSEED record")]
    NotMiniSeed,

    /// Input buffer is shorter than required by the record or header length.
    #[error("truncated miniSEED buffer: expected at least {expected} bytes, got {actual}")]
    Truncated { expected: usize, actual: usize },

    /// Record length is outside allowed bounds.
    #[error("record length {0} is out of allowed range")]
    OutOfRangeRecordLength(usize),

    /// Record length is invalid (e.g., not a power of two for miniSEED v2).
    #[error("invalid record length {0}")]
    InvalidRecordLength(usize),

    /// miniSEED v3 CRC-32C checksum mismatch.
    #[error("CRC-32C mismatch: header 0x{expected:08x}, calculated 0x{actual:08x}")]
    InvalidCrc { expected: u32, actual: u32 },

    /// Malformed miniSEED header or blockette chain.
    #[error("invalid miniSEED header: {0}")]
    InvalidHeader(String),

    /// Malformed or non-JSON extra headers in a miniSEED v3 record.
    #[error("invalid miniSEED v3 extra headers: {0}")]
    InvalidExtraHeaders(String),

    /// Invalid FDSN Source Identifier string or component.
    #[error("invalid SourceId: {0}")]
    InvalidSourceId(String),

    /// FDSN Source Identifier exceeds legacy miniSEED v2 fixed-width field limits.
    #[error("SourceId field '{field}' ({value:?}) cannot fit miniSEED v2 limit ({max_len})")]
    SourceIdExceedsV2 {
        field: &'static str,
        value: String,
        max_len: usize,
    },

    /// Invalid timestamp, calendar field, or ISO-8601/SEED time string.
    #[error("invalid time: {0}")]
    InvalidTime(String),

    /// Error reading or parsing an IERS/NTP leap-second file.
    #[error("invalid leap-second table: {0}")]
    LeapSecondParse(String),

    /// Unsupported or unknown miniSEED data encoding code.
    #[error("unsupported data encoding code {0}")]
    UnsupportedEncoding(u8),

    /// Invalid Steim-1 or Steim-2 compression nibble/dnib or frame layout.
    #[error("invalid Steim compression data: {0}")]
    InvalidSteimCompression(String),

    /// Sample type does not match the requested encoding.
    #[error(
        "sample type '{actual}' is incompatible with encoding {encoding} (expected '{expected}')"
    )]
    SampleTypeMismatch {
        encoding: u8,
        expected: char,
        actual: char,
    },

    /// Sample rate is invalid or cannot be represented in miniSEED v2 factor/multiplier form.
    #[error("invalid or unrepresentable sample rate: {0}")]
    InvalidSampleRate(String),

    /// Destination buffer or record size is too small for headers or payload.
    #[error("buffer too small: need {needed} bytes, have {available}")]
    BufferTooSmall { needed: usize, available: usize },

    /// Sample count exceeds format limits (e.g., `u16::MAX` for miniSEED v2).
    #[error("sample count {0} exceeds format limit")]
    SampleCountOverflow(usize),
}
