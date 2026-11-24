use std::fmt;

use crust_ipc::{FLAG_NONE, Frame, TOPIC_WAVEFORM};
use crust_mseed::{SourceId, parse_header};

use crate::error::RecordStreamError;

/// 4-byte binary magic prefix for canonical `TOPIC_WAVEFORM` [`WaveformEnvelope`] payloads.
pub const WAVEFORM_ENVELOPE_MAGIC: [u8; 4] = *b"CWAV";

/// Fixed binary header size in bytes:
/// `[4B magic][1B mseed_ver][1B flags][2B sid_len LE][8B sequence LE][4B record_len LE]`.
pub const WAVEFORM_ENVELOPE_HEADER_LEN: usize = 20;

const ENVELOPE_FLAGS_NONE: u8 = 0;

/// miniSEED record format version carried inside a [`WaveformEnvelope`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MseedFormatVersion {
    V2 = 2,
    V3 = 3,
}

impl MseedFormatVersion {
    pub fn from_u8(v: u8) -> Result<Self, RecordStreamError> {
        match v {
            2 => Ok(Self::V2),
            3 => Ok(Self::V3),
            other => Err(RecordStreamError::InvalidEnvelope(format!(
                "unsupported miniSEED format version {other}"
            ))),
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

impl fmt::Display for MseedFormatVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V2 => f.write_str("v2"),
            Self::V3 => f.write_str("v3"),
        }
    }
}

/// Canonical binary payload framing for `crust_ipc::TOPIC_WAVEFORM` over `shm://`
/// (shared by `seedcrust` writer and `crust-recordstream` consumers).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaveformEnvelope {
    pub source_id: SourceId,
    pub sequence: u64,
    pub format_version: MseedFormatVersion,
    pub record: Vec<u8>,
}

/// Zero-copy borrowed view of a decoded [`WaveformEnvelope`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaveformEnvelopeRef<'a> {
    pub source_id: SourceId,
    pub sequence: u64,
    pub format_version: MseedFormatVersion,
    pub record: &'a [u8],
}

impl WaveformEnvelope {
    /// Construct a [`WaveformEnvelope`] by inspecting `raw_record` headers via `crust-mseed`.
    pub fn from_mseed_record(
        sequence: u64,
        raw_record: Vec<u8>,
    ) -> Result<Self, RecordStreamError> {
        let hdr = parse_header(&raw_record)?;
        let format_version = MseedFormatVersion::from_u8(hdr.format_version)?;
        Ok(Self {
            source_id: hdr.source_id,
            sequence,
            format_version,
            record: raw_record,
        })
    }

    /// Encode into a freshly allocated binary payload buffer.
    pub fn encode(&self) -> Result<Vec<u8>, RecordStreamError> {
        let sid_str = self.source_id.as_urn();
        let mut buf =
            Vec::with_capacity(WAVEFORM_ENVELOPE_HEADER_LEN + sid_str.len() + self.record.len());
        self.encode_into(&mut buf)?;
        Ok(buf)
    }

    /// Encode into an existing `buf` (clearing it first for allocation-free reuse).
    pub fn encode_into(&self, buf: &mut Vec<u8>) -> Result<(), RecordStreamError> {
        let sid_str = self.source_id.as_urn();
        let sid_bytes = sid_str.as_bytes();
        let sid_len = u16::try_from(sid_bytes.len())
            .map_err(|_| RecordStreamError::InvalidEnvelope("SourceId URN overflows u16".into()))?;
        let rec_len = u32::try_from(self.record.len()).map_err(|_| {
            RecordStreamError::InvalidEnvelope("miniSEED record length overflows u32".into())
        })?;

        buf.clear();
        buf.reserve(WAVEFORM_ENVELOPE_HEADER_LEN + sid_bytes.len() + self.record.len());
        buf.extend_from_slice(&WAVEFORM_ENVELOPE_MAGIC);
        buf.push(self.format_version.as_u8());
        buf.push(ENVELOPE_FLAGS_NONE);
        buf.extend_from_slice(&sid_len.to_le_bytes());
        buf.extend_from_slice(&self.sequence.to_le_bytes());
        buf.extend_from_slice(&rec_len.to_le_bytes());
        buf.extend_from_slice(sid_bytes);
        buf.extend_from_slice(&self.record);
        Ok(())
    }

    /// Wrap as a [`crust_ipc::Frame`] on [`TOPIC_WAVEFORM`].
    pub fn to_ipc_frame(&self) -> Result<Frame, RecordStreamError> {
        Ok(Frame {
            topic_id: TOPIC_WAVEFORM,
            flags: FLAG_NONE,
            payload: self.encode()?,
        })
    }

    /// Decode an owned [`WaveformEnvelope`] from raw `TOPIC_WAVEFORM` frame payload bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecordStreamError> {
        let view = Self::decode_ref(bytes)?;
        Ok(Self {
            source_id: view.source_id,
            sequence: view.sequence,
            format_version: view.format_version,
            record: view.record.to_vec(),
        })
    }

    /// Decode a zero-copy [`WaveformEnvelopeRef`] from raw `TOPIC_WAVEFORM` frame payload bytes.
    pub fn decode_ref(bytes: &[u8]) -> Result<WaveformEnvelopeRef<'_>, RecordStreamError> {
        if bytes.len() < WAVEFORM_ENVELOPE_HEADER_LEN {
            return Err(RecordStreamError::InvalidEnvelope(format!(
                "payload length {} < header size {WAVEFORM_ENVELOPE_HEADER_LEN}",
                bytes.len()
            )));
        }
        if bytes[0..4] != WAVEFORM_ENVELOPE_MAGIC {
            return Err(RecordStreamError::InvalidEnvelope(format!(
                "invalid envelope magic {:?}",
                &bytes[0..4]
            )));
        }
        let format_version = MseedFormatVersion::from_u8(bytes[4])?;
        let sid_len = usize::from(u16::from_le_bytes([bytes[6], bytes[7]]));
        let sequence = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        let rec_len = u32::from_le_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]) as usize;

        let sid_start = WAVEFORM_ENVELOPE_HEADER_LEN;
        let sid_end = sid_start
            .checked_add(sid_len)
            .ok_or_else(|| RecordStreamError::InvalidEnvelope("SourceId length overflow".into()))?;
        let rec_end = sid_end
            .checked_add(rec_len)
            .ok_or_else(|| RecordStreamError::InvalidEnvelope("record length overflow".into()))?;

        if bytes.len() < rec_end {
            return Err(RecordStreamError::InvalidEnvelope(format!(
                "truncated envelope: expected {rec_end} bytes, got {}",
                bytes.len()
            )));
        }

        let sid_str = std::str::from_utf8(&bytes[sid_start..sid_end]).map_err(|_| {
            RecordStreamError::InvalidEnvelope("non-UTF-8 SourceId in envelope".into())
        })?;
        let source_id = SourceId::parse(sid_str)?;
        let record = &bytes[sid_end..rec_end];

        Ok(WaveformEnvelopeRef {
            source_id,
            sequence,
            format_version,
            record,
        })
    }

    /// Decode a [`WaveformEnvelope`] from a [`crust_ipc::Frame`], verifying `TOPIC_WAVEFORM`.
    pub fn from_ipc_frame(frame: &Frame) -> Result<Self, RecordStreamError> {
        if frame.topic_id != TOPIC_WAVEFORM {
            return Err(RecordStreamError::InvalidEnvelope(format!(
                "expected TOPIC_WAVEFORM ({TOPIC_WAVEFORM}), got topic {}",
                frame.topic_id
            )));
        }
        Self::decode(&frame.payload)
    }
}
