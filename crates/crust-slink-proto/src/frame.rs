use crust_mseed::{Encoding, detect_record_len, parse_header};

use crate::error::ProtoError;
use crate::utils::{
    SL_ALL_DATA_SEQUENCE, SL_UNSET_SEQUENCE, format_v3_seq, parse_v3_seq, v3_wire_seq,
};

/// SeedLink v3 header size (`"SL"` + 6 hex digits or `"SLINFO  "` / `"SLINFO *"`).
pub const SL_HEAD_SIZE_V3: usize = 8;
/// Standard SeedLink v3 miniSEED v2 record size.
pub const SL_RECORD_SIZE_V3: usize = 512;
/// Standard SeedLink v3 fixed frame size (`8 + 512`).
pub const SL_FRAME_SIZE_V3: usize = 520;
/// SeedLink v4 header size (`"SE"` + format + subformat + u32 len + u64 seq + u8 sid_len).
pub const SL_HEAD_SIZE_V4: usize = 17;
/// Maximum SeedLink v4 payload length accepted on decode (16 MiB).
pub const SL_MAX_PAYLOAD_LEN_V4: usize = 16 * 1024 * 1024;

pub const PAYLOAD_FMT_MSEED2: u8 = b'2';
pub const PAYLOAD_FMT_MSEED3: u8 = b'3';
pub const PAYLOAD_FMT_JSON: u8 = b'J';
pub const PAYLOAD_FMT_EVENT: u8 = b'E';
pub const PAYLOAD_FMT_TIMING: u8 = b'T';
pub const PAYLOAD_FMT_OPAQUE: u8 = b'O';

pub const PAYLOAD_SUB_DATA: u8 = b'D';
pub const PAYLOAD_SUB_JSON_INFO: u8 = b'I';
pub const PAYLOAD_SUB_JSON_ERROR: u8 = b'E';

const SIGNATURE_V3: &[u8; 2] = b"SL";
const SIGNATURE_V4: &[u8; 2] = b"SE";
const INFO_SIGNATURE_V3: &[u8; 6] = b"SLINFO";

/// Maximum XML bytes carried in one 512-byte pseudo-miniSEED2 `SLINFO` packet (`512 - 56`).
const V3_INFO_CHUNK_MAX: usize = SL_RECORD_SIZE_V3 - 56;

/// SeedLink v3.1 wire frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum V3Frame {
    /// `"SL" + <6 uppercase hex digits> + <miniSEED v2 record (normally 512 bytes)>`.
    Data { seq: u32, payload: Vec<u8> },
    /// `"SLINFO " + ('*' if continued else ' ') + <pseudo-miniSEED2 XML payload>`.
    Info { continued: bool, payload: Vec<u8> },
    /// 3-byte `"END"` sentinel terminating `FETCH` or `CAT` streams.
    End,
}

impl V3Frame {
    /// Encode into wire bytes.
    pub fn encode(&self) -> Result<Vec<u8>, ProtoError> {
        match self {
            Self::End => Ok(b"END".to_vec()),
            Self::Data { seq, payload } => {
                if payload.len() < 48 {
                    return Err(ProtoError::InvalidFrame(format!(
                        "v3 data payload too short ({} bytes)",
                        payload.len()
                    )));
                }
                let mut out = Vec::with_capacity(SL_HEAD_SIZE_V3 + payload.len());
                out.extend_from_slice(SIGNATURE_V3);
                out.extend_from_slice(&format_v3_seq(u64::from(*seq)));
                out.extend_from_slice(payload);
                Ok(out)
            }
            Self::Info { continued, payload } => {
                if payload.len() < 48 {
                    return Err(ProtoError::InvalidFrame(format!(
                        "v3 SLINFO payload too short ({} bytes)",
                        payload.len()
                    )));
                }
                let mut out = Vec::with_capacity(SL_HEAD_SIZE_V3 + payload.len());
                out.extend_from_slice(INFO_SIGNATURE_V3);
                out.push(b' ');
                out.push(if *continued { b'*' } else { b' ' });
                out.extend_from_slice(payload);
                Ok(out)
            }
        }
    }

    /// Try to decode one complete v3 frame from `buf`.
    ///
    /// Returns `Ok(None)` when more bytes are needed; `Err(...)` on malformed framing.
    pub fn try_decode(buf: &[u8]) -> Result<Option<(Self, usize)>, ProtoError> {
        if buf.len() >= 3 && &buf[..3] == b"END" {
            return Ok(Some((Self::End, 3)));
        }

        if buf.len() < SL_HEAD_SIZE_V3 {
            return Ok(None);
        }

        if &buf[..6] == INFO_SIGNATURE_V3 {
            let cont_byte = buf[7];
            if cont_byte != b' ' && cont_byte != b'*' {
                return Err(ProtoError::InvalidFrame(format!(
                    "invalid SLINFO continuation flag byte 0x{cont_byte:02x}"
                )));
            }
            let continued = cont_byte == b'*';
            let payload_slice = &buf[SL_HEAD_SIZE_V3..];
            let Some(reclen) = detect_v3_payload_len(payload_slice)? else {
                return Ok(None);
            };
            if payload_slice.len() < reclen {
                return Ok(None);
            }
            return Ok(Some((
                Self::Info {
                    continued,
                    payload: payload_slice[..reclen].to_vec(),
                },
                SL_HEAD_SIZE_V3 + reclen,
            )));
        }

        if &buf[..2] == SIGNATURE_V3 {
            let seq = parse_v3_seq(&buf[2..8])?;
            let payload_slice = &buf[SL_HEAD_SIZE_V3..];
            let Some(reclen) = detect_v3_payload_len(payload_slice)? else {
                return Ok(None);
            };
            if payload_slice.len() < reclen {
                return Ok(None);
            }
            return Ok(Some((
                Self::Data {
                    seq,
                    payload: payload_slice[..reclen].to_vec(),
                },
                SL_HEAD_SIZE_V3 + reclen,
            )));
        }

        Err(ProtoError::InvalidFrame(format!(
            "unexpected SeedLink v3 signature {:?}",
            &buf[..2]
        )))
    }
}

fn detect_v3_payload_len(payload: &[u8]) -> Result<Option<usize>, ProtoError> {
    /// Maximum prefix scan (64 KiB) before rejecting an unrecoverable corrupt v3 payload.
    const MAX_V3_RESYNC_SCAN: usize = 65_536;

    if payload.len() < 64 {
        return Ok(None);
    }
    match detect_record_len(payload) {
        Ok((_ver, reclen)) => Ok(Some(reclen)),
        Err(crust_mseed::MseedError::Truncated { .. }) => Ok(None),
        Err(e)
            if matches!(
                e,
                crust_mseed::MseedError::NotMiniSeed | crust_mseed::MseedError::InvalidHeader(_)
            ) =>
        {
            // Scan at 64-byte boundaries for a subsequent SL/SLINFO/END/miniSEED boundary
            // for records lacking B1000 or corrupt payloads (mirrors libslink detect()).
            let mut offset = 64usize;
            while offset <= MAX_V3_RESYNC_SCAN && offset + 3 <= payload.len() {
                let candidate = &payload[offset..];
                if offset >= SL_RECORD_SIZE_V3 && candidate == b"END" {
                    return Ok(Some(offset));
                }
                if candidate.len() >= SL_HEAD_SIZE_V3 + 48 {
                    if &candidate[..2] == SIGNATURE_V3 && parse_v3_seq(&candidate[2..8]).is_ok() {
                        return Ok(Some(offset));
                    }
                    if &candidate[..6] == INFO_SIGNATURE_V3 && matches!(candidate[7], b' ' | b'*') {
                        return Ok(Some(offset));
                    }
                }
                if candidate.len() >= 48 && detect_record_len(candidate).is_ok() {
                    return Ok(Some(offset));
                }
                offset += 64;
            }
            if payload.len() > MAX_V3_RESYNC_SCAN {
                return Err(ProtoError::Mseed(e));
            }
            Ok(None)
        }
        Err(e) => Err(ProtoError::Mseed(e)),
    }
}

/// Build a 512-byte pseudo-miniSEED v2 record carrying an XML chunk (bytes `56..512`).
pub fn build_v3_info_record(xml_chunk: &[u8]) -> Result<Vec<u8>, ProtoError> {
    if xml_chunk.len() > V3_INFO_CHUNK_MAX {
        return Err(ProtoError::InvalidFrame(format!(
            "v3 INFO XML chunk {} exceeds {} bytes",
            xml_chunk.len(),
            V3_INFO_CHUNK_MAX
        )));
    }
    let mut rec = vec![0u8; SL_RECORD_SIZE_V3];
    // FSDH (big-endian, matching SeisComP/libslink convention)
    rec[0..6].copy_from_slice(b"000001");
    rec[6] = b'D';
    rec[7] = b' ';
    rec[8..13].copy_from_slice(b"INFO ");
    rec[13..15].copy_from_slice(b"  ");
    rec[15..18].copy_from_slice(b"INF");
    rec[18..20].copy_from_slice(b"SL");
    // 2024 day 1 00:00:00.0000 (big endian)
    rec[20..22].copy_from_slice(&2024u16.to_be_bytes());
    rec[22..24].copy_from_slice(&1u16.to_be_bytes());
    rec[24] = 0;
    rec[25] = 0;
    rec[26] = 0;
    rec[27] = 0;
    rec[28..30].copy_from_slice(&0u16.to_be_bytes());
    rec[30..32].copy_from_slice(&(xml_chunk.len() as u16).to_be_bytes());
    rec[32..34].copy_from_slice(&1i16.to_be_bytes());
    rec[34..36].copy_from_slice(&1i16.to_be_bytes());
    rec[39] = 1; // 1 blockette (B1000)
    rec[44..46].copy_from_slice(&56u16.to_be_bytes()); // data_offset
    rec[46..48].copy_from_slice(&48u16.to_be_bytes()); // first blockette offset
    // B1000 at offset 48
    rec[48..50].copy_from_slice(&1000u16.to_be_bytes());
    rec[50..52].copy_from_slice(&0u16.to_be_bytes());
    rec[52] = Encoding::Text.as_u8();
    rec[53] = 1; // big-endian
    rec[54] = 9; // 2^9 = 512
    rec[55] = 0;
    rec[56..56 + xml_chunk.len()].copy_from_slice(xml_chunk);
    Ok(rec)
}

/// Chunk an XML `INFO` payload into one or more 520-byte `SLINFO` v3 frames.
pub fn chunk_v3_info_xml(xml: &[u8]) -> Result<Vec<V3Frame>, ProtoError> {
    if xml.is_empty() {
        return Ok(vec![V3Frame::Info {
            continued: false,
            payload: build_v3_info_record(b"")?,
        }]);
    }
    let chunks: Vec<&[u8]> = xml.chunks(V3_INFO_CHUNK_MAX).collect();
    let last_idx = chunks.len() - 1;
    let mut frames = Vec::with_capacity(chunks.len());
    for (idx, chunk) in chunks.into_iter().enumerate() {
        frames.push(V3Frame::Info {
            continued: idx < last_idx,
            payload: build_v3_info_record(chunk)?,
        });
    }
    Ok(frames)
}

/// Extract XML bytes from a 512-byte pseudo-miniSEED2 `SLINFO` payload.
pub fn extract_v3_info_xml(payload: &[u8]) -> Result<&[u8], ProtoError> {
    if payload.len() < 56 {
        return Err(ProtoError::InvalidFrame(
            "SLINFO payload shorter than 56 bytes".into(),
        ));
    }
    if let Ok(hdr) = parse_header(payload)
        && hdr.sample_count > 0
        && hdr.data_offset + usize::try_from(hdr.sample_count).unwrap_or(usize::MAX)
            <= payload.len()
    {
        let end = hdr.data_offset + hdr.sample_count as usize;
        return Ok(&payload[hdr.data_offset..end]);
    }
    // Fallback for pseudo-records with numsamples == 0 (e.g. libslink slmock):
    let raw = &payload[56..];
    let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
    Ok(&raw[..end])
}

/// FDSN SeedLink v4.0 wire frame (`"SE"` 17-byte LE header + StationID + payload, or 3-byte `"END"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum V4Frame {
    Packet {
        format: u8,
        subformat: u8,
        seq: u64,
        station_id: String,
        payload: Vec<u8>,
    },
    /// 3-byte `"END"` sentinel terminating an `ENDFETCH` transfer.
    End,
}

impl V4Frame {
    /// Construct a JSON INFO response frame (`'J'`, `'I'`).
    pub fn json_info(seq: u64, json_bytes: Vec<u8>) -> Self {
        Self::Packet {
            format: PAYLOAD_FMT_JSON,
            subformat: PAYLOAD_SUB_JSON_INFO,
            seq,
            station_id: String::new(),
            payload: json_bytes,
        }
    }

    /// Construct a JSON ERROR frame (`'J'`, `'E'`).
    pub fn json_error(seq: u64, station_id: impl Into<String>, json_bytes: Vec<u8>) -> Self {
        Self::Packet {
            format: PAYLOAD_FMT_JSON,
            subformat: PAYLOAD_SUB_JSON_ERROR,
            seq,
            station_id: station_id.into(),
            payload: json_bytes,
        }
    }

    /// Construct a miniSEED v2 or v3 data frame (`'2'`/`'D'` or `'3'`/`'D'`).
    pub fn mseed_data(
        mseed_version: u8,
        seq: u64,
        station_id: impl Into<String>,
        payload: Vec<u8>,
    ) -> Result<Self, ProtoError> {
        let format = match mseed_version {
            2 => PAYLOAD_FMT_MSEED2,
            3 => PAYLOAD_FMT_MSEED3,
            other => {
                return Err(ProtoError::InvalidFrame(format!(
                    "unsupported miniSEED version {other} in v4 frame"
                )));
            }
        };
        Ok(Self::Packet {
            format,
            subformat: PAYLOAD_SUB_DATA,
            seq,
            station_id: station_id.into(),
            payload,
        })
    }

    /// Encode this frame into SeedLink v4 wire bytes.
    pub fn encode(&self) -> Result<Vec<u8>, ProtoError> {
        match self {
            Self::End => Ok(b"END".to_vec()),
            Self::Packet {
                format,
                subformat,
                seq,
                station_id,
                payload,
            } => {
                let sid_bytes = station_id.as_bytes();
                let sid_len = u8::try_from(sid_bytes.len()).map_err(|_| {
                    ProtoError::InvalidStationId(format!(
                        "station_id '{station_id}' exceeds 255 bytes"
                    ))
                })?;
                let payload_len = u32::try_from(payload.len())
                    .map_err(|_| ProtoError::InvalidFrame("payload length overflows u32".into()))?;
                let mut out = Vec::with_capacity(SL_HEAD_SIZE_V4 + sid_bytes.len() + payload.len());
                out.extend_from_slice(SIGNATURE_V4);
                out.push(*format);
                out.push(*subformat);
                out.extend_from_slice(&payload_len.to_le_bytes());
                out.extend_from_slice(&seq.to_le_bytes());
                out.push(sid_len);
                out.extend_from_slice(sid_bytes);
                out.extend_from_slice(payload);
                Ok(out)
            }
        }
    }

    /// Try to decode one complete v4 frame from `buf`.
    ///
    /// Returns `Ok(None)` when more bytes are needed; `Err(...)` on malformed headers or
    /// reserved sequence sentinel collision.
    pub fn try_decode(buf: &[u8]) -> Result<Option<(Self, usize)>, ProtoError> {
        if buf.len() >= 3 && &buf[..3] == b"END" {
            return Ok(Some((Self::End, 3)));
        }
        if buf.len() < SL_HEAD_SIZE_V4 {
            return Ok(None);
        }
        if &buf[..2] != SIGNATURE_V4 {
            return Err(ProtoError::InvalidFrame(format!(
                "unexpected SeedLink v4 signature {:?}",
                &buf[..2]
            )));
        }

        let format = buf[2];
        let subformat = buf[3];
        let payload_len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
        let seq = u64::from_le_bytes([
            buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
        ]);
        let sid_len = usize::from(buf[16]);

        if payload_len > SL_MAX_PAYLOAD_LEN_V4 {
            return Err(ProtoError::InvalidFrame(format!(
                "v4 frame payload length {payload_len} exceeds {SL_MAX_PAYLOAD_LEN_V4} byte limit"
            )));
        }

        if seq == SL_UNSET_SEQUENCE || seq == SL_ALL_DATA_SEQUENCE {
            return Err(ProtoError::InvalidSequence(format!(
                "v4 frame sequence {seq} collides with reserved sentinel"
            )));
        }

        let total_len = SL_HEAD_SIZE_V4
            .checked_add(sid_len)
            .and_then(|v| v.checked_add(payload_len))
            .ok_or_else(|| ProtoError::InvalidFrame("v4 frame length overflow".into()))?;

        if buf.len() < total_len {
            return Ok(None);
        }

        let sid_start = SL_HEAD_SIZE_V4;
        let sid_end = sid_start + sid_len;
        let station_id = std::str::from_utf8(&buf[sid_start..sid_end])
            .map_err(|_| ProtoError::InvalidStationId("non-UTF-8 station ID in v4 frame".into()))?
            .to_string();

        let payload = buf[sid_end..total_len].to_vec();

        Ok(Some((
            Self::Packet {
                format,
                subformat,
                seq,
                station_id,
                payload,
            },
            total_len,
        )))
    }
}

/// Mask a sequence for v3 or preserve for v4.
pub fn sequence_for_v3(seq: u64) -> u32 {
    v3_wire_seq(seq)
}
