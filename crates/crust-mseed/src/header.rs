use std::fmt;

use crate::crc32c::crc32c;
use crate::decode::{DecodedSamples, decode_data};
use crate::error::MseedError;
use crate::source_id::SourceId;
use crate::time::{LeapSecondTable, NSTMODULUS, NsTime};

pub const MS2_FSDH_LEN: usize = 48;
pub const MS3_FSDH_LEN: usize = 40;
pub const MS2_MIN_RECLEN: usize = 128;
pub const MS2_MAX_RECLEN: usize = 1_048_576; // 1 MiB
pub const MS3_MAX_RECLEN: usize = 10_485_760; // 10 MiB

/// Byte order of header or encoded sample payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Endian {
    Big,
    Little,
}

impl Endian {
    #[inline]
    pub const fn is_big(self) -> bool {
        matches!(self, Self::Big)
    }
}

/// FDSN miniSEED data encoding format codes supported by `crust-mseed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Encoding {
    Text = 0,
    Int16 = 1,
    Int32 = 3,
    Float32 = 4,
    Float64 = 5,
    Steim1 = 10,
    Steim2 = 11,
    Geoscope24 = 12,
    Geoscope163 = 13,
    Geoscope164 = 14,
    Cdsn = 16,
    Sro = 30,
    Dwwssn = 32,
}

impl Encoding {
    /// Convert a raw FDSN encoding byte to [`Encoding`].
    pub fn from_code(code: u8) -> Result<Self, MseedError> {
        match code {
            0 => Ok(Self::Text),
            1 => Ok(Self::Int16),
            3 => Ok(Self::Int32),
            4 => Ok(Self::Float32),
            5 => Ok(Self::Float64),
            10 => Ok(Self::Steim1),
            11 => Ok(Self::Steim2),
            12 => Ok(Self::Geoscope24),
            13 => Ok(Self::Geoscope163),
            14 => Ok(Self::Geoscope164),
            16 => Ok(Self::Cdsn),
            30 => Ok(Self::Sro),
            32 => Ok(Self::Dwwssn),
            _ => Err(MseedError::UnsupportedEncoding(code)),
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Single-character sample type code (`'t'`, `'i'`, `'f'`, `'d'`) matching `libmseed`.
    pub const fn sample_type(self) -> char {
        match self {
            Self::Text => 't',
            Self::Int16
            | Self::Int32
            | Self::Steim1
            | Self::Steim2
            | Self::Cdsn
            | Self::Sro
            | Self::Dwwssn => 'i',
            Self::Float32 | Self::Geoscope24 | Self::Geoscope163 | Self::Geoscope164 => 'f',
            Self::Float64 => 'd',
        }
    }

    /// Size in bytes of a single decoded sample.
    pub const fn decoded_sample_size(self) -> usize {
        match self {
            Self::Text => 1,
            Self::Int16
            | Self::Int32
            | Self::Float32
            | Self::Steim1
            | Self::Steim2
            | Self::Geoscope24
            | Self::Geoscope163
            | Self::Geoscope164
            | Self::Cdsn
            | Self::Sro
            | Self::Dwwssn => 4,
            Self::Float64 => 8,
        }
    }

    /// Descriptive encoding name matching `libmseed`'s `ms_encodingstr`.
    pub const fn description(self) -> &'static str {
        match self {
            Self::Text => "Text",
            Self::Int16 => "16-bit integer",
            Self::Int32 => "32-bit integer",
            Self::Float32 => "32-bit float (IEEE single)",
            Self::Float64 => "64-bit float (IEEE double)",
            Self::Steim1 => "STEIM-1 integer compression",
            Self::Steim2 => "STEIM-2 integer compression",
            Self::Geoscope24 => "GEOSCOPE Muxed 24-bit integer",
            Self::Geoscope163 => "GEOSCOPE Muxed 16/3-bit gain/exp",
            Self::Geoscope164 => "GEOSCOPE Muxed 16/4-bit gain/exp",
            Self::Cdsn => "CDSN 16-bit gain ranged",
            Self::Sro => "SRO gain ranged",
            Self::Dwwssn => "DWWSSN",
        }
    }
}

impl fmt::Display for Encoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.description())
    }
}

/// Zero-copy representation of a miniSEED v2 Blockette 2000 opaque data block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct B2000Opaque<'a> {
    pub record_number: u32,
    pub byte_order: Endian,
    pub flags: u8,
    pub num_headers: u8,
    pub headers: &'a [u8],
    pub payload: &'a [u8],
    /// Complete raw blockette bytes (including 4-byte blockette header).
    pub raw: &'a [u8],
}

/// Additional miniSEED v2 header metadata preserved alongside common fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V2HeaderMeta<'a> {
    pub sequence_number: [u8; 6],
    pub data_quality: char,
    pub act_flags: u8,
    pub io_flags: u8,
    pub dq_flags: u8,
    /// Raw 0.0001-second time correction field from FSDH offset 40.
    pub time_correction: i32,
    /// Whether bit 1 of `act_flags` indicates `time_correction` was already applied.
    pub time_correction_applied: bool,
    pub has_b100: bool,
    pub has_b1000: bool,
    pub has_b1001: bool,
    pub timing_quality: Option<u8>,
    pub b1001_usec: i8,
    pub b1001_frame_count: u8,
    pub b2000: Vec<B2000Opaque<'a>>,
}

/// Options controlling header/record parsing behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOptions {
    /// Verify miniSEED v3 CRC-32C checksum (default: `true`).
    pub validate_crc: bool,
    /// Validate that non-empty miniSEED v3 extra headers parse as JSON (default: `true`).
    pub validate_extra_json: bool,
}

impl Default for ParseOptions {
    fn default() -> Self {
        Self {
            validate_crc: true,
            validate_extra_json: true,
        }
    }
}

/// Zero-copy parsed miniSEED v2 or v3 record header.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordHeader<'a> {
    pub format_version: u8,
    pub header_byte_order: Endian,
    pub payload_byte_order: Endian,
    pub record_len: usize,
    pub data_offset: usize,
    pub data_length: usize,
    pub source_id: SourceId,
    pub start_time: NsTime,
    /// Nominal sample rate (>0 Hz, <0 period in seconds, 0.0 when unset).
    pub sample_rate: f64,
    pub sample_count: u32,
    pub encoding: Encoding,
    pub pub_version: u8,
    pub flags: u8,
    pub crc: u32,
    /// Borrowed raw JSON extra headers slice (empty for v2).
    pub extra_raw: &'a [u8],
    /// Present for miniSEED v2 records.
    pub v2: Option<V2HeaderMeta<'a>>,
}

impl<'a> RecordHeader<'a> {
    /// Return sample rate in samples/second (Hertz).
    pub fn sample_rate_hz(&self) -> f64 {
        if self.sample_rate < 0.0 {
            -1.0 / self.sample_rate
        } else {
            self.sample_rate
        }
    }

    /// Return the timestamp of the last sample using the global leap-second table.
    pub fn end_time(&self) -> NsTime {
        let offset = if self.sample_count > 0 {
            i64::from(self.sample_count - 1)
        } else {
            0
        };
        self.start_time.sample_time(offset, self.sample_rate)
    }

    /// Return the timestamp of the last sample using an explicit [`LeapSecondTable`].
    pub fn end_time_with(&self, table: &LeapSecondTable) -> NsTime {
        let offset = if self.sample_count > 0 {
            i64::from(self.sample_count - 1)
        } else {
            0
        };
        self.start_time
            .sample_time_with(offset, self.sample_rate, table)
    }

    /// Parse miniSEED v3 extra headers as a `serde_json::Value`.
    pub fn extra_headers(&self) -> Result<Option<serde_json::Value>, MseedError> {
        if self.extra_raw.is_empty() {
            return Ok(None);
        }
        let val: serde_json::Value = serde_json::from_slice(self.extra_raw)
            .map_err(|e| MseedError::InvalidExtraHeaders(e.to_string()))?;
        Ok(Some(val))
    }

    /// Extract the effective payload slice from the backing record buffer,
    /// trimming fixed-width padding or trailing zero Steim frames.
    pub fn payload_slice<'b>(&self, record: &'b [u8]) -> Result<&'b [u8], MseedError> {
        if record.len() < self.record_len {
            return Err(MseedError::Truncated {
                expected: self.record_len,
                actual: record.len(),
            });
        }
        if self.data_offset > self.record_len
            || self.data_offset.saturating_add(self.data_length) > self.record_len
        {
            return Err(MseedError::InvalidHeader(
                "data offset/length exceeds record bounds".into(),
            ));
        }
        let raw = &record[self.data_offset..self.data_offset + self.data_length];
        Ok(trim_payload(raw, self.encoding, self.sample_count))
    }
}

/// Zero-copy parsed miniSEED record borrowing its backing byte buffer.
#[derive(Debug, Clone, PartialEq)]
pub struct MseedRecord<'a> {
    pub header: RecordHeader<'a>,
    pub raw: &'a [u8],
    pub payload: &'a [u8],
}

impl<'a> MseedRecord<'a> {
    /// Decode the record's sample payload into host-order samples.
    pub fn decode_samples(&self) -> Result<DecodedSamples, MseedError> {
        decode_data(
            self.payload,
            self.header.encoding,
            self.header.sample_count as usize,
            self.header.payload_byte_order,
        )
    }
}

/// Calculate nominal sample rate from miniSEED v2 factor & multiplier (`ms_nomsamprate`),
/// safely returning `0.0` for `0/0` without division by zero.
pub fn nominal_sample_rate(factor: i16, multiplier: i16) -> f64 {
    let mut samprate = 0.0f64;
    if factor > 0 {
        samprate = f64::from(factor);
    } else if factor < 0 {
        samprate = -1.0 / f64::from(factor);
    }
    if multiplier > 0 {
        samprate *= f64::from(multiplier);
    } else if multiplier < 0 {
        samprate = -(samprate / f64::from(multiplier));
    }
    samprate
}

/// Detect miniSEED format version (`2` or `3`) and total record length in bytes
/// from a prefix buffer (at least 40 bytes for v3, 48+ bytes for v2).
pub fn detect_record_len(input: &[u8]) -> Result<(u8, usize), MseedError> {
    if input.len() < MS3_FSDH_LEN {
        return Err(MseedError::Truncated {
            expected: MS3_FSDH_LEN,
            actual: input.len(),
        });
    }

    if is_v3_header_prefix(input) {
        let sid_len = usize::from(input[33]);
        let extra_len = usize::from(u16::from_le_bytes([input[34], input[35]]));
        let data_len = u32::from_le_bytes([input[36], input[37], input[38], input[39]]) as usize;
        let reclen = MS3_FSDH_LEN
            .checked_add(sid_len)
            .and_then(|v| v.checked_add(extra_len))
            .and_then(|v| v.checked_add(data_len))
            .ok_or_else(|| MseedError::InvalidHeader("v3 record length overflow".into()))?;
        if !(MS3_FSDH_LEN..=MS3_MAX_RECLEN).contains(&reclen) {
            return Err(MseedError::OutOfRangeRecordLength(reclen));
        }
        return Ok((3, reclen));
    }

    if input.len() < MS2_FSDH_LEN {
        return Err(MseedError::NotMiniSeed);
    }

    if !is_v2_header_prefix(input) {
        return Err(MseedError::NotMiniSeed);
    }

    let header_be = detect_v2_header_endian(input);
    let mut blkt_offset = usize::from(read_u16_at(input, 46, header_be));
    let mut steps = 0usize;
    while blkt_offset != 0 {
        if steps > 256 || blkt_offset < MS2_FSDH_LEN || blkt_offset + 4 > input.len() {
            break;
        }
        steps += 1;
        let blkt_type = read_u16_at(input, blkt_offset, header_be);
        let next_blkt = usize::from(read_u16_at(input, blkt_offset + 2, header_be));
        if blkt_type == 1000 && blkt_offset + 8 <= input.len() {
            let exp = input[blkt_offset + 6];
            if !(7..=20).contains(&exp) {
                return Err(MseedError::OutOfRangeRecordLength(
                    1usize.checked_shl(u32::from(exp)).unwrap_or(usize::MAX),
                ));
            }
            return Ok((2, 1usize << exp));
        }
        if next_blkt != 0 && next_blkt < blkt_offset + 4 {
            return Err(MseedError::InvalidHeader(format!(
                "invalid v2 blockette chain: next {next_blkt} <= current {blkt_offset}"
            )));
        }
        blkt_offset = next_blkt;
    }

    if (MS2_MIN_RECLEN..=MS2_MAX_RECLEN).contains(&input.len()) && input.len().is_power_of_two() {
        return Ok((2, input.len()));
    }

    Err(MseedError::InvalidHeader(
        "could not determine miniSEED v2 record length (missing B1000)".into(),
    ))
}

/// Zero-copy parse of a miniSEED v2 or v3 record header with default verification
/// (v3 CRC-32C and extra-header JSON validation enabled).
pub fn parse_header(input: &[u8]) -> Result<RecordHeader<'_>, MseedError> {
    parse_header_with_options(input, ParseOptions::default())
}

/// Zero-copy parse of a miniSEED v2 or v3 record header with custom [`ParseOptions`].
pub fn parse_header_with_options(
    input: &[u8],
    options: ParseOptions,
) -> Result<RecordHeader<'_>, MseedError> {
    if input.len() < MS3_FSDH_LEN {
        return Err(MseedError::Truncated {
            expected: MS3_FSDH_LEN,
            actual: input.len(),
        });
    }

    if is_v3_header_prefix(input) {
        parse_v3_header(input, options)
    } else if input.len() >= MS2_FSDH_LEN && is_v2_header_prefix(input) {
        parse_v2_header(input)
    } else {
        Err(MseedError::NotMiniSeed)
    }
}

/// Zero-copy parse of a complete miniSEED v2 or v3 record (header + payload slice).
pub fn parse_record(input: &[u8]) -> Result<MseedRecord<'_>, MseedError> {
    let header = parse_header(input)?;
    let payload = header.payload_slice(input)?;
    let raw = &input[..header.record_len];
    Ok(MseedRecord {
        header,
        raw,
        payload,
    })
}

fn parse_v3_header(input: &[u8], options: ParseOptions) -> Result<RecordHeader<'_>, MseedError> {
    let flags = input[3];
    let nsec = u32::from_le_bytes([input[4], input[5], input[6], input[7]]);
    let year = u16::from_le_bytes([input[8], input[9]]);
    let day = u16::from_le_bytes([input[10], input[11]]);
    let hour = input[12];
    let min = input[13];
    let sec = input[14];
    let encoding = Encoding::from_code(input[15])?;
    let sample_rate = f64::from_le_bytes([
        input[16], input[17], input[18], input[19], input[20], input[21], input[22], input[23],
    ]);
    let sample_count = u32::from_le_bytes([input[24], input[25], input[26], input[27]]);
    let header_crc = u32::from_le_bytes([input[28], input[29], input[30], input[31]]);
    let pub_version = input[32];
    let sid_len = usize::from(input[33]);
    let extra_len = usize::from(u16::from_le_bytes([input[34], input[35]]));
    let data_length = u32::from_le_bytes([input[36], input[37], input[38], input[39]]) as usize;

    let data_offset = MS3_FSDH_LEN
        .checked_add(sid_len)
        .and_then(|v| v.checked_add(extra_len))
        .ok_or_else(|| MseedError::InvalidHeader("v3 header length overflow".into()))?;
    let record_len = data_offset
        .checked_add(data_length)
        .ok_or_else(|| MseedError::InvalidHeader("v3 record length overflow".into()))?;

    if !(MS3_FSDH_LEN..=MS3_MAX_RECLEN).contains(&record_len) {
        return Err(MseedError::OutOfRangeRecordLength(record_len));
    }
    if input.len() < record_len {
        return Err(MseedError::Truncated {
            expected: record_len,
            actual: input.len(),
        });
    }

    if options.validate_crc {
        let mut calc = crc32c(&input[..28], 0);
        calc = crc32c(&[0, 0, 0, 0], calc);
        if record_len > 32 {
            calc = crc32c(&input[32..record_len], calc);
        }
        if calc != header_crc {
            return Err(MseedError::InvalidCrc {
                expected: header_crc,
                actual: calc,
            });
        }
    }

    let sid_bytes = &input[MS3_FSDH_LEN..MS3_FSDH_LEN + sid_len];
    let sid_str = std::str::from_utf8(sid_bytes)
        .map_err(|e| MseedError::InvalidSourceId(format!("non-UTF-8 SourceId: {e}")))?;
    let source_id = SourceId::parse(sid_str)?;

    let extra_raw = &input[MS3_FSDH_LEN + sid_len..data_offset];
    if options.validate_extra_json && !extra_raw.is_empty() {
        let _: serde_json::Value = serde_json::from_slice(extra_raw)
            .map_err(|e| MseedError::InvalidExtraHeaders(e.to_string()))?;
    }

    let start_time =
        NsTime::from_yday_hms_ns(i32::from(year), i32::from(day), hour, min, sec, nsec)?;
    let payload_byte_order = match encoding {
        Encoding::Steim1 | Encoding::Steim2 => Endian::Big,
        _ => Endian::Little,
    };

    Ok(RecordHeader {
        format_version: 3,
        header_byte_order: Endian::Little,
        payload_byte_order,
        record_len,
        data_offset,
        data_length,
        source_id,
        start_time,
        sample_rate,
        sample_count,
        encoding,
        pub_version,
        flags,
        crc: header_crc,
        extra_raw,
        v2: None,
    })
}

fn parse_v2_header(input: &[u8]) -> Result<RecordHeader<'_>, MseedError> {
    let header_be = detect_v2_header_endian(input);
    let header_byte_order = if header_be {
        Endian::Big
    } else {
        Endian::Little
    };

    let mut seq = [0u8; 6];
    seq.copy_from_slice(&input[0..6]);
    let data_quality = input[6] as char;
    let pub_version = match input[6] {
        b'M' => 4,
        b'Q' => 3,
        b'R' => 1,
        _ => 2,
    };

    let sta: [u8; 5] = input[8..13]
        .try_into()
        .map_err(|_| MseedError::InvalidHeader("bad station slice".into()))?;
    let loc: [u8; 2] = input[13..15]
        .try_into()
        .map_err(|_| MseedError::InvalidHeader("bad location slice".into()))?;
    let cha: [u8; 3] = input[15..18]
        .try_into()
        .map_err(|_| MseedError::InvalidHeader("bad channel slice".into()))?;
    let net: [u8; 2] = input[18..20]
        .try_into()
        .map_err(|_| MseedError::InvalidHeader("bad network slice".into()))?;
    let source_id = SourceId::from_v2_nslc(&net, &sta, &loc, &cha)?;

    let btime_bytes: [u8; 10] = input[20..30]
        .try_into()
        .map_err(|_| MseedError::InvalidHeader("bad BTIME slice".into()))?;
    let mut start_time = NsTime::from_btime(&btime_bytes, header_be)?
        .ok_or_else(|| MseedError::InvalidTime("v2 record has year == 0".into()))?;

    let sample_count = u32::from(read_u16_at(input, 30, header_be));
    let sr_fact = read_i16_at(input, 32, header_be);
    let sr_mult = read_i16_at(input, 34, header_be);
    let mut sample_rate = nominal_sample_rate(sr_fact, sr_mult);

    let act_flags = input[36];
    let io_flags = input[37];
    let dq_flags = input[38];
    let num_blockettes = input[39];
    let time_correction = read_i32_at(input, 40, header_be);
    let time_correction_applied = (act_flags & 0x02) != 0;
    if time_correction != 0 && !time_correction_applied {
        start_time = NsTime(
            start_time
                .0
                .saturating_add(i64::from(time_correction) * (NSTMODULUS / 10_000)),
        );
    }

    let data_offset = usize::from(read_u16_at(input, 44, header_be));
    let first_blkt_offset = usize::from(read_u16_at(input, 46, header_be));

    let mut flags: u8 = 0;
    if (act_flags & 0x01) != 0 {
        flags |= 0x01;
    }
    if (dq_flags & 0x80) != 0 {
        flags |= 0x02;
    }
    if (io_flags & 0x20) != 0 {
        flags |= 0x04;
    }

    let mut has_b100 = false;
    let mut has_b1000 = false;
    let mut has_b1001 = false;
    let mut encoding = Encoding::Steim1;
    let mut payload_byte_order = header_byte_order;
    let mut record_len: Option<usize> = None;
    let mut timing_quality: Option<u8> = None;
    let mut b1001_usec: i8 = 0;
    let mut b1001_frame_count: u8 = 0;
    let mut b2000 = Vec::new();

    let mut blkt_offset = first_blkt_offset;
    let mut parsed_count = 0usize;
    let max_scan = input.len().min(MS2_MAX_RECLEN);

    while blkt_offset != 0 {
        if parsed_count >= 256 {
            return Err(MseedError::InvalidHeader(
                "blockette chain exceeds 256 entries".into(),
            ));
        }
        if blkt_offset < MS2_FSDH_LEN || blkt_offset + 4 > max_scan {
            return Err(MseedError::Truncated {
                expected: blkt_offset + 4,
                actual: input.len(),
            });
        }
        let blkt_type = read_u16_at(input, blkt_offset, header_be);
        let next_blkt = usize::from(read_u16_at(input, blkt_offset + 2, header_be));

        match blkt_type {
            100 => {
                if blkt_offset + 12 > input.len() {
                    return Err(MseedError::Truncated {
                        expected: blkt_offset + 12,
                        actual: input.len(),
                    });
                }
                let rate = read_f32_at(input, blkt_offset + 4, header_be);
                sample_rate = f64::from(rate);
                has_b100 = true;
            }
            1000 => {
                if blkt_offset + 8 > input.len() {
                    return Err(MseedError::Truncated {
                        expected: blkt_offset + 8,
                        actual: input.len(),
                    });
                }
                encoding = Encoding::from_code(input[blkt_offset + 4])?;
                payload_byte_order = if input[blkt_offset + 5] == 0 {
                    Endian::Little
                } else {
                    Endian::Big
                };
                let exp = input[blkt_offset + 6];
                if !(7..=20).contains(&exp) {
                    return Err(MseedError::OutOfRangeRecordLength(
                        1usize.checked_shl(u32::from(exp)).unwrap_or(usize::MAX),
                    ));
                }
                record_len = Some(1usize << exp);
                has_b1000 = true;
            }
            1001 => {
                if blkt_offset + 8 > input.len() {
                    return Err(MseedError::Truncated {
                        expected: blkt_offset + 8,
                        actual: input.len(),
                    });
                }
                timing_quality = Some(input[blkt_offset + 4]);
                b1001_usec = input[blkt_offset + 5] as i8;
                b1001_frame_count = input[blkt_offset + 7];
                start_time = NsTime(
                    start_time
                        .0
                        .saturating_add(i64::from(b1001_usec) * (NSTMODULUS / 1_000_000)),
                );
                has_b1001 = true;
            }
            2000 => {
                if blkt_offset + 15 > input.len() {
                    return Err(MseedError::Truncated {
                        expected: blkt_offset + 15,
                        actual: input.len(),
                    });
                }
                let blkt_len = usize::from(read_u16_at(input, blkt_offset + 4, header_be));
                let b2k_data_off = usize::from(read_u16_at(input, blkt_offset + 6, header_be));
                if blkt_len < 15 || b2k_data_off < 15 || b2k_data_off > blkt_len {
                    return Err(MseedError::InvalidHeader(format!(
                        "invalid B2000 lengths (len={blkt_len}, data_off={b2k_data_off})"
                    )));
                }
                if blkt_offset + blkt_len > input.len() {
                    return Err(MseedError::Truncated {
                        expected: blkt_offset + blkt_len,
                        actual: input.len(),
                    });
                }
                let rec_num = read_u32_at(input, blkt_offset + 8, header_be);
                let b2k_order = if input[blkt_offset + 12] == 0 {
                    Endian::Little
                } else {
                    Endian::Big
                };
                let b2k_flags = input[blkt_offset + 13];
                let b2k_num_headers = input[blkt_offset + 14];
                let raw = &input[blkt_offset..blkt_offset + blkt_len];
                b2000.push(B2000Opaque {
                    record_number: rec_num,
                    byte_order: b2k_order,
                    flags: b2k_flags,
                    num_headers: b2k_num_headers,
                    headers: &raw[15..b2k_data_off],
                    payload: &raw[b2k_data_off..blkt_len],
                    raw,
                });
            }
            _ => {
                let min_len = known_v2_blkt_min_len(blkt_type);
                if min_len > 0 && blkt_offset + min_len > input.len() {
                    return Err(MseedError::Truncated {
                        expected: blkt_offset + min_len,
                        actual: input.len(),
                    });
                }
            }
        }

        parsed_count += 1;
        if next_blkt != 0 && next_blkt < blkt_offset + 4 {
            return Err(MseedError::InvalidHeader(format!(
                "invalid blockette offset {next_blkt} inside current blockette at {blkt_offset}"
            )));
        }
        blkt_offset = next_blkt;
    }

    let final_reclen = match record_len {
        Some(len) => len,
        None => {
            if (MS2_MIN_RECLEN..=MS2_MAX_RECLEN).contains(&input.len())
                && input.len().is_power_of_two()
            {
                input.len()
            } else {
                return Err(MseedError::InvalidHeader(
                    "missing Blockette 1000 and buffer length is not a valid power-of-two record size"
                        .into(),
                ));
            }
        }
    };

    if input.len() < final_reclen {
        return Err(MseedError::Truncated {
            expected: final_reclen,
            actual: input.len(),
        });
    }

    if data_offset > final_reclen || (sample_count > 0 && data_offset < MS2_FSDH_LEN) {
        return Err(MseedError::InvalidHeader(format!(
            "invalid data_offset {data_offset} for record_len {final_reclen}"
        )));
    }
    let data_length = if data_offset > 0 {
        final_reclen - data_offset
    } else {
        0
    };

    let _ = num_blockettes; // libmseed logs warning on mismatch, does not reject

    Ok(RecordHeader {
        format_version: 2,
        header_byte_order,
        payload_byte_order,
        record_len: final_reclen,
        data_offset,
        data_length,
        source_id,
        start_time,
        sample_rate,
        sample_count,
        encoding,
        pub_version,
        flags,
        crc: 0,
        extra_raw: &[],
        v2: Some(V2HeaderMeta {
            sequence_number: seq,
            data_quality,
            act_flags,
            io_flags,
            dq_flags,
            time_correction,
            time_correction_applied,
            has_b100,
            has_b1000,
            has_b1001,
            timing_quality,
            b1001_usec,
            b1001_frame_count,
            b2000,
        }),
    })
}

pub(crate) fn trim_payload(raw: &[u8], encoding: Encoding, sample_count: u32) -> &[u8] {
    match encoding {
        Encoding::Text
        | Encoding::Int16
        | Encoding::Int32
        | Encoding::Float32
        | Encoding::Float64 => {
            let per_sample = match encoding {
                Encoding::Text => 1usize,
                Encoding::Int16 => 2usize,
                Encoding::Int32 | Encoding::Float32 => 4usize,
                Encoding::Float64 => 8usize,
                _ => unreachable!(),
            };
            let needed = (sample_count as usize).saturating_mul(per_sample);
            if needed < raw.len() {
                &raw[..needed]
            } else {
                raw
            }
        }
        Encoding::Steim1 | Encoding::Steim2 => {
            let mut len = raw.len();
            if len.is_multiple_of(64) {
                while len > 64 && raw[len - 64..len].iter().all(|&b| b == 0) {
                    len -= 64;
                }
            }
            &raw[..len]
        }
        _ => raw,
    }
}

fn is_v3_header_prefix(buf: &[u8]) -> bool {
    buf.len() >= MS3_FSDH_LEN
        && buf[0] == b'M'
        && buf[1] == b'S'
        && buf[2] == 3
        && buf[12] <= 23
        && buf[13] <= 59
        && buf[14] <= 60
}

fn is_v2_header_prefix(buf: &[u8]) -> bool {
    if buf.len() < MS2_FSDH_LEN {
        return false;
    }
    buf[0..6]
        .iter()
        .all(|&b| b.is_ascii_digit() || b == b' ' || b == 0)
        && matches!(buf[6], b'D' | b'R' | b'Q' | b'M')
        && (buf[7] == b' ' || buf[7] == 0)
        && buf[24] <= 23
        && buf[25] <= 59
        && buf[26] <= 60
}

/// Detect miniSEED v2 header endianness matching `libmseed`'s `MS_ISVALIDYEARDAY` on LE x86_64:
/// if little-endian year/day is in `[1900..=2100, 1..=366]`, header is LE (`false`);
/// otherwise big-endian (`true`).
fn detect_v2_header_endian(buf: &[u8]) -> bool {
    let le_year = u16::from_le_bytes([buf[20], buf[21]]);
    let le_day = u16::from_le_bytes([buf[22], buf[23]]);
    !((1900..=2100).contains(&le_year) && (1..=366).contains(&le_day))
}

fn known_v2_blkt_min_len(blkt_type: u16) -> usize {
    match blkt_type {
        100 => 12,
        200 => 28,
        201 => 36,
        300 => 32,
        310 => 32,
        320 => 28,
        390 => 28,
        395 => 16,
        400 => 16,
        500 => 8,
        1000 => 8,
        1001 => 8,
        _ => 0,
    }
}

fn read_u16_at(buf: &[u8], off: usize, big_endian: bool) -> u16 {
    let b = [buf[off], buf[off + 1]];
    if big_endian {
        u16::from_be_bytes(b)
    } else {
        u16::from_le_bytes(b)
    }
}

fn read_i16_at(buf: &[u8], off: usize, big_endian: bool) -> i16 {
    let b = [buf[off], buf[off + 1]];
    if big_endian {
        i16::from_be_bytes(b)
    } else {
        i16::from_le_bytes(b)
    }
}

fn read_u32_at(buf: &[u8], off: usize, big_endian: bool) -> u32 {
    let b = [buf[off], buf[off + 1], buf[off + 2], buf[off + 3]];
    if big_endian {
        u32::from_be_bytes(b)
    } else {
        u32::from_le_bytes(b)
    }
}

fn read_i32_at(buf: &[u8], off: usize, big_endian: bool) -> i32 {
    let b = [buf[off], buf[off + 1], buf[off + 2], buf[off + 3]];
    if big_endian {
        i32::from_be_bytes(b)
    } else {
        i32::from_le_bytes(b)
    }
}

fn read_f32_at(buf: &[u8], off: usize, big_endian: bool) -> f32 {
    let b = [buf[off], buf[off + 1], buf[off + 2], buf[off + 3]];
    if big_endian {
        f32::from_be_bytes(b)
    } else {
        f32::from_le_bytes(b)
    }
}
