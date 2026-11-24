use crate::crc32c::crc32c;
use crate::decode::DecodedSamples;
use crate::error::MseedError;
use crate::header::{
    Encoding, Endian, MS2_FSDH_LEN, MS2_MAX_RECLEN, MS2_MIN_RECLEN, MS3_FSDH_LEN, MS3_MAX_RECLEN,
    V2HeaderMeta, nominal_sample_rate, parse_record,
};
use crate::source_id::SourceId;
use crate::time::{LeapSecondTable, NsTime};

const STEIM1_FRAME_MAX_SAMPLES: usize = 52;
const STEIM2_FRAME_MAX_SAMPLES: usize = 91;

/// Borrowed typed samples for encoding into miniSEED records.
#[derive(Debug, Clone, Copy)]
pub enum SampleSlice<'a> {
    Text(&'a [u8]),
    I32(&'a [i32]),
    F32(&'a [f32]),
    F64(&'a [f64]),
}

impl<'a> SampleSlice<'a> {
    pub fn len(&self) -> usize {
        match self {
            Self::Text(s) => s.len(),
            Self::I32(s) => s.len(),
            Self::F32(s) => s.len(),
            Self::F64(s) => s.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn sample_type(&self) -> char {
        match self {
            Self::Text(_) => 't',
            Self::I32(_) => 'i',
            Self::F32(_) => 'f',
            Self::F64(_) => 'd',
        }
    }

    fn slice_from(&self, offset: usize) -> Self {
        match self {
            Self::Text(s) => Self::Text(&s[offset..]),
            Self::I32(s) => Self::I32(&s[offset..]),
            Self::F32(s) => Self::F32(&s[offset..]),
            Self::F64(s) => Self::F64(&s[offset..]),
        }
    }
}

/// Configuration for packing waveform samples into miniSEED v2 or v3 records.
#[derive(Debug, Clone)]
pub struct PackOptions {
    pub source_id: SourceId,
    pub start_time: NsTime,
    pub sample_rate: f64,
    pub encoding: Encoding,
    /// Target record length (default `4096`; must be power of 2 for v2).
    pub record_len: usize,
    pub pub_version: u8,
    pub flags: u8,
    /// Optional miniSEED v3 JSON extra headers (or v2 mapped `/FDSN/...` fields).
    pub extra_json: Option<serde_json::Value>,
    /// Pack remaining partial record at the end (matches `MSF_FLUSHDATA`, default `true`).
    pub flush: bool,
    /// Optional miniSEED v2 sequence number (default `b"000000"`).
    pub sequence_number: [u8; 6],
}

impl PackOptions {
    pub fn new(source_id: SourceId, start_time: NsTime, sample_rate: f64) -> Self {
        Self {
            source_id,
            start_time,
            sample_rate,
            encoding: Encoding::Steim2,
            record_len: 4096,
            pub_version: 2,
            flags: 0,
            extra_json: None,
            flush: true,
            sequence_number: *b"000000",
        }
    }
}

/// Encode UTF-8/text bytes directly into `out`, returning sample count encoded.
pub fn encode_text(input: &[u8], out: &mut [u8]) -> usize {
    let n = input.len().min(out.len());
    out[..n].copy_from_slice(&input[..n]);
    n
}

/// Encode `i32` samples as 16-bit integers into `out`, returning sample count encoded.
pub fn encode_int16(input: &[i32], out: &mut [u8], big_endian: bool) -> usize {
    let max_samples = input.len().min(out.len() / 2);
    for (idx, &val) in input[..max_samples].iter().enumerate() {
        let s = val as i16;
        let bytes = if big_endian {
            s.to_be_bytes()
        } else {
            s.to_le_bytes()
        };
        out[idx * 2..idx * 2 + 2].copy_from_slice(&bytes);
    }
    max_samples
}

/// Encode `i32` samples as 32-bit integers into `out`, returning sample count encoded.
pub fn encode_int32(input: &[i32], out: &mut [u8], big_endian: bool) -> usize {
    let max_samples = input.len().min(out.len() / 4);
    for (idx, &val) in input[..max_samples].iter().enumerate() {
        let bytes = if big_endian {
            val.to_be_bytes()
        } else {
            val.to_le_bytes()
        };
        out[idx * 4..idx * 4 + 4].copy_from_slice(&bytes);
    }
    max_samples
}

/// Encode `f32` samples into `out`, returning sample count encoded.
pub fn encode_float32(input: &[f32], out: &mut [u8], big_endian: bool) -> usize {
    let max_samples = input.len().min(out.len() / 4);
    for (idx, &val) in input[..max_samples].iter().enumerate() {
        let bytes = if big_endian {
            val.to_be_bytes()
        } else {
            val.to_le_bytes()
        };
        out[idx * 4..idx * 4 + 4].copy_from_slice(&bytes);
    }
    max_samples
}

/// Encode `f64` samples into `out`, returning sample count encoded.
pub fn encode_float64(input: &[f64], out: &mut [u8], big_endian: bool) -> usize {
    let max_samples = input.len().min(out.len() / 8);
    for (idx, &val) in input[..max_samples].iter().enumerate() {
        let bytes = if big_endian {
            val.to_be_bytes()
        } else {
            val.to_le_bytes()
        };
        out[idx * 8..idx * 8 + 8].copy_from_slice(&bytes);
    }
    max_samples
}

#[inline]
fn bit_width(value: i32) -> u8 {
    if (-8..=7).contains(&value) {
        4
    } else if (-16..=15).contains(&value) {
        5
    } else if (-32..=31).contains(&value) {
        6
    } else if (-128..=127).contains(&value) {
        8
    } else if (-512..=511).contains(&value) {
        10
    } else if (-16384..=16383).contains(&value) {
        15
    } else if (-32768..=32767).contains(&value) {
        16
    } else if (-536_870_912..=536_870_911).contains(&value) {
        30
    } else {
        32
    }
}

#[inline]
fn write_u32_word(dst: &mut [u8], val: u32, big_endian: bool) {
    let bytes = if big_endian {
        val.to_be_bytes()
    } else {
        val.to_le_bytes()
    };
    dst.copy_from_slice(&bytes);
}

/// Encode `i32` samples into Steim-1 frames matching `libmseed/packdata.c` bit-for-bit.
///
/// Returns `(samples_encoded, bytes_written)`.
pub fn encode_steim1(
    input: &[i32],
    out: &mut [u8],
    diff0: i32,
    big_endian: bool,
) -> Result<(usize, usize), MseedError> {
    if input.is_empty() {
        return Ok((0, 0));
    }
    let max_frames = out.len() / 64;
    if max_frames == 0 {
        return Err(MseedError::BufferTooSmall {
            needed: 64,
            available: out.len(),
        });
    }

    let mut diffs = [0i32; 4];
    let mut bwidths = [0u8; 4];
    diffs[0] = diff0;
    bwidths[0] = bit_width(diff0);
    let mut diff_count = 1usize;
    let mut packed_in_prev = 0usize;
    let mut input_idx = 0usize;
    let mut output_samples = 0usize;
    let mut frames_written = 0usize;

    for frame_idx in 0..max_frames {
        if output_samples >= input.len() {
            break;
        }
        let frame = &mut out[frame_idx * 64..(frame_idx + 1) * 64];
        frame.fill(0);

        let mut nibbles_word = 0u32;
        let start_widx = if frame_idx == 0 {
            write_u32_word(&mut frame[4..8], input[0] as u32, big_endian);
            3
        } else {
            1
        };

        for widx in start_widx..16 {
            if output_samples >= input.len() {
                break;
            }
            if diff_count < 4 {
                for idx in 0..diff_count {
                    diffs[idx] = diffs[packed_in_prev + idx];
                    bwidths[idx] = bwidths[packed_in_prev + idx];
                }
                while diff_count < 4 && input_idx < input.len() - 1 {
                    let d = input[input_idx + 1].wrapping_sub(input[input_idx]);
                    diffs[diff_count] = d;
                    bwidths[diff_count] = bit_width(d);
                    diff_count += 1;
                    input_idx += 1;
                }
            }

            let w = &mut frame[widx * 4..(widx + 1) * 4];
            let packed_samples = if diff_count == 4
                && bwidths[0] <= 8
                && bwidths[1] <= 8
                && bwidths[2] <= 8
                && bwidths[3] <= 8
            {
                w[0] = diffs[0] as i8 as u8;
                w[1] = diffs[1] as i8 as u8;
                w[2] = diffs[2] as i8 as u8;
                w[3] = diffs[3] as i8 as u8;
                nibbles_word |= 0x1u32 << (30 - 2 * widx);
                4
            } else if diff_count >= 2 && bwidths[0] <= 16 && bwidths[1] <= 16 {
                if big_endian {
                    w[0..2].copy_from_slice(&(diffs[0] as i16).to_be_bytes());
                    w[2..4].copy_from_slice(&(diffs[1] as i16).to_be_bytes());
                } else {
                    w[0..2].copy_from_slice(&(diffs[0] as i16).to_le_bytes());
                    w[2..4].copy_from_slice(&(diffs[1] as i16).to_le_bytes());
                }
                nibbles_word |= 0x2u32 << (30 - 2 * widx);
                2
            } else {
                write_u32_word(w, diffs[0] as u32, big_endian);
                nibbles_word |= 0x3u32 << (30 - 2 * widx);
                1
            };

            packed_in_prev = packed_samples;
            diff_count -= packed_samples;
            output_samples += packed_samples;
        }

        write_u32_word(&mut frame[0..4], nibbles_word, big_endian);
        frames_written += 1;
    }

    if frames_written > 0 && output_samples > 0 {
        let xn = input[output_samples - 1] as u32;
        write_u32_word(&mut out[8..12], xn, big_endian);
    }

    Ok((output_samples, frames_written * 64))
}

/// Encode `i32` samples into Steim-2 frames matching `libmseed/packdata.c` bit-for-bit.
///
/// Returns `(samples_encoded, bytes_written)`.
pub fn encode_steim2(
    input: &[i32],
    out: &mut [u8],
    diff0: i32,
    big_endian: bool,
) -> Result<(usize, usize), MseedError> {
    if input.is_empty() {
        return Ok((0, 0));
    }
    let max_frames = out.len() / 64;
    if max_frames == 0 {
        return Err(MseedError::BufferTooSmall {
            needed: 64,
            available: out.len(),
        });
    }

    let mut diffs = [0i32; 7];
    let mut bwidths = [0u8; 7];
    diffs[0] = diff0;
    bwidths[0] = bit_width(diff0);
    let mut diff_count = 1usize;
    let mut packed_in_prev = 0usize;
    let mut input_idx = 0usize;
    let mut output_samples = 0usize;
    let mut frames_written = 0usize;

    for frame_idx in 0..max_frames {
        if output_samples >= input.len() {
            break;
        }
        let frame = &mut out[frame_idx * 64..(frame_idx + 1) * 64];
        frame.fill(0);

        let mut nibbles_word = 0u32;
        let start_widx = if frame_idx == 0 {
            write_u32_word(&mut frame[4..8], input[0] as u32, big_endian);
            3
        } else {
            1
        };

        for widx in start_widx..16 {
            if output_samples >= input.len() {
                break;
            }
            if diff_count < 7 {
                for idx in 0..diff_count {
                    diffs[idx] = diffs[packed_in_prev + idx];
                    bwidths[idx] = bwidths[packed_in_prev + idx];
                }
                while diff_count < 7 && input_idx < input.len() - 1 {
                    let d = input[input_idx + 1].wrapping_sub(input[input_idx]);
                    diffs[diff_count] = d;
                    bwidths[diff_count] = bit_width(d);
                    diff_count += 1;
                    input_idx += 1;
                }
            }

            let w = &mut frame[widx * 4..(widx + 1) * 4];
            let packed_samples = if diff_count == 7 && bwidths.iter().all(|&b| b <= 4) {
                let word = ((diffs[6] as u32) & 0xF)
                    | (((diffs[5] as u32) & 0xF) << 4)
                    | (((diffs[4] as u32) & 0xF) << 8)
                    | (((diffs[3] as u32) & 0xF) << 12)
                    | (((diffs[2] as u32) & 0xF) << 16)
                    | (((diffs[1] as u32) & 0xF) << 20)
                    | (((diffs[0] as u32) & 0xF) << 24)
                    | (0x2u32 << 30);
                write_u32_word(w, word, big_endian);
                nibbles_word |= 0x3u32 << (30 - 2 * widx);
                7
            } else if diff_count >= 6 && bwidths[..6].iter().all(|&b| b <= 5) {
                let word = ((diffs[5] as u32) & 0x1F)
                    | (((diffs[4] as u32) & 0x1F) << 5)
                    | (((diffs[3] as u32) & 0x1F) << 10)
                    | (((diffs[2] as u32) & 0x1F) << 15)
                    | (((diffs[1] as u32) & 0x1F) << 20)
                    | (((diffs[0] as u32) & 0x1F) << 25)
                    | (0x1u32 << 30);
                write_u32_word(w, word, big_endian);
                nibbles_word |= 0x3u32 << (30 - 2 * widx);
                6
            } else if diff_count >= 5 && bwidths[..5].iter().all(|&b| b <= 6) {
                let word = ((diffs[4] as u32) & 0x3F)
                    | (((diffs[3] as u32) & 0x3F) << 6)
                    | (((diffs[2] as u32) & 0x3F) << 12)
                    | (((diffs[1] as u32) & 0x3F) << 18)
                    | (((diffs[0] as u32) & 0x3F) << 24);
                write_u32_word(w, word, big_endian);
                nibbles_word |= 0x3u32 << (30 - 2 * widx);
                5
            } else if diff_count >= 4 && bwidths[..4].iter().all(|&b| b <= 8) {
                w[0] = diffs[0] as i8 as u8;
                w[1] = diffs[1] as i8 as u8;
                w[2] = diffs[2] as i8 as u8;
                w[3] = diffs[3] as i8 as u8;
                nibbles_word |= 0x1u32 << (30 - 2 * widx);
                4
            } else if diff_count >= 3 && bwidths[..3].iter().all(|&b| b <= 10) {
                let word = ((diffs[2] as u32) & 0x3FF)
                    | (((diffs[1] as u32) & 0x3FF) << 10)
                    | (((diffs[0] as u32) & 0x3FF) << 20)
                    | (0x3u32 << 30);
                write_u32_word(w, word, big_endian);
                nibbles_word |= 0x2u32 << (30 - 2 * widx);
                3
            } else if diff_count >= 2 && bwidths[..2].iter().all(|&b| b <= 15) {
                let word = ((diffs[1] as u32) & 0x7FFF)
                    | (((diffs[0] as u32) & 0x7FFF) << 15)
                    | (0x2u32 << 30);
                write_u32_word(w, word, big_endian);
                nibbles_word |= 0x2u32 << (30 - 2 * widx);
                2
            } else if diff_count >= 1 && bwidths[0] <= 30 {
                let word = ((diffs[0] as u32) & 0x3FFF_FFFF) | (0x1u32 << 30);
                write_u32_word(w, word, big_endian);
                nibbles_word |= 0x2u32 << (30 - 2 * widx);
                1
            } else {
                return Err(MseedError::InvalidSteimCompression(format!(
                    "Steim-2 difference {} exceeds 30 bits",
                    diffs[0]
                )));
            };

            packed_in_prev = packed_samples;
            diff_count -= packed_samples;
            output_samples += packed_samples;
        }

        write_u32_word(&mut frame[0..4], nibbles_word, big_endian);
        frames_written += 1;
    }

    if frames_written > 0 && output_samples > 0 {
        let xn = input[output_samples - 1] as u32;
        write_u32_word(&mut out[8..12], xn, big_endian);
    }

    Ok((output_samples, frames_written * 64))
}

fn pack_data_chunk(
    samples: SampleSlice<'_>,
    max_samples: usize,
    out: &mut [u8],
    encoding: Encoding,
    payload_be: bool,
) -> Result<(usize, usize), MseedError> {
    validate_sample_type(encoding, samples.sample_type())?;
    let limit = samples.len().min(max_samples);
    match (encoding, samples) {
        (Encoding::Text, SampleSlice::Text(s)) => {
            let n = encode_text(&s[..limit], out);
            Ok((n, n))
        }
        (Encoding::Int16, SampleSlice::I32(s)) => {
            if out.len() < 2 {
                return Err(MseedError::BufferTooSmall {
                    needed: 2,
                    available: out.len(),
                });
            }
            let n = encode_int16(&s[..limit], out, payload_be);
            Ok((n, n * 2))
        }
        (Encoding::Int32, SampleSlice::I32(s)) => {
            if out.len() < 4 {
                return Err(MseedError::BufferTooSmall {
                    needed: 4,
                    available: out.len(),
                });
            }
            let n = encode_int32(&s[..limit], out, payload_be);
            Ok((n, n * 4))
        }
        (Encoding::Float32, SampleSlice::F32(s)) => {
            if out.len() < 4 {
                return Err(MseedError::BufferTooSmall {
                    needed: 4,
                    available: out.len(),
                });
            }
            let n = encode_float32(&s[..limit], out, payload_be);
            Ok((n, n * 4))
        }
        (Encoding::Float64, SampleSlice::F64(s)) => {
            if out.len() < 8 {
                return Err(MseedError::BufferTooSmall {
                    needed: 8,
                    available: out.len(),
                });
            }
            let n = encode_float64(&s[..limit], out, payload_be);
            Ok((n, n * 8))
        }
        (Encoding::Steim1, SampleSlice::I32(s)) => encode_steim1(&s[..limit], out, 0, true),
        (Encoding::Steim2, SampleSlice::I32(s)) => encode_steim2(&s[..limit], out, 0, true),
        _ => Err(MseedError::UnsupportedEncoding(encoding.as_u8())),
    }
}

fn validate_sample_type(encoding: Encoding, actual: char) -> Result<(), MseedError> {
    let expected = match encoding {
        Encoding::Text => 't',
        Encoding::Int16 | Encoding::Int32 | Encoding::Steim1 | Encoding::Steim2 => 'i',
        Encoding::Float32 => 'f',
        Encoding::Float64 => 'd',
        _ => return Err(MseedError::UnsupportedEncoding(encoding.as_u8())),
    };
    if actual != expected {
        return Err(MseedError::SampleTypeMismatch {
            encoding: encoding.as_u8(),
            expected,
            actual,
        });
    }
    Ok(())
}

/// Pack samples into one or more miniSEED v3 records.
pub fn pack_v3(
    options: &PackOptions,
    samples: SampleSlice<'_>,
) -> Result<(Vec<Vec<u8>>, usize), MseedError> {
    pack_v3_with(options, samples, &LeapSecondTable::embedded())
}

/// Pack samples into one or more miniSEED v3 records using an explicit [`LeapSecondTable`].
pub fn pack_v3_with(
    options: &PackOptions,
    samples: SampleSlice<'_>,
    table: &LeapSecondTable,
) -> Result<(Vec<Vec<u8>>, usize), MseedError> {
    let sid_str = options.source_id.as_urn();
    if sid_str.len() > 255 {
        return Err(MseedError::InvalidSourceId(
            "SourceId exceeds 255 bytes".into(),
        ));
    }
    let extra_bytes = match &options.extra_json {
        Some(v) => {
            serde_json::to_vec(v).map_err(|e| MseedError::InvalidExtraHeaders(e.to_string()))?
        }
        None => Vec::new(),
    };
    if extra_bytes.len() > u16::MAX as usize {
        return Err(MseedError::InvalidExtraHeaders(
            "extra headers exceed 65535 bytes".into(),
        ));
    }

    let data_offset = MS3_FSDH_LEN + sid_str.len() + extra_bytes.len();
    let max_reclen = options.record_len;
    if !(MS3_FSDH_LEN..=MS3_MAX_RECLEN).contains(&max_reclen) {
        return Err(MseedError::OutOfRangeRecordLength(max_reclen));
    }
    if max_reclen < data_offset {
        return Err(MseedError::BufferTooSmall {
            needed: data_offset,
            available: max_reclen,
        });
    }

    if samples.is_empty() {
        let mut rec = vec![0u8; data_offset];
        write_v3_header(
            &mut rec,
            options,
            options.start_time,
            Encoding::Text,
            0,
            0,
            &sid_str,
            &extra_bytes,
        )?;
        finalize_v3_crc(&mut rec);
        return Ok((vec![rec], 0));
    }

    validate_sample_type(options.encoding, samples.sample_type())?;
    let max_data_bytes = max_reclen - data_offset;
    let max_samples = max_samples_for_capacity(options.encoding, max_data_bytes)?;

    let mut records = Vec::new();
    let mut total_packed = 0usize;
    let mut encoded_buf = vec![0u8; max_data_bytes];

    while (samples.len() - total_packed) > max_samples || options.flush {
        let rem = samples.slice_from(total_packed);
        let (packed, data_len) =
            pack_data_chunk(rem, max_samples, &mut encoded_buf, options.encoding, false)?;
        let reclen = data_offset + data_len;
        let mut rec = vec![0u8; reclen];
        let rec_time =
            options
                .start_time
                .sample_time_with(total_packed as i64, options.sample_rate, table);
        write_v3_header(
            &mut rec,
            options,
            rec_time,
            options.encoding,
            packed as u32,
            data_len as u32,
            &sid_str,
            &extra_bytes,
        )?;
        rec[data_offset..reclen].copy_from_slice(&encoded_buf[..data_len]);
        finalize_v3_crc(&mut rec);
        records.push(rec);

        total_packed += packed;
        if total_packed >= samples.len() {
            break;
        }
    }

    Ok((records, total_packed))
}

/// Pack samples into one or more big-endian miniSEED v2 records.
pub fn pack_v2(
    options: &PackOptions,
    samples: SampleSlice<'_>,
) -> Result<(Vec<Vec<u8>>, usize), MseedError> {
    pack_v2_with(options, samples, &LeapSecondTable::embedded())
}

/// Pack samples into one or more miniSEED v2 records using an explicit [`LeapSecondTable`].
pub fn pack_v2_with(
    options: &PackOptions,
    samples: SampleSlice<'_>,
    table: &LeapSecondTable,
) -> Result<(Vec<Vec<u8>>, usize), MseedError> {
    let reclen = options.record_len;
    if !(MS2_MIN_RECLEN..=MS2_MAX_RECLEN).contains(&reclen) {
        return Err(MseedError::OutOfRangeRecordLength(reclen));
    }
    if !reclen.is_power_of_two() {
        return Err(MseedError::InvalidRecordLength(reclen));
    }

    let mut header_buf = vec![0u8; reclen];
    let header_len = write_v2_header(
        &mut header_buf,
        options,
        options.start_time,
        if samples.is_empty() {
            Encoding::Text
        } else {
            options.encoding
        },
        &[],
    )?;

    if samples.is_empty() {
        return Ok((vec![header_buf], 0));
    }

    validate_sample_type(options.encoding, samples.sample_type())?;
    let data_offset = if matches!(options.encoding, Encoding::Steim1 | Encoding::Steim2) {
        let mut off = 64;
        while off < header_len {
            off += 64;
        }
        off
    } else {
        header_len
    };
    if data_offset >= reclen {
        return Err(MseedError::BufferTooSmall {
            needed: data_offset + 1,
            available: reclen,
        });
    }
    header_buf[44..46].copy_from_slice(&(data_offset as u16).to_be_bytes());

    let max_data_bytes = reclen - data_offset;
    let max_samples = max_samples_for_capacity(options.encoding, max_data_bytes)?;
    let mut records = Vec::new();
    let mut total_packed = 0usize;
    let mut encoded_buf = vec![0u8; max_data_bytes];

    while (samples.len() - total_packed) > max_samples || options.flush {
        let rem = samples.slice_from(total_packed);
        let (packed, data_len) =
            pack_data_chunk(rem, max_samples, &mut encoded_buf, options.encoding, true)?;
        if packed > u16::MAX as usize {
            return Err(MseedError::SampleCountOverflow(packed));
        }

        let mut rec = header_buf.clone();
        let rec_time =
            options
                .start_time
                .sample_time_with(total_packed as i64, options.sample_rate, table);
        update_v2_record_time_and_samples(&mut rec, rec_time, packed as u16)?;
        rec[data_offset..data_offset + data_len].copy_from_slice(&encoded_buf[..data_len]);
        records.push(rec);

        total_packed += packed;
        if total_packed >= samples.len() {
            break;
        }
    }

    Ok((records, total_packed))
}

/// Pack samples into miniSEED v2 (`format_version == 2`) or v3 (`format_version == 3`) records.
pub fn pack_records(
    format_version: u8,
    options: &PackOptions,
    samples: SampleSlice<'_>,
) -> Result<(Vec<Vec<u8>>, usize), MseedError> {
    match format_version {
        2 => pack_v2(options, samples),
        3 => pack_v3(options, samples),
        _ => Err(MseedError::InvalidHeader(format!(
            "unsupported format version {format_version}"
        ))),
    }
}

/// Repack a valid miniSEED v2 or v3 record into a single miniSEED v2 record of `target_reclen`
/// bytes (e.g., `512` bytes for SeedLink v3 bridging), preserving encoded payload without
/// decompressing/recompressing when payload fits and byte order is compatible.
pub fn repack_to_v2(input: &[u8], target_reclen: usize) -> Result<Vec<u8>, MseedError> {
    if !(MS2_MIN_RECLEN..=MS2_MAX_RECLEN).contains(&target_reclen) {
        return Err(MseedError::OutOfRangeRecordLength(target_reclen));
    }
    if !target_reclen.is_power_of_two() {
        return Err(MseedError::InvalidRecordLength(target_reclen));
    }

    let parsed = parse_record(input)?;
    let hdr = &parsed.header;
    if hdr.sample_count > u32::from(u16::MAX) {
        return Err(MseedError::SampleCountOverflow(hdr.sample_count as usize));
    }
    if !matches!(
        hdr.encoding,
        Encoding::Text
            | Encoding::Int16
            | Encoding::Int32
            | Encoding::Float32
            | Encoding::Float64
            | Encoding::Steim1
            | Encoding::Steim2
    ) {
        return Err(MseedError::UnsupportedEncoding(hdr.encoding.as_u8()));
    }

    let extra_json = hdr.extra_headers()?;
    let mut opts = PackOptions::new(hdr.source_id.clone(), hdr.start_time, hdr.sample_rate);
    opts.encoding = hdr.encoding;
    opts.record_len = target_reclen;
    opts.pub_version = hdr.pub_version;
    opts.flags = hdr.flags;
    opts.extra_json = extra_json;
    if let Some(v2) = &hdr.v2 {
        opts.sequence_number = v2.sequence_number;
    }

    let b2000_raws: Vec<&[u8]> = hdr
        .v2
        .as_ref()
        .map(|v| v.b2000.iter().map(|b| b.raw).collect())
        .unwrap_or_default();

    let mut out = vec![0u8; target_reclen];
    let header_len = write_v2_header_from_parsed(&mut out, &opts, hdr, &b2000_raws)?;

    let data_offset = if matches!(hdr.encoding, Encoding::Steim1 | Encoding::Steim2) {
        let mut off = 64;
        while off < header_len {
            off += 64;
        }
        off
    } else {
        header_len
    };

    let payload_len = parsed.payload.len();
    if data_offset + payload_len > target_reclen {
        return Err(MseedError::BufferTooSmall {
            needed: data_offset + payload_len,
            available: target_reclen,
        });
    }

    out[44..46].copy_from_slice(&(data_offset as u16).to_be_bytes());
    out[30..32].copy_from_slice(&(hdr.sample_count as u16).to_be_bytes());

    let dst_payload = &mut out[data_offset..data_offset + payload_len];
    if hdr.payload_byte_order == Endian::Big
        || matches!(
            hdr.encoding,
            Encoding::Text | Encoding::Steim1 | Encoding::Steim2
        )
    {
        dst_payload.copy_from_slice(parsed.payload);
    } else {
        swap_sample_words(parsed.payload, dst_payload, hdr.encoding)?;
    }

    Ok(out)
}

/// Repack a valid miniSEED v2 or v3 record into one or more miniSEED v2 records of `target_reclen`
/// bytes (decoding and splitting only if the payload does not fit into a single `target_reclen`).
pub fn repack_to_v2_records(
    input: &[u8],
    target_reclen: usize,
) -> Result<Vec<Vec<u8>>, MseedError> {
    match repack_to_v2(input, target_reclen) {
        Ok(single) => Ok(vec![single]),
        Err(MseedError::BufferTooSmall { .. } | MseedError::SampleCountOverflow(_)) => {
            let parsed = parse_record(input)?;
            let decoded = parsed.decode_samples()?;
            let mut opts = PackOptions::new(
                parsed.header.source_id.clone(),
                parsed.header.start_time,
                parsed.header.sample_rate,
            );
            opts.encoding = parsed.header.encoding;
            opts.record_len = target_reclen;
            opts.pub_version = parsed.header.pub_version;
            opts.flags = parsed.header.flags;
            opts.extra_json = parsed.header.extra_headers()?;
            if let Some(v2) = &parsed.header.v2 {
                opts.sequence_number = v2.sequence_number;
            }
            let slice = match &decoded {
                DecodedSamples::Text(v) => SampleSlice::Text(v),
                DecodedSamples::I32(v) => SampleSlice::I32(v),
                DecodedSamples::F32(v) => SampleSlice::F32(v),
                DecodedSamples::F64(v) => SampleSlice::F64(v),
            };
            let (recs, _) = pack_v2(&opts, slice)?;
            Ok(recs)
        }
        Err(e) => Err(e),
    }
}

/// Repack a valid miniSEED v2 or v3 record into a miniSEED v3 record.
pub fn repack_to_v3(input: &[u8]) -> Result<Vec<u8>, MseedError> {
    let parsed = parse_record(input)?;
    let hdr = &parsed.header;
    let sid_str = hdr.source_id.as_urn();
    if sid_str.len() > 255 {
        return Err(MseedError::InvalidSourceId(
            "SourceId exceeds 255 bytes".into(),
        ));
    }

    let extra_bytes = if !hdr.extra_raw.is_empty() {
        hdr.extra_raw.to_vec()
    } else if let Some(v2) = &hdr.v2 {
        build_v3_extra_from_v2(v2)?
    } else {
        Vec::new()
    };
    if extra_bytes.len() > u16::MAX as usize {
        return Err(MseedError::InvalidExtraHeaders(
            "extra headers exceed 65535 bytes".into(),
        ));
    }

    let data_offset = MS3_FSDH_LEN + sid_str.len() + extra_bytes.len();
    let payload_len = parsed.payload.len();
    let reclen = data_offset + payload_len;
    if reclen > MS3_MAX_RECLEN {
        return Err(MseedError::OutOfRangeRecordLength(reclen));
    }

    let mut out = vec![0u8; reclen];
    let mut opts = PackOptions::new(hdr.source_id.clone(), hdr.start_time, hdr.sample_rate);
    opts.encoding = hdr.encoding;
    opts.pub_version = hdr.pub_version;
    opts.flags = hdr.flags;

    write_v3_header(
        &mut out,
        &opts,
        hdr.start_time,
        hdr.encoding,
        hdr.sample_count,
        payload_len as u32,
        &sid_str,
        &extra_bytes,
    )?;

    let dst_payload = &mut out[data_offset..reclen];
    if hdr.payload_byte_order == Endian::Little
        || matches!(
            hdr.encoding,
            Encoding::Text | Encoding::Steim1 | Encoding::Steim2
        )
    {
        dst_payload.copy_from_slice(parsed.payload);
    } else {
        swap_sample_words(parsed.payload, dst_payload, hdr.encoding)?;
    }

    finalize_v3_crc(&mut out);
    Ok(out)
}

fn swap_sample_words(src: &[u8], dst: &mut [u8], encoding: Encoding) -> Result<(), MseedError> {
    match encoding {
        Encoding::Int16 => {
            for (s, d) in src
                .as_chunks::<2>()
                .0
                .iter()
                .zip(dst.as_chunks_mut::<2>().0.iter_mut())
            {
                d[0] = s[1];
                d[1] = s[0];
            }
            Ok(())
        }
        Encoding::Int32 | Encoding::Float32 => {
            for (s, d) in src
                .as_chunks::<4>()
                .0
                .iter()
                .zip(dst.as_chunks_mut::<4>().0.iter_mut())
            {
                d[0] = s[3];
                d[1] = s[2];
                d[2] = s[1];
                d[3] = s[0];
            }
            Ok(())
        }
        Encoding::Float64 => {
            for (s, d) in src
                .as_chunks::<8>()
                .0
                .iter()
                .zip(dst.as_chunks_mut::<8>().0.iter_mut())
            {
                for i in 0..8 {
                    d[i] = s[7 - i];
                }
            }
            Ok(())
        }
        _ => Err(MseedError::UnsupportedEncoding(encoding.as_u8())),
    }
}

fn build_v3_extra_from_v2(v2: &V2HeaderMeta<'_>) -> Result<Vec<u8>, MseedError> {
    let mut fdsn = serde_json::Map::new();
    let mut flags_map = serde_json::Map::new();
    let mut event_map = serde_json::Map::new();
    let mut time_map = serde_json::Map::new();

    if (v2.act_flags & 0x04) != 0 {
        event_map.insert("Begin".into(), serde_json::Value::Bool(true));
    }
    if (v2.act_flags & 0x08) != 0 {
        event_map.insert("End".into(), serde_json::Value::Bool(true));
    }
    if (v2.act_flags & 0x40) != 0 {
        event_map.insert("InProgress".into(), serde_json::Value::Bool(true));
    }
    if (v2.act_flags & 0x10) != 0 {
        time_map.insert("LeapSecond".into(), serde_json::Value::Number(1.into()));
    } else if (v2.act_flags & 0x20) != 0 {
        time_map.insert("LeapSecond".into(), serde_json::Value::Number((-1).into()));
    }
    if v2.time_correction != 0 {
        let corr = f64::from(v2.time_correction) / 10_000.0;
        if let Some(num) = serde_json::Number::from_f64(corr) {
            time_map.insert("Correction".into(), serde_json::Value::Number(num));
        }
    }
    if let Some(q) = v2.timing_quality {
        time_map.insert("Quality".into(), serde_json::Value::Number(q.into()));
    }

    for (bit, name) in [
        (0x01u8, "StationVolumeParityError"),
        (0x02, "LongRecordRead"),
        (0x04, "ShortRecordRead"),
        (0x08, "StartOfTimeSeries"),
        (0x10, "EndOfTimeSeries"),
    ] {
        if (v2.io_flags & bit) != 0 {
            flags_map.insert(name.into(), serde_json::Value::Bool(true));
        }
    }
    for (bit, name) in [
        (0x01u8, "AmplifierSaturation"),
        (0x02, "DigitizerClipping"),
        (0x04, "Spikes"),
        (0x08, "Glitches"),
        (0x10, "MissingData"),
        (0x20, "TelemetrySyncError"),
        (0x40, "FilterCharging"),
    ] {
        if (v2.dq_flags & bit) != 0 {
            flags_map.insert(name.into(), serde_json::Value::Bool(true));
        }
    }

    if !time_map.is_empty() {
        fdsn.insert("Time".into(), serde_json::Value::Object(time_map));
    }
    if !event_map.is_empty() {
        fdsn.insert("Event".into(), serde_json::Value::Object(event_map));
    }
    if !flags_map.is_empty() {
        fdsn.insert("Flags".into(), serde_json::Value::Object(flags_map));
    }

    if fdsn.is_empty() {
        return Ok(Vec::new());
    }
    let mut root = serde_json::Map::new();
    root.insert("FDSN".into(), serde_json::Value::Object(fdsn));
    serde_json::to_vec(&serde_json::Value::Object(root))
        .map_err(|e| MseedError::InvalidExtraHeaders(e.to_string()))
}

fn max_samples_for_capacity(encoding: Encoding, max_bytes: usize) -> Result<usize, MseedError> {
    let max = match encoding {
        Encoding::Steim1 => (max_bytes / 64) * STEIM1_FRAME_MAX_SAMPLES,
        Encoding::Steim2 => (max_bytes / 64) * STEIM2_FRAME_MAX_SAMPLES,
        Encoding::Text => max_bytes,
        Encoding::Int16 => max_bytes / 2,
        Encoding::Int32 | Encoding::Float32 => max_bytes / 4,
        Encoding::Float64 => max_bytes / 8,
        _ => return Err(MseedError::UnsupportedEncoding(encoding.as_u8())),
    };
    if max == 0 {
        return Err(MseedError::BufferTooSmall {
            needed: if matches!(encoding, Encoding::Steim1 | Encoding::Steim2) {
                64
            } else {
                1
            },
            available: max_bytes,
        });
    }
    Ok(max)
}

#[allow(clippy::too_many_arguments)]
fn write_v3_header(
    out: &mut [u8],
    options: &PackOptions,
    start_time: NsTime,
    encoding: Encoding,
    sample_count: u32,
    data_len: u32,
    sid_str: &str,
    extra_bytes: &[u8],
) -> Result<(), MseedError> {
    let (year, yday, hour, min, sec, nsec) = start_time.to_yday_hms_ns()?;
    let year_u16 = u16::try_from(year)
        .map_err(|_| MseedError::InvalidTime(format!("year {year} out of v3 u16 range")))?;
    let sr = if options.sample_rate != 0.0 && options.sample_rate > 0.0 && options.sample_rate < 1.0
    {
        -1.0 / options.sample_rate
    } else {
        options.sample_rate
    };

    out[0] = b'M';
    out[1] = b'S';
    out[2] = 3;
    out[3] = options.flags;
    out[4..8].copy_from_slice(&nsec.to_le_bytes());
    out[8..10].copy_from_slice(&year_u16.to_le_bytes());
    out[10..12].copy_from_slice(&yday.to_le_bytes());
    out[12] = hour;
    out[13] = min;
    out[14] = sec;
    out[15] = encoding.as_u8();
    out[16..24].copy_from_slice(&sr.to_le_bytes());
    out[24..28].copy_from_slice(&sample_count.to_le_bytes());
    out[28..32].copy_from_slice(&0u32.to_le_bytes());
    out[32] = options.pub_version;
    out[33] = sid_str.len() as u8;
    out[34..36].copy_from_slice(&(extra_bytes.len() as u16).to_le_bytes());
    out[36..40].copy_from_slice(&data_len.to_le_bytes());

    let sid_end = MS3_FSDH_LEN + sid_str.len();
    out[MS3_FSDH_LEN..sid_end].copy_from_slice(sid_str.as_bytes());
    out[sid_end..sid_end + extra_bytes.len()].copy_from_slice(extra_bytes);
    Ok(())
}

fn finalize_v3_crc(rec: &mut [u8]) {
    rec[28..32].fill(0);
    let crc = crc32c(rec, 0);
    rec[28..32].copy_from_slice(&crc.to_le_bytes());
}

fn write_v2_header(
    out: &mut [u8],
    options: &PackOptions,
    start_time: NsTime,
    encoding: Encoding,
    b2000_raws: &[&[u8]],
) -> Result<usize, MseedError> {
    write_v2_header_inner(out, options, start_time, encoding, None, b2000_raws)
}

fn write_v2_header_from_parsed(
    out: &mut [u8],
    options: &PackOptions,
    hdr: &crate::header::RecordHeader<'_>,
    b2000_raws: &[&[u8]],
) -> Result<usize, MseedError> {
    write_v2_header_inner(
        out,
        options,
        hdr.start_time,
        hdr.encoding,
        hdr.v2.as_ref(),
        b2000_raws,
    )
}

fn write_v2_header_inner(
    out: &mut [u8],
    options: &PackOptions,
    start_time: NsTime,
    encoding: Encoding,
    orig_v2: Option<&crate::header::V2HeaderMeta<'_>>,
    b2000_raws: &[&[u8]],
) -> Result<usize, MseedError> {
    let reclen = options.record_len;
    let reclen_exp = reclen.trailing_zeros() as u8;
    let nslc = options.source_id.to_v2_nslc()?;
    let (btime, usec_offset) = start_time.to_btime_with_usec(true)?;
    let samprate_hz = if options.sample_rate < 0.0 {
        -1.0 / options.sample_rate
    } else {
        options.sample_rate
    };
    let (factor, multiplier) = rate_to_factor_mult(options.sample_rate)?;

    let extra = options.extra_json.as_ref();

    // Sequence number
    let mut seq = options.sequence_number;
    if let Some(v) = extra
        .and_then(|j| j.pointer("/FDSN/Sequence"))
        .and_then(|v| v.as_u64())
    {
        let clamped = v.min(999_999);
        let s = format!("{clamped:06}");
        seq.copy_from_slice(s.as_bytes());
    }
    out[0..6].copy_from_slice(&seq);

    // Data quality indicator
    let dq = extra
        .and_then(|j| j.pointer("/FDSN/DataQuality"))
        .and_then(|v| v.as_str())
        .and_then(|s| s.as_bytes().first().copied())
        .filter(|&c| matches!(c, b'D' | b'R' | b'Q' | b'M'))
        .unwrap_or_else(|| {
            orig_v2
                .map(|v| v.data_quality as u8)
                .unwrap_or(match options.pub_version {
                    1 => b'R',
                    3 => b'Q',
                    4 => b'M',
                    _ => b'D',
                })
        });
    out[6] = dq;
    out[7] = b' ';
    out[8..13].copy_from_slice(&nslc.station);
    out[13..15].copy_from_slice(&nslc.location);
    out[15..18].copy_from_slice(&nslc.channel);
    out[18..20].copy_from_slice(&nslc.network);
    out[20..30].copy_from_slice(&btime);
    out[30..32].copy_from_slice(&0u16.to_be_bytes());
    out[32..34].copy_from_slice(&factor.to_be_bytes());
    out[34..36].copy_from_slice(&multiplier.to_be_bytes());

    let mut act_flags = orig_v2.map(|v| v.act_flags & !0x02).unwrap_or(0);
    if (options.flags & 0x01) != 0 {
        act_flags |= 0x01;
    }
    if extra_bool(extra, "/FDSN/Event/Begin") {
        act_flags |= 0x04;
    }
    if extra_bool(extra, "/FDSN/Event/End") {
        act_flags |= 0x08;
    }
    if let Some(ls) = extra
        .and_then(|j| j.pointer("/FDSN/Time/LeapSecond"))
        .and_then(|v| v.as_f64())
    {
        if ls > 0.0 {
            act_flags |= 0x10;
        } else if ls < 0.0 {
            act_flags |= 0x20;
        }
    }
    if extra_bool(extra, "/FDSN/Event/InProgress") {
        act_flags |= 0x40;
    }

    let mut io_flags = orig_v2.map(|v| v.io_flags).unwrap_or(0);
    if (options.flags & 0x04) != 0 {
        io_flags |= 0x20;
    }
    for (bit, ptr) in [
        (0x01u8, "/FDSN/Flags/StationVolumeParityError"),
        (0x02, "/FDSN/Flags/LongRecordRead"),
        (0x04, "/FDSN/Flags/ShortRecordRead"),
        (0x08, "/FDSN/Flags/StartOfTimeSeries"),
        (0x10, "/FDSN/Flags/EndOfTimeSeries"),
    ] {
        if extra_bool(extra, ptr) {
            io_flags |= bit;
        }
    }

    let mut dq_flags = orig_v2.map(|v| v.dq_flags).unwrap_or(0);
    if (options.flags & 0x02) != 0 {
        dq_flags |= 0x80;
    }
    for (bit, ptr) in [
        (0x01u8, "/FDSN/Flags/AmplifierSaturation"),
        (0x02, "/FDSN/Flags/DigitizerClipping"),
        (0x04, "/FDSN/Flags/Spikes"),
        (0x08, "/FDSN/Flags/Glitches"),
        (0x10, "/FDSN/Flags/MissingData"),
        (0x20, "/FDSN/Flags/TelemetrySyncError"),
        (0x40, "/FDSN/Flags/FilterCharging"),
    ] {
        if extra_bool(extra, ptr) {
            dq_flags |= bit;
        }
    }

    let time_corr: i32 = if let Some(corr) = extra
        .and_then(|j| j.pointer("/FDSN/Time/Correction"))
        .and_then(|v| v.as_f64())
    {
        act_flags |= 0x02;
        (corr * 10_000.0 + 0.5) as i32
    } else if let Some(v2) = orig_v2 {
        if v2.time_correction != 0 {
            act_flags |= 0x02;
        }
        v2.time_correction
    } else {
        0
    };

    out[36] = act_flags;
    out[37] = io_flags;
    out[38] = dq_flags;
    out[39] = 1; // num_blockettes (at least B1000)
    out[40..44].copy_from_slice(&time_corr.to_be_bytes());
    out[44..46].copy_from_slice(&0u16.to_be_bytes());
    out[46..48].copy_from_slice(&(MS2_FSDH_LEN as u16).to_be_bytes());

    let mut written = MS2_FSDH_LEN;
    // Mandatory B1000
    if written + 8 > reclen {
        return Err(MseedError::BufferTooSmall {
            needed: written + 8,
            available: reclen,
        });
    }
    let mut prev_next_off = written + 2;
    out[written..written + 2].copy_from_slice(&1000u16.to_be_bytes());
    out[written + 2..written + 4].copy_from_slice(&0u16.to_be_bytes());
    out[written + 4] = encoding.as_u8();
    out[written + 5] = 1; // Big endian
    out[written + 6] = reclen_exp;
    out[written + 7] = 0;
    written += 8;

    // Optional B1001
    let quality = extra
        .and_then(|j| j.pointer("/FDSN/Time/Quality"))
        .and_then(|v| v.as_u64())
        .and_then(|v| u8::try_from(v).ok())
        .or_else(|| orig_v2.and_then(|v| v.timing_quality));
    if quality.is_some() || usec_offset != 0 {
        if written + 8 > reclen {
            return Err(MseedError::BufferTooSmall {
                needed: written + 8,
                available: reclen,
            });
        }
        out[prev_next_off..prev_next_off + 2].copy_from_slice(&(written as u16).to_be_bytes());
        prev_next_off = written + 2;
        out[39] = out[39].saturating_add(1);
        out[written..written + 2].copy_from_slice(&1001u16.to_be_bytes());
        out[written + 2..written + 4].copy_from_slice(&0u16.to_be_bytes());
        out[written + 4] = quality.unwrap_or(0);
        out[written + 5] = usec_offset as u8;
        out[written + 6] = 0;
        out[written + 7] = orig_v2.map(|v| v.b1001_frame_count).unwrap_or(0);
        written += 8;
    }

    // Optional B100 if sample rate is not accurately represented by factor/multiplier
    if (samprate_hz - nominal_sample_rate(factor, multiplier)).abs() > 0.0001 {
        if written + 12 > reclen {
            return Err(MseedError::BufferTooSmall {
                needed: written + 12,
                available: reclen,
            });
        }
        out[prev_next_off..prev_next_off + 2].copy_from_slice(&(written as u16).to_be_bytes());
        prev_next_off = written + 2;
        out[39] = out[39].saturating_add(1);
        out[written..written + 2].copy_from_slice(&100u16.to_be_bytes());
        out[written + 2..written + 4].copy_from_slice(&0u16.to_be_bytes());
        out[written + 4..written + 8].copy_from_slice(&(options.sample_rate as f32).to_be_bytes());
        out[written + 8..written + 12].fill(0);
        written += 12;
    }

    // Pass through any B2000 opaque blockettes
    for &b2k in b2000_raws {
        if written + b2k.len() > reclen {
            return Err(MseedError::BufferTooSmall {
                needed: written + b2k.len(),
                available: reclen,
            });
        }
        out[prev_next_off..prev_next_off + 2].copy_from_slice(&(written as u16).to_be_bytes());
        prev_next_off = written + 2;
        out[39] = out[39].saturating_add(1);
        out[written..written + b2k.len()].copy_from_slice(b2k);
        out[written + 2..written + 4].copy_from_slice(&0u16.to_be_bytes());
        written += b2k.len();
    }

    Ok(written)
}

fn update_v2_record_time_and_samples(
    rec: &mut [u8],
    start_time: NsTime,
    sample_count: u16,
) -> Result<(), MseedError> {
    let (btime, usec_offset) = start_time.to_btime_with_usec(true)?;
    rec[20..30].copy_from_slice(&btime);
    rec[30..32].copy_from_slice(&sample_count.to_be_bytes());

    // Update B1001 microsecond offset if B1001 exists in the chain
    let mut blkt_off = usize::from(u16::from_be_bytes([rec[46], rec[47]]));
    while blkt_off != 0 && blkt_off + 8 <= rec.len() {
        let btype = u16::from_be_bytes([rec[blkt_off], rec[blkt_off + 1]]);
        let next = usize::from(u16::from_be_bytes([rec[blkt_off + 2], rec[blkt_off + 3]]));
        if btype == 1001 {
            rec[blkt_off + 5] = usec_offset as u8;
            break;
        }
        blkt_off = next;
    }
    Ok(())
}

fn extra_bool(extra: Option<&serde_json::Value>, ptr: &str) -> bool {
    extra
        .and_then(|j| j.pointer(ptr))
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

/// Convert a double-precision sample rate (positive = Hz, negative = period) to SEED
/// `(factor, multiplier)` matching `libmseed/pack.c`'s `ms_genfactmult`.
pub fn rate_to_factor_mult(mut samprate: f64) -> Result<(i16, i16), MseedError> {
    if !samprate.is_finite() {
        return Err(MseedError::InvalidSampleRate(samprate.to_string()));
    }
    if samprate < 0.0 {
        samprate = -1.0 / samprate;
    }
    if samprate == 0.0 {
        return Ok((0, 0));
    }
    if samprate >= 1.0 {
        reduce_rate(samprate)
    } else {
        let (f1, f2) = reduce_rate(1.0 / samprate)?;
        Ok((-f1, -f2))
    }
}

fn reduce_rate(samprate: f64) -> Result<(i16, i16), MseedError> {
    let int_sr = (samprate + 0.5) as i64;
    if (samprate - int_sr as f64).abs() < 1e-7 {
        if int_sr <= 32_767 {
            return Ok((int_sr as i16, 1));
        }
        if int_sr <= 32_767 * 32_767 {
            let mut f1 = (samprate.sqrt()) as i64;
            let mut closest_diff = f1;
            let mut closest_factor = f1;
            while f1 > 1 && (int_sr % f1) != 0 {
                f1 -= 1;
                let f2 = int_sr / f1;
                let diff = int_sr - (f1 * f2);
                if diff < closest_diff {
                    closest_diff = diff;
                    closest_factor = f1;
                }
                if (int_sr / (f1 - 1).max(1)) > 32_767 {
                    f1 = closest_factor;
                    break;
                }
            }
            let f2 = int_sr / f1;
            if f1 <= 32_767 && f2 <= 32_767 {
                return Ok((f1 as i16, f2 as i16));
            }
        }
    } else if samprate <= 32_767.0 {
        let (num, den) = rat_approx(samprate, 32_767, 1e-8);
        return Ok((num as i16, -(den as i16)));
    }
    Err(MseedError::InvalidSampleRate(samprate.to_string()))
}

fn rat_approx(real: f64, maxval: i64, precision: f64) -> (i64, i64) {
    let pos = real >= 0.0;
    let mut realj = if pos { real } else { -real };
    let preal = realj;
    let mut bj = (realj + precision) as i64;
    let mut aj = bj;
    let mut aj1 = 1i64;
    let mut bj_den = 1i64;
    let mut bj1 = 0i64;
    let mut num = aj;
    let mut den = bj_den;
    let mut pnum = aj;
    let mut pden = bj_den;

    while (preal - (aj as f64 / bj_den as f64)).abs() > precision && aj < maxval && bj_den < maxval
    {
        let frac = realj - bj as f64;
        if frac.abs() < 1e-12 {
            break;
        }
        realj = 1.0 / frac;
        let aj2 = aj1;
        aj1 = aj;
        let bj2 = bj1;
        bj1 = bj_den;
        bj = (realj + precision) as i64;
        aj = bj * aj1 + aj2;
        bj_den = bj * bj1 + bj2;
        num = pnum;
        den = pden;
        pnum = aj;
        pden = bj_den;
    }
    if pnum < maxval && pden < maxval {
        num = pnum;
        den = pden;
    }
    (if pos { num } else { -num }, den)
}
