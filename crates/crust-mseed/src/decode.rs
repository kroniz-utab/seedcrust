use crate::error::MseedError;
use crate::header::{Encoding, Endian};

/// Decoded waveform samples in host representation.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodedSamples {
    Text(Vec<u8>),
    I32(Vec<i32>),
    F32(Vec<f32>),
    F64(Vec<f64>),
}

impl DecodedSamples {
    pub fn len(&self) -> usize {
        match self {
            Self::Text(v) => v.len(),
            Self::I32(v) => v.len(),
            Self::F32(v) => v.len(),
            Self::F64(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Decode `sample_count` samples from `payload` according to `encoding` and `byte_order`.
pub fn decode_data(
    payload: &[u8],
    encoding: Encoding,
    sample_count: usize,
    byte_order: Endian,
) -> Result<DecodedSamples, MseedError> {
    if sample_count == 0 {
        return Ok(match encoding.sample_type() {
            't' => DecodedSamples::Text(Vec::new()),
            'i' => DecodedSamples::I32(Vec::new()),
            'f' => DecodedSamples::F32(Vec::new()),
            'd' => DecodedSamples::F64(Vec::new()),
            _ => unreachable!(),
        });
    }

    let be = byte_order.is_big();
    match encoding {
        Encoding::Text => {
            if payload.len() < sample_count {
                return Err(MseedError::Truncated {
                    expected: sample_count,
                    actual: payload.len(),
                });
            }
            Ok(DecodedSamples::Text(payload[..sample_count].to_vec()))
        }
        Encoding::Int16 => decode_int16(payload, sample_count, be).map(DecodedSamples::I32),
        Encoding::Int32 => decode_int32(payload, sample_count, be).map(DecodedSamples::I32),
        Encoding::Float32 => decode_float32(payload, sample_count, be).map(DecodedSamples::F32),
        Encoding::Float64 => decode_float64(payload, sample_count, be).map(DecodedSamples::F64),
        Encoding::Steim1 => decode_steim1(payload, sample_count, be).map(DecodedSamples::I32),
        Encoding::Steim2 => decode_steim2(payload, sample_count, be).map(DecodedSamples::I32),
        Encoding::Geoscope24 | Encoding::Geoscope163 | Encoding::Geoscope164 => {
            decode_geoscope(payload, sample_count, encoding, be).map(DecodedSamples::F32)
        }
        Encoding::Cdsn => decode_cdsn(payload, sample_count, be).map(DecodedSamples::I32),
        Encoding::Sro => decode_sro(payload, sample_count, be).map(DecodedSamples::I32),
        Encoding::Dwwssn => decode_dwwssn(payload, sample_count, be).map(DecodedSamples::I32),
    }
}

fn check_len(payload: &[u8], samples: usize, width: usize) -> Result<(), MseedError> {
    let needed = samples
        .checked_mul(width)
        .ok_or(MseedError::SampleCountOverflow(samples))?;
    if payload.len() < needed {
        return Err(MseedError::Truncated {
            expected: needed,
            actual: payload.len(),
        });
    }
    Ok(())
}

fn decode_int16(payload: &[u8], sample_count: usize, be: bool) -> Result<Vec<i32>, MseedError> {
    check_len(payload, sample_count, 2)?;
    let mut out = Vec::with_capacity(sample_count);
    for &chunk in payload[..sample_count * 2].as_chunks::<2>().0 {
        let v = if be {
            i16::from_be_bytes(chunk)
        } else {
            i16::from_le_bytes(chunk)
        };
        out.push(i32::from(v));
    }
    Ok(out)
}

fn decode_int32(payload: &[u8], sample_count: usize, be: bool) -> Result<Vec<i32>, MseedError> {
    check_len(payload, sample_count, 4)?;
    let mut out = Vec::with_capacity(sample_count);
    for &chunk in payload[..sample_count * 4].as_chunks::<4>().0 {
        let v = if be {
            i32::from_be_bytes(chunk)
        } else {
            i32::from_le_bytes(chunk)
        };
        out.push(v);
    }
    Ok(out)
}

fn decode_float32(payload: &[u8], sample_count: usize, be: bool) -> Result<Vec<f32>, MseedError> {
    check_len(payload, sample_count, 4)?;
    let mut out = Vec::with_capacity(sample_count);
    for &chunk in payload[..sample_count * 4].as_chunks::<4>().0 {
        let v = if be {
            f32::from_be_bytes(chunk)
        } else {
            f32::from_le_bytes(chunk)
        };
        out.push(v);
    }
    Ok(out)
}

fn decode_float64(payload: &[u8], sample_count: usize, be: bool) -> Result<Vec<f64>, MseedError> {
    check_len(payload, sample_count, 8)?;
    let mut out = Vec::with_capacity(sample_count);
    for &chunk in payload[..sample_count * 8].as_chunks::<8>().0 {
        let v = if be {
            f64::from_be_bytes(chunk)
        } else {
            f64::from_le_bytes(chunk)
        };
        out.push(v);
    }
    Ok(out)
}

#[inline]
fn read_u32_word(bytes: &[u8], be: bool) -> u32 {
    let b = [bytes[0], bytes[1], bytes[2], bytes[3]];
    if be {
        u32::from_be_bytes(b)
    } else {
        u32::from_le_bytes(b)
    }
}

#[inline]
fn sign_extend(val: u32, bits: u32) -> i32 {
    ((val as i32) << (32 - bits)) >> (32 - bits)
}

fn check_steim_frames(
    payload: &[u8],
    sample_count: usize,
    max_per_frame: usize,
) -> Result<usize, MseedError> {
    let max_frames = payload.len() / 64;
    if max_frames == 0 {
        return Err(MseedError::Truncated {
            expected: 64,
            actual: payload.len(),
        });
    }
    let max_possible = max_frames.saturating_mul(max_per_frame);
    if sample_count > max_possible {
        return Err(MseedError::Truncated {
            expected: sample_count,
            actual: max_possible,
        });
    }
    Ok(max_frames)
}

/// Decode Steim-1 frames into `i32` samples matching `libmseed/unpackdata.c`.
pub fn decode_steim1(
    payload: &[u8],
    sample_count: usize,
    be: bool,
) -> Result<Vec<i32>, MseedError> {
    if sample_count == 0 {
        return Ok(Vec::new());
    }
    let max_frames = check_steim_frames(payload, sample_count, 60)?;

    let mut out = Vec::with_capacity(sample_count);
    let mut diffs = [0i32; 60];

    for frame_idx in 0..max_frames {
        if out.len() >= sample_count {
            break;
        }
        let frame = &payload[frame_idx * 64..(frame_idx + 1) * 64];
        let mut diff_len = 0usize;
        let start_nibble = if frame_idx == 0 {
            let x0 = read_u32_word(&frame[4..8], be) as i32;
            out.push(x0);
            3
        } else {
            1
        };

        let nibbles = read_u32_word(&frame[0..4], be);
        for widx in start_nibble..16 {
            let nibble = (nibbles >> (30 - 2 * widx)) & 0x03;
            let w = &frame[widx * 4..(widx + 1) * 4];
            match nibble {
                0 => {}
                1 => {
                    for &b in w {
                        diffs[diff_len] = i32::from(b as i8);
                        diff_len += 1;
                    }
                }
                2 => {
                    for &pair in w.as_chunks::<2>().0 {
                        let d = if be {
                            i16::from_be_bytes(pair)
                        } else {
                            i16::from_le_bytes(pair)
                        };
                        diffs[diff_len] = i32::from(d);
                        diff_len += 1;
                    }
                }
                3 => {
                    diffs[diff_len] = read_u32_word(w, be) as i32;
                    diff_len += 1;
                }
                _ => unreachable!(),
            }
        }

        let skip = usize::from(frame_idx == 0);
        for &d in diffs[..diff_len].iter().skip(skip) {
            if out.len() >= sample_count {
                break;
            }
            let prev = out[out.len() - 1];
            out.push(prev.wrapping_add(d));
        }
    }

    if out.len() != sample_count {
        return Err(MseedError::Truncated {
            expected: sample_count,
            actual: out.len(),
        });
    }
    Ok(out)
}

/// Decode Steim-2 frames into `i32` samples matching `libmseed/unpackdata.c`.
pub fn decode_steim2(
    payload: &[u8],
    sample_count: usize,
    be: bool,
) -> Result<Vec<i32>, MseedError> {
    if sample_count == 0 {
        return Ok(Vec::new());
    }
    let max_frames = check_steim_frames(payload, sample_count, 105)?;

    let mut out = Vec::with_capacity(sample_count);
    let mut diffs = [0i32; 105];

    for frame_idx in 0..max_frames {
        if out.len() >= sample_count {
            break;
        }
        let frame = &payload[frame_idx * 64..(frame_idx + 1) * 64];
        let mut diff_len = 0usize;
        let start_nibble = if frame_idx == 0 {
            let x0 = read_u32_word(&frame[4..8], be) as i32;
            out.push(x0);
            3
        } else {
            1
        };

        let nibbles = read_u32_word(&frame[0..4], be);
        for widx in start_nibble..16 {
            let nibble = (nibbles >> (30 - 2 * widx)) & 0x03;
            let w = &frame[widx * 4..(widx + 1) * 4];
            match nibble {
                0 => {}
                1 => {
                    for &b in w {
                        diffs[diff_len] = i32::from(b as i8);
                        diff_len += 1;
                    }
                }
                2 => {
                    let word = read_u32_word(w, be);
                    let dnib = (word >> 30) & 0x03;
                    match dnib {
                        0 => {
                            return Err(MseedError::InvalidSteimCompression(
                                "Steim-2 invalid dnib=00 for nibble=10".into(),
                            ));
                        }
                        1 => {
                            diffs[diff_len] = sign_extend(word & 0x3FFF_FFFF, 30);
                            diff_len += 1;
                        }
                        2 => {
                            for idx in 0..2 {
                                let shift = 15 - idx * 15;
                                diffs[diff_len] = sign_extend((word >> shift) & 0x7FFF, 15);
                                diff_len += 1;
                            }
                        }
                        3 => {
                            for idx in 0..3 {
                                let shift = 20 - idx * 10;
                                diffs[diff_len] = sign_extend((word >> shift) & 0x03FF, 10);
                                diff_len += 1;
                            }
                        }
                        _ => unreachable!(),
                    }
                }
                3 => {
                    let word = read_u32_word(w, be);
                    let dnib = (word >> 30) & 0x03;
                    match dnib {
                        0 => {
                            for idx in 0..5 {
                                let shift = 24 - idx * 6;
                                diffs[diff_len] = sign_extend((word >> shift) & 0x3F, 6);
                                diff_len += 1;
                            }
                        }
                        1 => {
                            for idx in 0..6 {
                                let shift = 25 - idx * 5;
                                diffs[diff_len] = sign_extend((word >> shift) & 0x1F, 5);
                                diff_len += 1;
                            }
                        }
                        2 => {
                            for idx in 0..7 {
                                let shift = 24 - idx * 4;
                                diffs[diff_len] = sign_extend((word >> shift) & 0x0F, 4);
                                diff_len += 1;
                            }
                        }
                        3 => {
                            return Err(MseedError::InvalidSteimCompression(
                                "Steim-2 invalid dnib=11 for nibble=11".into(),
                            ));
                        }
                        _ => unreachable!(),
                    }
                }
                _ => unreachable!(),
            }
        }

        let skip = usize::from(frame_idx == 0);
        for &d in diffs[..diff_len].iter().skip(skip) {
            if out.len() >= sample_count {
                break;
            }
            let prev = out[out.len() - 1];
            out.push(prev.wrapping_add(d));
        }
    }

    if out.len() != sample_count {
        return Err(MseedError::Truncated {
            expected: sample_count,
            actual: out.len(),
        });
    }
    Ok(out)
}

fn decode_geoscope(
    payload: &[u8],
    sample_count: usize,
    encoding: Encoding,
    be: bool,
) -> Result<Vec<f32>, MseedError> {
    let width = if encoding == Encoding::Geoscope24 {
        3
    } else {
        2
    };
    check_len(payload, sample_count, width)?;
    let mut out = Vec::with_capacity(sample_count);

    match encoding {
        Encoding::Geoscope24 => {
            for &chunk in payload[..sample_count * 3].as_chunks::<3>().0 {
                let raw = if be {
                    u32::from_be_bytes([0, chunk[0], chunk[1], chunk[2]])
                } else {
                    u32::from_le_bytes([0, chunk[0], chunk[1], chunk[2]])
                };
                let mut mantissa = raw as i32;
                if raw > 0x007F_FFFF {
                    mantissa -= 0x0100_0000;
                }
                out.push(mantissa as f32);
            }
        }
        Encoding::Geoscope163 | Encoding::Geoscope164 => {
            let gain_mask: u16 = if encoding == Encoding::Geoscope163 {
                0x7000
            } else {
                0xF000
            };
            for &chunk in payload[..sample_count * 2].as_chunks::<2>().0 {
                let sint = if be {
                    u16::from_be_bytes(chunk)
                } else {
                    u16::from_le_bytes(chunk)
                };
                let mantissa = i32::from(sint & 0x0FFF);
                let exponent = u32::from((sint & gain_mask) >> 12);
                let exp2 = 1u64 << exponent;
                let dsample = f64::from(mantissa - 2048) / (exp2 as f64);
                out.push(dsample as f32);
            }
        }
        _ => unreachable!(),
    }

    Ok(out)
}

fn decode_cdsn(payload: &[u8], sample_count: usize, be: bool) -> Result<Vec<i32>, MseedError> {
    check_len(payload, sample_count, 2)?;
    let mut out = Vec::with_capacity(sample_count);
    for &chunk in payload[..sample_count * 2].as_chunks::<2>().0 {
        let sint = if be {
            u16::from_be_bytes(chunk)
        } else {
            u16::from_le_bytes(chunk)
        };
        let mut mantissa = i32::from(sint & 0x3FFF);
        let gainrange = (sint & 0xC000) >> 14;
        let mult = match gainrange {
            0 => 0u32,
            1 => 2,
            2 => 4,
            3 => 7,
            _ => unreachable!(),
        };
        mantissa -= 0x1FFF;
        let sample = ((mantissa as u32).wrapping_shl(mult)) as i32;
        out.push(sample);
    }
    Ok(out)
}

fn decode_sro(payload: &[u8], sample_count: usize, be: bool) -> Result<Vec<i32>, MseedError> {
    check_len(payload, sample_count, 2)?;
    let mut out = Vec::with_capacity(sample_count);
    for &chunk in payload[..sample_count * 2].as_chunks::<2>().0 {
        let sint = if be {
            u16::from_be_bytes(chunk)
        } else {
            u16::from_le_bytes(chunk)
        };
        let mut mantissa = i32::from(sint & 0x0FFF);
        let gainrange = i32::from((sint & 0xF000) >> 12);
        if mantissa > 0x07FF {
            mantissa -= 4096;
        }
        let exponent = -gainrange + 10;
        if !(0..=10).contains(&exponent) {
            return Err(MseedError::InvalidHeader(format!(
                "SRO gain ranging exponent out of range: {exponent}"
            )));
        }
        let sample = mantissa.wrapping_mul(1i32 << (exponent as u32));
        out.push(sample);
    }
    Ok(out)
}

fn decode_dwwssn(payload: &[u8], sample_count: usize, be: bool) -> Result<Vec<i32>, MseedError> {
    check_len(payload, sample_count, 2)?;
    let mut out = Vec::with_capacity(sample_count);
    for &chunk in payload[..sample_count * 2].as_chunks::<2>().0 {
        let sint = if be {
            u16::from_be_bytes(chunk)
        } else {
            u16::from_le_bytes(chunk)
        };
        out.push(i32::from(sint as i16));
    }
    Ok(out)
}
