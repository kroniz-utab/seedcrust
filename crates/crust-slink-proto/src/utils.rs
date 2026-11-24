use crate::error::ProtoError;

/// Sentinel indicating an unset sequence number (matching `SL_UNSETSEQUENCE`).
pub const SL_UNSET_SEQUENCE: u64 = u64::MAX;

/// Sentinel indicating "all data" sequence request (matching `SL_ALLDATASEQUENCE`).
pub const SL_ALL_DATA_SEQUENCE: u64 = u64::MAX - 1;

/// Compute month (`1..=12`) and day-of-month (`1..=31`) from `year` (`1900..=2100`)
/// and day-of-year (`1..=366`), matching `sl_doy2md()`.
pub fn doy_to_md(year: i32, yday: i32) -> Result<(u8, u8), ProtoError> {
    if !(1900..=2100).contains(&year) {
        return Err(ProtoError::InvalidTimestamp(format!(
            "year {year} out of range 1900..=2100"
        )));
    }
    let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    let max_days = if leap { 366 } else { 365 };
    if yday <= 0 || yday > max_days {
        return Err(ProtoError::InvalidTimestamp(format!(
            "day-of-year {yday} out of range 1..={max_days}"
        )));
    }

    let mut days = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if leap {
        days[1] += 1;
    }

    let mut rem = yday;
    for (idx, &mdays) in days.iter().enumerate() {
        rem -= mdays;
        if rem <= 0 {
            let month = (idx + 1) as u8;
            let mday = (mdays + rem) as u8;
            return Ok((month, mday));
        }
    }

    Err(ProtoError::InvalidTimestamp(format!(
        "failed to resolve day-of-year {yday} in {year}"
    )))
}

/// Convert comma-delimited or ISO-8601 date-time string to ISO-8601 UTC (`YYYY-MM-DDThh:mm:ss[.fff]Z`),
/// matching `sl_isodatetime()` semantics.
pub fn to_iso_datetime(datetime: &str) -> Result<String, ProtoError> {
    let mut out = String::with_capacity(datetime.len() + 1);
    let mut delims = 0usize;

    for b in datetime.bytes() {
        if b.is_ascii_digit() {
            out.push(b as char);
        } else if matches!(b, b'-' | b'T' | b':' | b'.' | b'Z') {
            delims += 1;
            out.push(b as char);
        } else if b == b',' {
            delims += 1;
            let mapped = match delims {
                1 | 2 => '-',
                3 => 'T',
                4 | 5 => ':',
                6 => '.',
                _ => {
                    return Err(ProtoError::InvalidTimestamp(format!(
                        "too many comma delimiters in '{datetime}'"
                    )));
                }
            };
            out.push(mapped);
        } else {
            return Err(ProtoError::InvalidTimestamp(format!(
                "invalid character '{}' in '{datetime}'",
                b as char
            )));
        }
    }

    if delims >= 3 && !out.ends_with('Z') {
        out.push('Z');
    }

    Ok(out)
}

/// Convert ISO-8601 or comma-delimited date-time string to legacy SeedLink `YYYY,MM,DD,hh,mm,ss`
/// format (truncating any fractional seconds and trailing `'Z'`), matching `sl_commadatetime()`.
pub fn to_comma_datetime(datetime: &str) -> Result<String, ProtoError> {
    let bytes = datetime.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut delims = 0usize;

    for (idx, &b) in bytes.iter().enumerate() {
        let mapped = if b.is_ascii_digit() {
            b as char
        } else if matches!(b, b',' | b'-' | b'T' | b':' | b'.') {
            delims += 1;
            ','
        } else if b == b'Z' && idx + 1 == bytes.len() {
            break;
        } else {
            return Err(ProtoError::InvalidTimestamp(format!(
                "invalid character '{}' in '{datetime}'",
                b as char
            )));
        };

        if delims >= 6 {
            break;
        }
        out.push(mapped);
    }

    Ok(out)
}

/// Convert a SeedLink v3 selector (`[!][--][LL]CCC[.T]`) into a v4 selector (`[!][LL|_]_B_S_SS[.T]`),
/// matching `sl_v3to4selector()`.
pub fn v3_to_v4_selector(selector: &str) -> Result<String, ProtoError> {
    let mut rest = selector;
    let negated = if let Some(stripped) = rest.strip_prefix('!') {
        rest = stripped;
        true
    } else {
        false
    };

    let mut empty_location = false;
    while let Some(stripped) = rest.strip_prefix('-') {
        rest = stripped;
        empty_location = true;
    }

    let (stream_id, type_suffix) = match rest.find('.') {
        Some(dot) => (&rest[..dot], &rest[dot..]),
        None => (rest, ""),
    };

    for b in stream_id.bytes() {
        if !b.is_ascii_alphanumeric() && b != b'?' && b != b'*' {
            return Err(ProtoError::InvalidSelector(format!(
                "invalid v3 selector character '{}' in '{selector}'",
                b as char
            )));
        }
    }

    let sb = stream_id.as_bytes();
    let prefix = if negated { "!" } else { "" };

    match sb.len() {
        3 => {
            let loc = if empty_location { "" } else { "*" };
            Ok(format!(
                "{prefix}{loc}_{}_{}_{}{type_suffix}",
                sb[0] as char, sb[1] as char, sb[2] as char
            ))
        }
        4 => Ok(format!(
            "{prefix}{}_{}_{}_{}{type_suffix}",
            sb[0] as char, sb[1] as char, sb[2] as char, sb[3] as char
        )),
        5 => Ok(format!(
            "{prefix}{}{}_{}_{}_{}{type_suffix}",
            sb[0] as char, sb[1] as char, sb[2] as char, sb[3] as char, sb[4] as char
        )),
        _ => Err(ProtoError::InvalidSelector(format!(
            "cannot convert v3 selector '{selector}' to v4"
        ))),
    }
}

/// Mask a 64-bit [`Sequence`](u64) into a 24-bit SeedLink v3 wire sequence (`seq & 0xFF_FFFF`).
#[inline]
pub const fn v3_wire_seq(seq: u64) -> u32 {
    (seq & 0x00FF_FFFF) as u32
}

/// Format a 64-bit sequence number as 6 uppercase ASCII hex digits for SeedLink v3 frames/commands.
pub fn format_v3_seq(seq: u64) -> [u8; 6] {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let masked = v3_wire_seq(seq);
    [
        HEX[((masked >> 20) & 0xF) as usize],
        HEX[((masked >> 16) & 0xF) as usize],
        HEX[((masked >> 12) & 0xF) as usize],
        HEX[((masked >> 8) & 0xF) as usize],
        HEX[((masked >> 4) & 0xF) as usize],
        HEX[(masked & 0xF) as usize],
    ]
}

/// Strictly parse a 6-digit SeedLink v3 hex sequence number (rejecting signs/whitespace).
pub fn parse_v3_seq(bytes: &[u8]) -> Result<u32, ProtoError> {
    if bytes.len() != 6 || !bytes.iter().all(|b| b.is_ascii_hexdigit()) {
        return Err(ProtoError::InvalidSequence(format!(
            "expected 6 hex digits, got {:?}",
            String::from_utf8_lossy(bytes)
        )));
    }
    let s = std::str::from_utf8(bytes)
        .map_err(|_| ProtoError::InvalidSequence("non-UTF-8 v3 sequence".into()))?;
    u32::from_str_radix(s, 16)
        .map_err(|e| ProtoError::InvalidSequence(format!("invalid v3 hex sequence '{s}': {e}")))
}

/// Strictly parse a SeedLink v4 64-bit decimal sequence number (rejecting signs/whitespace).
pub fn parse_v4_seq(s: &str) -> Result<u64, ProtoError> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ProtoError::InvalidSequence(format!(
            "expected unsigned decimal integer, got '{s}'"
        )));
    }
    s.parse::<u64>()
        .map_err(|e| ProtoError::InvalidSequence(format!("invalid v4 sequence '{s}': {e}")))
}
