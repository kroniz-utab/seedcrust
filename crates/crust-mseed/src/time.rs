use std::fmt;
use std::path::Path;
use std::str::FromStr;
use std::sync::{OnceLock, RwLock};

use serde::{Deserialize, Serialize};

use crate::error::MseedError;

/// Nanoseconds per second (`NSTMODULUS` in `libmseed`).
pub const NSTMODULUS: i64 = 1_000_000_000;

/// Seconds between NTP epoch (1900-01-01) and Unix/POSIX epoch (1970-01-01).
const NTP_POSIX_EPOCH_DELTA: i64 = 2_208_988_800;

const MONTH_DAYS: [i32; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
const MONTH_DAYS_LEAP: [i32; 12] = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
const JULIAN_DAYS_BY_MONTH: [[i32; 12]; 2] = [
    [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334],
    [0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335],
];

const DAYS_IN_GREGORIAN_CYCLE: i64 = 365 * 400 + 100 - 4 + 1;
const CHEAT_DAYS: i64 = 1_199_145_600 / 86_400; // 2008-01-01
const CHEAT_YEARS: i64 = 108;

/// Single IERS leap-second transition entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeapSecondEntry {
    /// Instant of leap second as nanoseconds since Unix epoch.
    pub leapsecond: NsTime,
    /// TAI - UTC difference in seconds after this transition.
    pub tai_delta: i32,
}

/// Embedded IERS leap-second table from `libmseed 3.1.11` (`genutils.c`, valid through 2023+).
pub const EMBEDDED_LEAP_SECONDS: &[LeapSecondEntry] = &[
    LeapSecondEntry {
        leapsecond: NsTime((2_272_060_800 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 10,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_287_785_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 11,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_303_683_200 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 12,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_335_219_200 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 13,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_366_755_200 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 14,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_398_291_200 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 15,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_429_913_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 16,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_461_449_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 17,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_492_985_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 18,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_524_521_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 19,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_571_782_400 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 20,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_603_318_400 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 21,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_634_854_400 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 22,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_698_012_800 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 23,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_776_982_400 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 24,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_840_140_800 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 25,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_871_676_800 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 26,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_918_937_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 27,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_950_473_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 28,
    },
    LeapSecondEntry {
        leapsecond: NsTime((2_982_009_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 29,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_029_443_200 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 30,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_076_704_000 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 31,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_124_137_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 32,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_345_062_400 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 33,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_439_756_800 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 34,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_550_089_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 35,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_644_697_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 36,
    },
    LeapSecondEntry {
        leapsecond: NsTime((3_692_217_600 - NTP_POSIX_EPOCH_DELTA) * NSTMODULUS),
        tai_delta: 37,
    },
];

/// Table of leap-second transitions used for span and TAI-UTC calculations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeapSecondTable {
    entries: Vec<LeapSecondEntry>,
}

impl Default for LeapSecondTable {
    fn default() -> Self {
        Self::embedded()
    }
}

impl LeapSecondTable {
    /// Return the built-in IERS leap-second table matching `libmseed 3.1.11`.
    pub fn embedded() -> Self {
        Self {
            entries: EMBEDDED_LEAP_SECONDS.to_vec(),
        }
    }

    /// Construct from custom entries (sorted by `leapsecond`).
    pub fn from_entries(mut entries: Vec<LeapSecondEntry>) -> Self {
        entries.sort_by_key(|e| e.leapsecond);
        Self { entries }
    }

    /// Parse an NTP/IERS leap-second file (RFC 8633 section 3.7 format).
    pub fn parse(content: &str) -> Result<Self, MseedError> {
        let mut entries = Vec::new();
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let mut cols = trimmed.split_whitespace();
            let ntp_str = cols.next().ok_or_else(|| {
                MseedError::LeapSecondParse(format!("missing NTP timestamp in line {line:?}"))
            })?;
            let tai_str = cols.next().ok_or_else(|| {
                MseedError::LeapSecondParse(format!("missing TAI delta in line {line:?}"))
            })?;
            let ntp_sec: i64 = ntp_str.parse().map_err(|e| {
                MseedError::LeapSecondParse(format!("invalid NTP timestamp {ntp_str:?}: {e}"))
            })?;
            let tai_delta: i32 = tai_str.parse().map_err(|e| {
                MseedError::LeapSecondParse(format!("invalid TAI delta {tai_str:?}: {e}"))
            })?;
            let unix_sec = ntp_sec
                .checked_sub(NTP_POSIX_EPOCH_DELTA)
                .ok_or_else(|| MseedError::LeapSecondParse("NTP timestamp underflow".into()))?;
            let ns = unix_sec
                .checked_mul(NSTMODULUS)
                .ok_or_else(|| MseedError::LeapSecondParse("leap-second ns overflow".into()))?;
            entries.push(LeapSecondEntry {
                leapsecond: NsTime(ns),
                tai_delta,
            });
        }
        if entries.is_empty() {
            return Err(MseedError::LeapSecondParse(
                "leap-second file contained zero entries".into(),
            ));
        }
        Ok(Self::from_entries(entries))
    }

    /// Load a leap-second file from disk.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, MseedError> {
        let raw = std::fs::read_to_string(path.as_ref()).map_err(|e| {
            MseedError::LeapSecondParse(format!(
                "cannot read leap-second file {}: {e}",
                path.as_ref().display()
            ))
        })?;
        Self::parse(&raw)
    }

    /// Slice of leap-second transitions in ascending chronological order.
    pub fn entries(&self) -> &[LeapSecondEntry] {
        &self.entries
    }

    /// Return the TAI-UTC offset in seconds at `instant`, or `None` if before 1972-01-01.
    pub fn tai_utc_offset(&self, instant: NsTime) -> Option<i32> {
        let mut current = None;
        for entry in &self.entries {
            if instant >= entry.leapsecond {
                current = Some(entry.tai_delta);
            } else {
                break;
            }
        }
        current
    }
}

static GLOBAL_LEAP_SECONDS: OnceLock<RwLock<LeapSecondTable>> = OnceLock::new();

fn global_table_lock() -> &'static RwLock<LeapSecondTable> {
    GLOBAL_LEAP_SECONDS.get_or_init(|| {
        let initial = std::env::var("LIBMSEED_LEAPSECOND_FILE")
            .ok()
            .filter(|s| !s.is_empty())
            .and_then(|path| LeapSecondTable::from_file(path).ok())
            .unwrap_or_else(LeapSecondTable::embedded);
        RwLock::new(initial)
    })
}

/// Load a leap-second override file into the global table used by default [`NsTime`] helpers.
pub fn load_leap_seconds_file(path: impl AsRef<Path>) -> Result<usize, MseedError> {
    let table = LeapSecondTable::from_file(path)?;
    let count = table.entries().len();
    let mut guard = global_table_lock()
        .write()
        .map_err(|_| MseedError::LeapSecondParse("global leap-second lock poisoned".into()))?;
    *guard = table;
    Ok(count)
}

/// Load a leap-second override file from the path stored in environment variable `env_var`
/// (typically `"LIBMSEED_LEAPSECOND_FILE"`). Returns `Ok(None)` if unset.
pub fn load_leap_seconds_from_env(env_var: &str) -> Result<Option<usize>, MseedError> {
    match std::env::var(env_var) {
        Ok(path) if !path.is_empty() => load_leap_seconds_file(path).map(Some),
        _ => Ok(None),
    }
}

/// Calendar breakdown `(year, month, day, hour, minute, second, nanosecond)`.
pub type YmdHmsNs = (i32, u8, u8, u8, u8, u8, u32);

/// Leap-second-aware UTC instant measured in signed nanoseconds since the Unix epoch (`1970-01-01T00:00:00Z`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NsTime(pub i64);

/// Time string formatting style (matching `libmseed` `ms_timeformat_t`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeFormat {
    IsoMonthDay,
    IsoMonthDayZ,
    IsoMonthDaySpace,
    IsoMonthDaySpaceZ,
    SeedOrdinal,
    UnixEpoch,
    NanosecondEpoch,
}

/// Subsecond formatting granularity (matching `libmseed` `ms_subseconds_t`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subseconds {
    None,
    Micro,
    Nano,
    MicroNone,
    NanoNone,
    NanoMicro,
    NanoMicroNone,
}

impl NsTime {
    /// Sentinel value matching `libmseed` `NSTERROR` (`1902-01-01T00:00:00Z`).
    pub const ERROR: Self = Self(-2_145_916_800_000_000_000);
    /// Sentinel value matching `libmseed` `NSTUNSET`.
    pub const UNSET: Self = Self(-2_145_916_799_999_999_999);

    /// Raw signed nanoseconds since Unix epoch.
    pub const fn as_nanos(self) -> i64 {
        self.0
    }

    /// Construct from Unix epoch seconds and nanoseconds.
    pub fn from_unix_secs(secs: i64, nsec: u32) -> Result<Self, MseedError> {
        if nsec >= NSTMODULUS as u32 {
            return Err(MseedError::InvalidTime(format!(
                "nanoseconds {nsec} out of range 0..999999999"
            )));
        }
        let ns = secs
            .checked_mul(NSTMODULUS)
            .and_then(|s| s.checked_add(i64::from(nsec)))
            .ok_or_else(|| MseedError::InvalidTime("nanosecond timestamp overflow".into()))?;
        Ok(Self(ns))
    }

    /// Construct from year, day-of-year (`1..=366`), hour, minute, second (`0..=60`), nanosecond.
    pub fn from_yday_hms_ns(
        year: i32,
        yday: i32,
        hour: u8,
        min: u8,
        sec: u8,
        nsec: u32,
    ) -> Result<Self, MseedError> {
        if !(1678..=2262).contains(&year) {
            return Err(MseedError::InvalidTime(format!(
                "year {year} out of range 1678..=2262"
            )));
        }
        let max_yday = if is_leap_year(year) { 366 } else { 365 };
        if !(1..=max_yday).contains(&yday) {
            return Err(MseedError::InvalidTime(format!(
                "day-of-year {yday} out of range for year {year}"
            )));
        }
        if hour > 23 {
            return Err(MseedError::InvalidTime(format!("hour {hour} > 23")));
        }
        if min > 59 {
            return Err(MseedError::InvalidTime(format!("minute {min} > 59")));
        }
        if sec > 60 {
            return Err(MseedError::InvalidTime(format!("second {sec} > 60")));
        }
        if nsec >= NSTMODULUS as u32 {
            return Err(MseedError::InvalidTime(format!(
                "nanosecond {nsec} > 999999999"
            )));
        }
        time_to_nstime_unchecked(year, yday, hour, min, sec, nsec)
    }

    /// Construct from calendar `(year, month, day, hour, min, sec, nsec)`.
    pub fn from_ymd_hms_ns(
        year: i32,
        month: u8,
        mday: u8,
        hour: u8,
        min: u8,
        sec: u8,
        nsec: u32,
    ) -> Result<Self, MseedError> {
        let yday = md_to_doy(year, month, mday)?;
        Self::from_yday_hms_ns(year, yday, hour, min, sec, nsec)
    }

    /// Decompose into `(year, yday, hour, min, sec, nsec)` matching `ms_nstime2time`.
    pub fn to_yday_hms_ns(self) -> Result<(i32, u16, u8, u8, u8, u32), MseedError> {
        let (isec, ifract) = split_epoch_ns(self.0);
        let tm = gmtime64(isec)?;
        Ok((tm.year, tm.yday + 1, tm.hour, tm.min, tm.sec, ifract))
    }

    /// Decompose into `(year, month, mday, hour, min, sec, nsec)`.
    pub fn to_ymd_hms_ns(self) -> Result<YmdHmsNs, MseedError> {
        let (isec, ifract) = split_epoch_ns(self.0);
        let tm = gmtime64(isec)?;
        Ok((
            tm.year,
            tm.mon + 1,
            tm.mday,
            tm.hour,
            tm.min,
            tm.sec,
            ifract,
        ))
    }

    /// Parse ISO-8601 (`YYYY-MM-DDTHH:MM:SS.fffffffffZ`), ISO ordinal (`YYYY-DDD...`),
    /// SEED ordinal (`YYYY,DDD,HH:MM:SS.fffffffff`), or Unix epoch string.
    pub fn parse_str(input: &str) -> Result<Self, MseedError> {
        let s = input.trim();
        if s.is_empty() {
            return Err(MseedError::InvalidTime("empty time string".into()));
        }
        let s_no_z = s.strip_suffix(['Z', 'z']).unwrap_or(s);

        // Check if pure number-like epoch (and not 4-digit year without sign)
        if is_epoch_number(s_no_z) && (s_no_z.len() != 4 || s_no_z.starts_with(['+', '-'])) {
            return parse_epoch_str(s_no_z);
        }

        // Split fractional seconds if present
        let (main_part, nsec) = match s_no_z.split_once('.') {
            Some((head, frac)) => (head, parse_frac_nsec(frac)?),
            None => (s_no_z, 0u32),
        };

        // Split date and time on 'T', 't', or ' '
        let (date_part, time_part) = match main_part.split_once(['T', 't', ' ']) {
            Some((d, t)) => (d, Some(t)),
            None => (main_part, None),
        };

        let (year, yday, trailing_time) = if date_part.contains(',') {
            let mut segs = date_part.split(',');
            let y: i32 = parse_int(segs.next(), "year")?;
            let d: i32 = match segs.next() {
                Some(v) => parse_int(Some(v), "yday")?,
                None => 1,
            };
            let rest: Vec<&str> = segs.collect();
            (y, d, if rest.is_empty() { None } else { Some(rest) })
        } else if date_part.contains(['-', '/']) {
            let parts: Vec<&str> = date_part.split(['-', '/']).collect();
            match parts.as_slice() {
                [y_s, m_s, d_s] => {
                    let y: i32 = parse_int(Some(*y_s), "year")?;
                    let m: u8 = parse_int(Some(*m_s), "month")?;
                    let d: u8 = parse_int(Some(*d_s), "day")?;
                    let yd = md_to_doy(y, m, d)?;
                    (y, yd, None)
                }
                [y_s, yd_s] => {
                    let y: i32 = parse_int(Some(*y_s), "year")?;
                    let yd: i32 = parse_int(Some(*yd_s), "yday")?;
                    (y, yd, None)
                }
                _ => {
                    return Err(MseedError::InvalidTime(format!(
                        "unrecognized date format in {input:?}"
                    )));
                }
            }
        } else if date_part.len() == 4 {
            let y: i32 = parse_int(Some(date_part), "year")?;
            (y, 1, None)
        } else {
            return Err(MseedError::InvalidTime(format!(
                "unrecognized time string {input:?}"
            )));
        };

        let (hour, min, sec) = if let Some(tp) = time_part {
            parse_hms(tp)?
        } else if let Some(cols) = trailing_time {
            if cols.len() == 1 && cols[0].contains(':') {
                parse_hms(cols[0])?
            } else {
                let h = cols
                    .first()
                    .map(|v| parse_int(Some(*v), "hour"))
                    .transpose()?
                    .unwrap_or(0);
                let m = cols
                    .get(1)
                    .map(|v| parse_int(Some(*v), "minute"))
                    .transpose()?
                    .unwrap_or(0);
                let sc = cols
                    .get(2)
                    .map(|v| parse_int(Some(*v), "second"))
                    .transpose()?
                    .unwrap_or(0);
                if cols.len() > 3 {
                    return Err(MseedError::InvalidTime(format!(
                        "too many time fields in {input:?}"
                    )));
                }
                (h, m, sc)
            }
        } else {
            (0, 0, 0)
        };

        Self::from_yday_hms_ns(year, yday, hour, min, sec, nsec)
    }

    /// Format using the specified [`TimeFormat`] and [`Subseconds`] precision.
    pub fn format(self, format: TimeFormat, subseconds: Subseconds) -> Result<String, MseedError> {
        if self == Self::ERROR {
            return Ok("ERROR".into());
        }
        if self == Self::UNSET {
            return Ok("UNSET".into());
        }
        if format == TimeFormat::NanosecondEpoch {
            return Ok(self.0.to_string());
        }

        let (isec, nanosec) = split_epoch_ns(self.0);
        let raw_isec = self.0 / NSTMODULUS;
        let raw_nsec = (self.0 - raw_isec * NSTMODULUS).unsigned_abs() as u32;
        let microsec = nanosec / 1_000;
        let submicro = nanosec - microsec * 1_000;

        let precision = match subseconds {
            Subseconds::None => 0,
            Subseconds::Micro => 6,
            Subseconds::Nano => 9,
            Subseconds::MicroNone => {
                if microsec == 0 {
                    0
                } else {
                    6
                }
            }
            Subseconds::NanoNone => {
                if nanosec == 0 {
                    0
                } else {
                    9
                }
            }
            Subseconds::NanoMicro => {
                if submicro == 0 {
                    6
                } else {
                    9
                }
            }
            Subseconds::NanoMicroNone => {
                if nanosec == 0 {
                    0
                } else if submicro == 0 {
                    6
                } else {
                    9
                }
            }
        };

        if format == TimeFormat::UnixEpoch {
            return Ok(match precision {
                0 => format!("{raw_isec}"),
                6 => format!("{raw_isec}.{:06}", raw_nsec / 1_000),
                _ => format!("{raw_isec}.{:09}", raw_nsec),
            });
        }

        let tm = gmtime64(isec)?;
        let frac = match precision {
            0 => String::new(),
            6 => format!(".{microsec:06}"),
            _ => format!(".{nanosec:09}"),
        };

        Ok(match format {
            TimeFormat::IsoMonthDay => format!(
                "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{frac}",
                tm.year,
                tm.mon + 1,
                tm.mday,
                tm.hour,
                tm.min,
                tm.sec
            ),
            TimeFormat::IsoMonthDayZ => format!(
                "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{frac}Z",
                tm.year,
                tm.mon + 1,
                tm.mday,
                tm.hour,
                tm.min,
                tm.sec
            ),
            TimeFormat::IsoMonthDaySpace => format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}{frac}",
                tm.year,
                tm.mon + 1,
                tm.mday,
                tm.hour,
                tm.min,
                tm.sec
            ),
            TimeFormat::IsoMonthDaySpaceZ => format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}{frac}Z",
                tm.year,
                tm.mon + 1,
                tm.mday,
                tm.hour,
                tm.min,
                tm.sec
            ),
            TimeFormat::SeedOrdinal => format!(
                "{:04},{:03},{:02}:{:02}:{:02}{frac}",
                tm.year,
                tm.yday + 1,
                tm.hour,
                tm.min,
                tm.sec
            ),
            TimeFormat::UnixEpoch | TimeFormat::NanosecondEpoch => unreachable!(),
        })
    }

    /// Parse a 10-byte SEED `BTIME` structure (`None` when `year == 0`, matching `NSTUNSET`).
    pub fn from_btime(bytes: &[u8; 10], big_endian: bool) -> Result<Option<Self>, MseedError> {
        let year = read_u16([bytes[0], bytes[1]], big_endian);
        if year == 0 {
            return Ok(None);
        }
        let yday = read_u16([bytes[2], bytes[3]], big_endian);
        let hour = bytes[4];
        let min = bytes[5];
        let sec = bytes[6];
        let fsec = read_u16([bytes[8], bytes[9]], big_endian);
        if fsec > 9_999 {
            return Err(MseedError::InvalidTime(format!("BTIME fsec {fsec} > 9999")));
        }
        let nsec = u32::from(fsec) * 100_000;
        Self::from_yday_hms_ns(i32::from(year), i32::from(yday), hour, min, sec, nsec).map(Some)
    }

    /// Encode into a 10-byte SEED `BTIME` structure plus B1001 microsecond offset (`-50..=49`),
    /// matching `libmseed`'s `nstime2fsec_usec_offset`.
    pub fn to_btime_with_usec(self, big_endian: bool) -> Result<([u8; 10], i8), MseedError> {
        let (sec_time, fsec, usec_offset) = split_fsec_usec_offset(self.0);
        let (year, yday, hour, min, sec, _) = sec_time.to_yday_hms_ns()?;
        let year_u16 = u16::try_from(year)
            .map_err(|_| MseedError::InvalidTime(format!("year {year} out of BTIME u16 range")))?;
        let mut out = [0u8; 10];
        let y_bytes = write_u16(year_u16, big_endian);
        let d_bytes = write_u16(yday, big_endian);
        let f_bytes = write_u16(fsec, big_endian);
        out[0..2].copy_from_slice(&y_bytes);
        out[2..4].copy_from_slice(&d_bytes);
        out[4] = hour;
        out[5] = min;
        out[6] = sec;
        out[7] = 0;
        out[8..10].copy_from_slice(&f_bytes);
        Ok((out, usec_offset))
    }

    /// Compute the time of sample at `offset` using the global leap-second table (`ms_sampletime`).
    pub fn sample_time(self, offset: i64, samprate: f64) -> Self {
        match global_table_lock().read() {
            Ok(guard) => self.sample_time_with(offset, samprate, &guard),
            Err(_) => self.sample_time_with(offset, samprate, &LeapSecondTable::embedded()),
        }
    }

    /// Compute the time of sample at `offset` using an explicit [`LeapSecondTable`].
    pub fn sample_time_with(self, offset: i64, samprate: f64, table: &LeapSecondTable) -> Self {
        let mut span: i64 = 0;
        if offset > 0 {
            if samprate > 0.0 {
                span = ((offset as f64 / samprate * NSTMODULUS as f64) + 0.5) as i64;
            } else if samprate < 0.0 {
                span = ((offset as f64 * -samprate * NSTMODULUS as f64) + 0.5) as i64;
            }
        }

        let end_threshold = self.0.saturating_add(span).saturating_sub(NSTMODULUS);
        for entry in table.entries() {
            if entry.leapsecond > self && entry.leapsecond.0 <= end_threshold {
                span = span.saturating_sub(NSTMODULUS);
                break;
            }
        }

        Self(self.0.saturating_add(span))
    }
}

impl fmt::Display for NsTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.format(TimeFormat::IsoMonthDayZ, Subseconds::NanoMicroNone) {
            Ok(s) => f.write_str(&s),
            Err(_) => write!(f, "{}", self.0),
        }
    }
}

impl FromStr for NsTime {
    type Err = MseedError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_str(s)
    }
}

pub(crate) fn split_fsec_usec_offset(nstime: i64) -> (NsTime, u16, i8) {
    let usec_time = (nstime + if nstime >= 0 { 500 } else { -500 }) / 1_000 * 1_000;
    let total_usec = usec_time / 1_000;
    let mut total_fsec = usec_time / 100_000;
    let mut usec_offset = (total_usec - total_fsec * 100) as i8;

    if usec_offset > 49 {
        total_fsec += 1;
        usec_offset -= 100;
    } else if usec_offset < -50 {
        total_fsec -= 1;
        usec_offset += 100;
    }

    let mut fsec_rem = total_fsec % 10_000;
    let mut seconds = total_fsec / 10_000;
    if fsec_rem < 0 {
        fsec_rem += 10_000;
        seconds -= 1;
    }
    (NsTime(seconds * NSTMODULUS), fsec_rem as u16, usec_offset)
}

fn read_u16(b: [u8; 2], big_endian: bool) -> u16 {
    if big_endian {
        u16::from_be_bytes(b)
    } else {
        u16::from_le_bytes(b)
    }
}

fn write_u16(v: u16, big_endian: bool) -> [u8; 2] {
    if big_endian {
        v.to_be_bytes()
    } else {
        v.to_le_bytes()
    }
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn is_leap_since_1900(y: i64) -> usize {
    let full = y + 1900;
    usize::from((full % 400 == 0) || (full % 4 == 0 && full % 100 != 0))
}

fn md_to_doy(year: i32, month: u8, mday: u8) -> Result<i32, MseedError> {
    if !(1678..=2262).contains(&year) {
        return Err(MseedError::InvalidTime(format!("year {year} out of range")));
    }
    if !(1..=12).contains(&month) {
        return Err(MseedError::InvalidTime(format!(
            "month {month} out of range"
        )));
    }
    let days = if is_leap_year(year) {
        &MONTH_DAYS_LEAP
    } else {
        &MONTH_DAYS
    };
    let max_day = days[usize::from(month - 1)];
    if mday == 0 || i32::from(mday) > max_day {
        return Err(MseedError::InvalidTime(format!(
            "day-of-month {mday} out of range for {year}-{month:02}"
        )));
    }
    let mut yday = i32::from(mday);
    for d in &days[..usize::from(month - 1)] {
        yday += *d;
    }
    Ok(yday)
}

fn time_to_nstime_unchecked(
    year: i32,
    yday: i32,
    hour: u8,
    min: u8,
    sec: u8,
    nsec: u32,
) -> Result<NsTime, MseedError> {
    let shortyear = year - 1900;
    let a4 = (shortyear >> 2) + 475 - i32::from((shortyear & 3) == 0);
    let a100 = a4 / 25 - i32::from(a4 % 25 < 0);
    let a400 = a100 >> 2;
    let intervening_leap_days = (a4 - 492) - (a100 - 19) + (a400 - 4);
    let days = 365 * (shortyear - 70) + intervening_leap_days + (yday - 1);
    let secs = 60i64 * (60i64 * (24i64 * i64::from(days) + i64::from(hour)) + i64::from(min))
        + i64::from(sec);
    let ns = secs
        .checked_mul(NSTMODULUS)
        .and_then(|v| v.checked_add(i64::from(nsec)))
        .ok_or_else(|| MseedError::InvalidTime("timestamp overflows i64 nanoseconds".into()))?;
    Ok(NsTime(ns))
}

fn split_epoch_ns(nstime: i64) -> (i64, u32) {
    let mut isec = nstime / NSTMODULUS;
    let mut ifract = nstime - isec * NSTMODULUS;
    if nstime < 0 && ifract != 0 {
        isec -= 1;
        ifract += NSTMODULUS;
    }
    (isec, ifract as u32)
}

struct GmTime {
    year: i32,
    mon: u8,
    mday: u8,
    yday: u16,
    hour: u8,
    min: u8,
    sec: u8,
}

fn gmtime64(in_time: i64) -> Result<GmTime, MseedError> {
    let mut t = in_time;
    let mut v_sec = (t % 60) as i32;
    t /= 60;
    let mut v_min = (t % 60) as i32;
    t /= 60;
    let mut v_hour = (t % 24) as i32;
    let mut v_tday = t / 24;

    if v_sec < 0 {
        v_min -= 1;
        v_sec += 60;
    }
    if v_min < 0 {
        v_hour -= 1;
        v_min += 60;
    }
    if v_hour < 0 {
        v_tday -= 1;
        v_hour += 24;
    }

    let mut m = v_tday;
    let mut year: i64 = 70;

    if m >= CHEAT_DAYS {
        year = CHEAT_YEARS;
        m -= CHEAT_DAYS;
    }

    let leap: usize;
    let v_mon: usize = if m >= 0 {
        let cycles = m / DAYS_IN_GREGORIAN_CYCLE;
        if cycles != 0 {
            m -= cycles * DAYS_IN_GREGORIAN_CYCLE;
            year += cycles * 400;
        }
        let mut l = is_leap_since_1900(year);
        while m >= i64::from(365 + l as i32) {
            m -= i64::from(365 + l as i32);
            year += 1;
            l = is_leap_since_1900(year);
        }
        leap = l;
        let mdays = if leap == 1 {
            &MONTH_DAYS_LEAP
        } else {
            &MONTH_DAYS
        };
        let mut mon = 0usize;
        while m >= i64::from(mdays[mon]) {
            m -= i64::from(mdays[mon]);
            mon += 1;
        }
        mon
    } else {
        year -= 1;
        let cycles = (m / DAYS_IN_GREGORIAN_CYCLE) + 1;
        if cycles != 0 {
            m -= cycles * DAYS_IN_GREGORIAN_CYCLE;
            year += cycles * 400;
        }
        let mut l = is_leap_since_1900(year);
        while m < -i64::from(365 + l as i32) {
            m += i64::from(365 + l as i32);
            year -= 1;
            l = is_leap_since_1900(year);
        }
        leap = l;
        let mdays = if leap == 1 {
            &MONTH_DAYS_LEAP
        } else {
            &MONTH_DAYS
        };
        let mut mon = 11usize;
        while m < -i64::from(mdays[mon]) {
            m += i64::from(mdays[mon]);
            mon -= 1;
        }
        m += i64::from(mdays[mon]);
        mon
    };

    let full_year = i32::try_from(year + 1900)
        .map_err(|_| MseedError::InvalidTime("year out of i32 range".into()))?;
    let mday = (m + 1) as u8;
    let yday = (JULIAN_DAYS_BY_MONTH[leap][v_mon] + m as i32) as u16;
    Ok(GmTime {
        year: full_year,
        mon: v_mon as u8,
        mday,
        yday,
        hour: v_hour as u8,
        min: v_min as u8,
        sec: v_sec as u8,
    })
}

fn is_epoch_number(s: &str) -> bool {
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    if body.is_empty() {
        return false;
    }
    let mut seen_dot = false;
    let mut seen_digit = false;
    for b in body.bytes() {
        if b.is_ascii_digit() {
            seen_digit = true;
        } else if b == b'.' && !seen_dot {
            seen_dot = true;
        } else {
            return false;
        }
    }
    seen_digit
}

fn parse_epoch_str(s: &str) -> Result<NsTime, MseedError> {
    let (neg, body) = if let Some(b) = s.strip_prefix('-') {
        (true, b)
    } else if let Some(b) = s.strip_prefix('+') {
        (false, b)
    } else {
        (false, s)
    };
    let (sec_str, frac_str) = body.split_once('.').unwrap_or((body, ""));
    let sec: i64 = if sec_str.is_empty() {
        0
    } else {
        sec_str
            .parse()
            .map_err(|e| MseedError::InvalidTime(format!("invalid epoch seconds {s:?}: {e}")))?
    };
    let nsec = if frac_str.is_empty() {
        0
    } else {
        parse_frac_nsec(frac_str)?
    };
    let abs_ns = sec
        .checked_mul(NSTMODULUS)
        .and_then(|v| v.checked_add(i64::from(nsec)))
        .ok_or_else(|| MseedError::InvalidTime("epoch timestamp overflow".into()))?;
    Ok(NsTime(if neg { -abs_ns } else { abs_ns }))
}

fn parse_frac_nsec(frac: &str) -> Result<u32, MseedError> {
    if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return Err(MseedError::InvalidTime(format!(
            "invalid fractional seconds {frac:?}"
        )));
    }
    // Truncate/pad to 9 digits (matching nanosecond precision; round 10th digit if >=5 like C +0.5)
    let mut digits = [b'0'; 9];
    for (i, b) in frac.bytes().take(9).enumerate() {
        digits[i] = b;
    }
    let s = std::str::from_utf8(&digits).map_err(|_| MseedError::InvalidTime("utf8".into()))?;
    let mut nsec: u32 = s
        .parse()
        .map_err(|_| MseedError::InvalidTime(format!("invalid fractional {frac:?}")))?;
    if frac.as_bytes().get(9).is_some_and(|&b| b >= b'5') && nsec < 999_999_999 {
        nsec += 1;
    }
    Ok(nsec)
}

fn parse_hms(s: &str) -> Result<(u8, u8, u8), MseedError> {
    let parts: Vec<&str> = s.split([':', '-', '/']).collect();
    if parts.is_empty() || parts.len() > 3 {
        return Err(MseedError::InvalidTime(format!(
            "invalid time-of-day {s:?}"
        )));
    }
    let h: u8 = parse_int(Some(parts[0]), "hour")?;
    let m: u8 = parts
        .get(1)
        .map(|v| parse_int(Some(*v), "minute"))
        .transpose()?
        .unwrap_or(0);
    let sc: u8 = parts
        .get(2)
        .map(|v| parse_int(Some(*v), "second"))
        .transpose()?
        .unwrap_or(0);
    Ok((h, m, sc))
}

fn parse_int<T: FromStr>(val: Option<&str>, label: &str) -> Result<T, MseedError> {
    let s = val.ok_or_else(|| MseedError::InvalidTime(format!("missing {label}")))?;
    if s.is_empty()
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'+' || b == b'-')
    {
        return Err(MseedError::InvalidTime(format!("invalid {label}: {s:?}")));
    }
    s.parse::<T>()
        .map_err(|_| MseedError::InvalidTime(format!("invalid {label}: {s:?}")))
}
