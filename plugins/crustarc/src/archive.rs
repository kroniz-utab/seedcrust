use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use crust_mseed::{Endian, RecordHeader, parse_header};
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use crate::error::CrustArcError;

/// Default per-stream buffer size in 512-byte blocks (`-B 1000` -> `512_000` bytes).
pub const DEFAULT_BUFFER_BLOCKS: usize = 1000;
/// Size of one `-B` block in bytes (matching `slarchive`).
pub const BUFFER_BLOCK_BYTES: usize = 512;
/// Default idle file-descriptor eviction timeout in seconds (`-i 300`).
pub const DEFAULT_IDLE_TIMEOUT_SECS: i64 = 300;
/// Default overlap threshold in seconds for `-Fi` / `-Fc`.
pub const DEFAULT_OVERLAP_SECS: i64 = 2;

const MAX_HEADER_SCAN_LEN: usize = 128;

/// Archive directory and filename scheme matching `slarchive` (`archive.c`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ArchiveLayout {
    Sds,
    Bud,
    Dlog,
    Custom,
}

/// Configured archive output target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveTarget {
    pub layout: ArchiveLayout,
    pub path: String,
}

/// Overlap Filter (`-Fi[:overlap]` and `-Fc[:overlap]`) configuration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OverlapFilterConfig {
    /// Initial check against existing files on disk (`-Fi`).
    pub initial_overlap_secs: Option<i64>,
    /// Continuous check against previously received packets (`-Fc`).
    pub continuous_overlap_secs: Option<i64>,
}

/// SeedLink packet classification code matching `libslink`'s `sl_packettype()` & `sl_typecode()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PacketType {
    Data,
    Detection,
    Calibration,
    Timing,
    Message,
    Opaque,
    Channel,
    Info,
}

impl PacketType {
    pub const fn code(self) -> char {
        match self {
            Self::Data => 'D',
            Self::Detection => 'E',
            Self::Calibration => 'C',
            Self::Timing => 'T',
            Self::Message => 'L',
            Self::Opaque => 'O',
            Self::Channel => 'U',
            Self::Info => 'I',
        }
    }
}

/// Classify a miniSEED v2 or v3 record into a `slarchive` [`PacketType`], or return `None`
/// for end-of-detection empty records (`samprate == 0 && num_samples == 0` without B2000).
pub fn classify_record(raw: &[u8], header: &RecordHeader<'_>) -> Option<PacketType> {
    if header.format_version == 2 && raw.len() >= 48 {
        let be = header.header_byte_order == Endian::Big;
        let mut blkt_off = usize::from(read_u16(raw, 46, be));
        let mut has_b2000 = false;
        let mut steps = 0usize;

        while blkt_off != 0 && steps < 64 {
            // Match libslink sl_packettype MAX_HEADER_SIZE (128) bound for marker blockettes,
            // while still checking within raw bounds safely.
            if blkt_off < 48 || blkt_off + 4 > raw.len() || blkt_off > MAX_HEADER_SCAN_LEN - 4 {
                break;
            }
            let blkt_type = read_u16(raw, blkt_off, be);
            let next_blkt = usize::from(read_u16(raw, blkt_off + 2, be));

            match blkt_type {
                200..=299 => return Some(PacketType::Detection),
                300..=399 => return Some(PacketType::Calibration),
                500..=599 => return Some(PacketType::Timing),
                2000 => has_b2000 = true,
                _ => {}
            }

            if next_blkt == 0 || next_blkt <= blkt_off {
                break;
            }
            blkt_off = next_blkt;
            steps += 1;
        }

        let samprate_fact = read_i16(raw, 32, be);
        if samprate_fact == 0 {
            if header.sample_count != 0 {
                return Some(PacketType::Message);
            }
            if has_b2000 {
                return Some(PacketType::Opaque);
            }
            // End-of-detection record: samprate_fact == 0 && num_samples == 0 -> archflag = 0
            return None;
        }

        return Some(PacketType::Data);
    }

    if header.sample_rate == 0.0 {
        if header.sample_count != 0 {
            return Some(PacketType::Message);
        }
        return None;
    }

    Some(PacketType::Data)
}

fn read_u16(buf: &[u8], off: usize, big_endian: bool) -> u16 {
    let b = [buf[off], buf[off + 1]];
    if big_endian {
        u16::from_be_bytes(b)
    } else {
        u16::from_le_bytes(b)
    }
}

fn read_i16(buf: &[u8], off: usize, big_endian: bool) -> i16 {
    let b = [buf[off], buf[off + 1]];
    if big_endian {
        i16::from_be_bytes(b)
    } else {
        i16::from_le_bytes(b)
    }
}

/// Expanded archive file target produced from a layout template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedPath {
    pub path: PathBuf,
    pub def_key: String,
    pub glob_pattern: Option<String>,
    pub non_def_count: usize,
}

/// Expand the concrete template string for a given [`ArchiveTarget`] and record header.
pub fn expand_layout_template(target: &ArchiveTarget, header: &RecordHeader<'_>) -> String {
    let base = if target.path == "/" {
        "/"
    } else {
        target.path.trim_end_matches('/')
    };
    match target.layout {
        ArchiveLayout::Sds => format!("{base}/%Y/%n/%s/%c.%t/%n.%s.%l.%c.%t.%Y.%j"),
        ArchiveLayout::Bud => format!("{base}/%n/%s/%s.%n.%l.%c.%Y.%j"),
        ArchiveLayout::Dlog => {
            if header.source_id.location().is_empty() {
                format!("{base}/%s/%c.%t/%s.%n.%c.%t.%Y.%j.#H#M")
            } else {
                format!("{base}/%s/%l.%c.%t/%s.%n.%c.%t.%Y.%j.#H#M")
            }
        }
        ArchiveLayout::Custom => target.path.clone(),
    }
}

/// Render a `slarchive`-compatible path template (`%` defining, `#` non-defining specifiers).
pub fn render_path_template(
    template: &str,
    header: &RecordHeader<'_>,
    ptype: PacketType,
) -> Result<RenderedPath, CrustArcError> {
    if template.is_empty() || template == "/" {
        return Err(CrustArcError::InvalidTemplate(
            "empty archive path format".into(),
        ));
    }
    if template.ends_with('/') {
        return Err(CrustArcError::InvalidTemplate(format!(
            "no file name specified in path format '{template}'"
        )));
    }

    let (year, yday, hour, min, sec, nsec) = header.start_time.to_yday_hms_ns()?;
    let fract = nsec / 100_000;
    let short_year = year.rem_euclid(100);
    let net = header.source_id.network();
    let sta = header.source_id.station();
    let loc = header.source_id.location();
    let chan = header.source_id.channel_code();
    let type_char = ptype.code();

    let mut filename = String::with_capacity(template.len() + 32);
    let mut def_key = String::with_capacity(64);
    let mut glob_pattern = String::with_capacity(template.len() + 32);
    let mut non_def_count = 0usize;

    let bytes = template.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' || b == b'#' {
            let is_def = b == b'%';
            i += 1;
            if i >= bytes.len() {
                return Err(CrustArcError::InvalidTemplate(format!(
                    "dangling '{}' at end of '{template}'",
                    b as char
                )));
            }
            let spec = bytes[i] as char;
            i += 1;

            if spec == '%' && is_def {
                filename.push('%');
                glob_pattern.push('%');
                continue;
            }
            if spec == '#' && !is_def {
                filename.push('#');
                glob_pattern.push('#');
                continue;
            }

            let (val, glob_val): (String, String) = match spec {
                't' => (type_char.to_string(), "?".to_string()),
                'n' => (net.to_string(), "*".to_string()),
                's' => (sta.to_string(), "*".to_string()),
                'l' => (loc.to_string(), "*".to_string()),
                'c' => (chan.clone(), "*".to_string()),
                'Y' => (format!("{year:04}"), "[0-9][0-9][0-9][0-9]".to_string()),
                'y' => (format!("{short_year:02}"), "[0-9][0-9]".to_string()),
                'j' => (format!("{yday:03}"), "[0-9][0-9][0-9]".to_string()),
                'H' => (format!("{hour:02}"), "[0-9][0-9]".to_string()),
                'M' => (format!("{min:02}"), "[0-9][0-9]".to_string()),
                'S' => (format!("{sec:02}"), "[0-9][0-9]".to_string()),
                'F' => (format!("{fract:04}"), "[0-9][0-9][0-9][0-9]".to_string()),
                other => {
                    return Err(CrustArcError::InvalidTemplate(format!(
                        "unknown format specifier '{}{other}' in '{template}'",
                        if is_def { '%' } else { '#' }
                    )));
                }
            };

            filename.push_str(&val);
            if is_def {
                if !def_key.is_empty() {
                    def_key.push('\x1f');
                }
                def_key.push_str(&val);
                glob_pattern.push_str(&val);
            } else {
                non_def_count += 1;
                glob_pattern.push_str(&glob_val);
            }
        } else {
            let ch = template[i..].chars().next().ok_or_else(|| {
                CrustArcError::InvalidTemplate("invalid UTF-8 in template".into())
            })?;
            filename.push(ch);
            glob_pattern.push(ch);
            i += ch.len_utf8();
        }
    }

    Ok(RenderedPath {
        path: PathBuf::from(&filename),
        def_key,
        glob_pattern: (non_def_count > 0).then_some(glob_pattern),
        non_def_count,
    })
}

/// Find existing files matching a glob pattern generated by [`render_path_template`],
/// returning the last lexicographically sorted match (matching POSIX `glob()` in `dsarchive.c`).
pub fn glob_existing_file(pattern: &str) -> Option<PathBuf> {
    let is_abs = pattern.starts_with('/');
    let mut current: Vec<PathBuf> = if is_abs {
        vec![PathBuf::from("/")]
    } else {
        vec![PathBuf::from(".")]
    };

    let segments: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    for (idx, seg) in segments.iter().enumerate() {
        let is_last = idx + 1 == segments.len();
        let has_glob = seg.contains(['*', '?', '[']);
        let mut next = Vec::new();

        if !has_glob {
            for dir in current {
                let cand = dir.join(seg);
                if (is_last && cand.is_file()) || (!is_last && cand.is_dir()) {
                    next.push(cand);
                }
            }
        } else {
            for dir in current {
                let Ok(entries) = fs::read_dir(&dir) else {
                    continue;
                };
                let mut matched_names: Vec<(String, PathBuf)> = Vec::new();
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let Some(name_str) = name.to_str() else {
                        continue;
                    };
                    if name_str.starts_with('.') && !seg.starts_with('.') {
                        continue;
                    }
                    if glob_segment_match(seg, name_str) {
                        let path = entry.path();
                        if (is_last && path.is_file()) || (!is_last && path.is_dir()) {
                            matched_names.push((name_str.to_string(), path));
                        }
                    }
                }
                matched_names.sort_by(|a, b| a.0.cmp(&b.0));
                next.extend(matched_names.into_iter().map(|(_, p)| p));
            }
        }

        if next.is_empty() {
            return None;
        }
        current = next;
    }

    current.pop()
}

fn glob_segment_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    glob_chars_match(&p, &t)
}

fn glob_chars_match(p: &[char], t: &[char]) -> bool {
    let mut pi = 0usize;
    let mut ti = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() {
            match p[pi] {
                '*' => {
                    star_pi = Some(pi);
                    star_ti = ti;
                    pi += 1;
                    continue;
                }
                '?' => {
                    pi += 1;
                    ti += 1;
                    continue;
                }
                '[' => {
                    if let Some((matched, next_pi)) = match_char_class(&p[pi..], t[ti])
                        && matched
                    {
                        pi += next_pi;
                        ti += 1;
                        continue;
                    }
                }
                c if c == t[ti] => {
                    pi += 1;
                    ti += 1;
                    continue;
                }
                _ => {}
            }
        }

        if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn match_char_class(pat: &[char], ch: char) -> Option<(bool, usize)> {
    let close = pat.iter().skip(1).position(|&c| c == ']')? + 1;
    let body = &pat[1..close];
    let (negated, items) = if body.first() == Some(&'!') || body.first() == Some(&'^') {
        (true, &body[1..])
    } else {
        (false, body)
    };
    let mut found = false;
    let mut i = 0usize;
    while i < items.len() {
        if i + 2 < items.len() && items[i + 1] == '-' {
            if items[i] <= ch && ch <= items[i + 2] {
                found = true;
            }
            i += 3;
        } else {
            if items[i] == ch {
                found = true;
            }
            i += 1;
        }
    }
    let matched = if negated { !found } else { found };
    Some((matched, close + 1))
}

#[derive(Debug, Clone, Copy)]
enum LastSample {
    FromExistingFile(i64),
    FromStream(i64),
}

struct ArchiveStreamGroup {
    path: PathBuf,
    file: File,
    buf: Vec<u8>,
    mod_time: Instant,
    last_sample: Option<LastSample>,
    warned_init: bool,
    warned_cont: bool,
}

/// Stateful per-archive-layout writer managing per-stream buffers, Overlap Filters,
/// `RLIMIT_NOFILE` raise, and idle-FD halving eviction (`dsarchive.c`).
pub struct ArchiveDataStream {
    target: ArchiveTarget,
    buffer_capacity: usize,
    idle_timeout_secs: i64,
    overlap: OverlapFilterConfig,
    groups: HashMap<String, ArchiveStreamGroup>,
    open_counter: usize,
    rlimit_raised: bool,
    simulated_fd_limit: Option<usize>,
    pub eviction_events: u64,
    pub rlimit_raises: u64,
    pub skipped_overlap: u64,
}

impl ArchiveDataStream {
    pub fn new(
        target: ArchiveTarget,
        buffer_capacity: usize,
        idle_timeout_secs: i64,
        overlap: OverlapFilterConfig,
    ) -> Self {
        Self {
            target,
            buffer_capacity,
            idle_timeout_secs,
            overlap,
            groups: HashMap::new(),
            open_counter: 0,
            rlimit_raised: false,
            simulated_fd_limit: None,
            eviction_events: 0,
            rlimit_raises: 0,
            skipped_overlap: 0,
        }
    }

    /// Test hook to simulate an `EMFILE` open-FD ceiling deterministically without exhausting OS FDs.
    pub fn with_simulated_fd_limit(mut self, max_fds: usize) -> Self {
        self.simulated_fd_limit = Some(max_fds);
        self
    }

    pub fn open_stream_count(&self) -> usize {
        self.groups.len()
    }

    pub fn target(&self) -> &ArchiveTarget {
        &self.target
    }

    /// Archive one parsed miniSEED record at `now`, returning `true` if accepted/queued/written
    /// or `false` if filtered out (e.g. non-data on BUD, or Overlap Filter skip).
    pub fn write_record_at(
        &mut self,
        raw: &[u8],
        header: &RecordHeader<'_>,
        ptype: PacketType,
        now: Instant,
    ) -> Result<bool, CrustArcError> {
        if self.target.layout == ArchiveLayout::Bud && ptype != PacketType::Data {
            return Ok(false);
        }

        let template = expand_layout_template(&self.target, header);
        let rendered = render_path_template(&template, header, ptype)?;
        let def_key = rendered.def_key.clone();

        if !self.groups.contains_key(&def_key) {
            let resolved_path = if rendered.non_def_count > 0
                && let Some(ref pattern) = rendered.glob_pattern
                && let Some(existing) = glob_existing_file(pattern)
            {
                existing
            } else {
                rendered.path
            };

            let file = self.open_archive_file(&resolved_path, &def_key, now)?;
            let last_sample =
                if ptype == PacketType::Data && self.overlap.initial_overlap_secs.is_some() {
                    read_last_record_end_ns(&resolved_path, raw.len())?
                        .map(LastSample::FromExistingFile)
                } else {
                    None
                };

            self.groups.insert(
                def_key.clone(),
                ArchiveStreamGroup {
                    path: resolved_path,
                    file,
                    buf: Vec::with_capacity(self.buffer_capacity),
                    mod_time: now,
                    last_sample,
                    warned_init: false,
                    warned_cont: false,
                },
            );
        }

        self.open_counter = (self.open_counter + 1) % 100;
        if self.open_counter == 0 {
            self.close_idle_at(self.idle_timeout_secs, Some(&def_key), now)?;
        }

        let Some(group) = self.groups.get_mut(&def_key) else {
            return Err(CrustArcError::Io(std::io::Error::other(
                "stream group disappeared unexpectedly",
            )));
        };

        // -Fi / -Fc Overlap Filters apply to waveform data records (SLDATA)
        if ptype == PacketType::Data {
            let start_ns = header.start_time.as_nanos();
            if let (Some(init_thresh), Some(LastSample::FromExistingFile(prev_end_ns))) =
                (self.overlap.initial_overlap_secs, group.last_sample)
            {
                let overlap_secs = (prev_end_ns - start_ns) / 1_000_000_000;
                if overlap_secs > init_thresh {
                    if !group.warned_init {
                        warn!(
                            overlap_secs,
                            path = %group.path.display(),
                            "initial archive overlap exceeds threshold, skipping"
                        );
                        group.warned_init = true;
                    }
                    self.skipped_overlap = self.skipped_overlap.saturating_add(1);
                    return Ok(false);
                }
            }

            if let (Some(cont_thresh), Some(LastSample::FromStream(prev_end_ns))) =
                (self.overlap.continuous_overlap_secs, group.last_sample)
            {
                let overlap_secs = (prev_end_ns - start_ns) / 1_000_000_000;
                if overlap_secs > cont_thresh {
                    if !group.warned_cont {
                        warn!(
                            overlap_secs,
                            path = %group.path.display(),
                            "continuous archive overlap exceeds threshold, skipping"
                        );
                        group.warned_cont = true;
                    }
                    self.skipped_overlap = self.skipped_overlap.saturating_add(1);
                    return Ok(false);
                }
                group.warned_cont = false;
            }
        }

        if group.buf.len() + raw.len() > self.buffer_capacity && !group.buf.is_empty() {
            group.file.write_all(&group.buf)?;
            group.buf.clear();
            group.mod_time = now;
        }

        if group.buf.len() + raw.len() <= self.buffer_capacity {
            group.buf.extend_from_slice(raw);
            debug!(
                path = %group.path.display(),
                buffered = group.buf.len(),
                "queued record in archive buffer"
            );
        } else {
            group.file.write_all(raw)?;
            group.mod_time = now;
        }

        if ptype == PacketType::Data
            && (self.overlap.initial_overlap_secs.is_some()
                || self.overlap.continuous_overlap_secs.is_some())
        {
            group.last_sample = Some(LastSample::FromStream(header.end_time().as_nanos()));
        }

        Ok(true)
    }

    /// Flush all buffered records across open files (optionally calling `sync_data` for durability).
    pub fn flush_all(&mut self, sync: bool, now: Instant) -> Result<(), CrustArcError> {
        for group in self.groups.values_mut() {
            if !group.buf.is_empty() {
                group.file.write_all(&group.buf)?;
                group.buf.clear();
                group.mod_time = now;
            }
            if sync {
                group.file.sync_data()?;
            }
        }
        Ok(())
    }

    /// Close all stream groups idle for strictly longer than `idle_timeout_secs` at `now`.
    pub fn close_idle_at(
        &mut self,
        idle_timeout_secs: i64,
        exclude_key: Option<&str>,
        now: Instant,
    ) -> Result<usize, CrustArcError> {
        let keys_to_close: Vec<String> = self
            .groups
            .iter()
            .filter_map(|(key, group)| {
                if exclude_key == Some(key.as_str()) {
                    return None;
                }
                let age_secs = now.saturating_duration_since(group.mod_time).as_secs() as i64;
                if age_secs > idle_timeout_secs {
                    Some(key.clone())
                } else {
                    None
                }
            })
            .collect();

        let mut closed = 0usize;
        for key in keys_to_close {
            if let Some(mut group) = self.groups.remove(&key) {
                if !group.buf.is_empty() {
                    group.file.write_all(&group.buf)?;
                    group.buf.clear();
                }
                drop(group.file);
                closed += 1;
            }
        }
        if closed > 0 {
            self.eviction_events = self.eviction_events.saturating_add(closed as u64);
        }
        Ok(closed)
    }

    /// Flush, sync, and close all open stream files cleanly.
    pub fn shutdown(&mut self, now: Instant) -> Result<(), CrustArcError> {
        self.flush_all(true, now)?;
        self.groups.clear();
        Ok(())
    }

    fn open_archive_file(
        &mut self,
        path: &Path,
        exclude_key: &str,
        now: Instant,
    ) -> Result<File, CrustArcError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        let mut emfile_retried = false;
        loop {
            let simulated_emfile = self
                .simulated_fd_limit
                .is_some_and(|limit| self.groups.len() >= limit);

            let open_res = if simulated_emfile {
                Err(std::io::Error::from_raw_os_error(libc::EMFILE))
            } else {
                OpenOptions::new()
                    .create(true)
                    .read(true)
                    .append(true)
                    .open(path)
            };

            match open_res {
                Ok(file) => return Ok(file),
                Err(err) if is_fd_exhausted(&err) && !emfile_retried => {
                    emfile_retried = true;
                    if !self.rlimit_raised {
                        self.rlimit_raised = true;
                        if raise_rlimit_nofile() {
                            self.rlimit_raises = self.rlimit_raises.saturating_add(1);
                            if !simulated_emfile
                                && let Ok(file) = OpenOptions::new()
                                    .create(true)
                                    .read(true)
                                    .append(true)
                                    .open(path)
                            {
                                return Ok(file);
                            }
                        }
                    }

                    let mut timeout = self.idle_timeout_secs;
                    while self.close_idle_at(timeout, Some(exclude_key), now)? == 0 && timeout >= 0
                    {
                        timeout = (timeout / 2) - 1;
                    }
                    continue;
                }
                Err(err) => return Err(CrustArcError::Io(err)),
            }
        }
    }
}

/// Multi-archive chain (`-SDS`, `-BUD`, `-DLOG`, `-A` can all be active simultaneously).
pub struct ArchiveSet {
    streams: Vec<ArchiveDataStream>,
}

impl ArchiveSet {
    pub fn new(
        targets: Vec<ArchiveTarget>,
        buffer_blocks: usize,
        idle_timeout_secs: i64,
        overlap: OverlapFilterConfig,
    ) -> Self {
        let buffer_capacity = buffer_blocks.saturating_mul(BUFFER_BLOCK_BYTES);
        let streams = targets
            .into_iter()
            .map(|t| ArchiveDataStream::new(t, buffer_capacity, idle_timeout_secs, overlap))
            .collect();
        Self { streams }
    }

    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    pub fn streams_mut(&mut self) -> &mut [ArchiveDataStream] {
        &mut self.streams
    }

    pub fn streams(&self) -> &[ArchiveDataStream] {
        &self.streams
    }

    /// Write one raw miniSEED record to every configured archive target.
    pub fn archive_record(&mut self, raw: &[u8]) -> Result<bool, CrustArcError> {
        let header = parse_header(raw)?;
        let Some(ptype) = classify_record(raw, &header) else {
            return Ok(false);
        };
        let now = Instant::now();
        let mut archived_any = false;
        for stream in &mut self.streams {
            if stream.write_record_at(raw, &header, ptype, now)? {
                archived_any = true;
            }
        }
        Ok(archived_any)
    }

    /// Flush all buffered data across every archive stream to disk.
    pub fn flush_all(&mut self, sync: bool) -> Result<(), CrustArcError> {
        let now = Instant::now();
        for stream in &mut self.streams {
            stream.flush_all(sync, now)?;
        }
        Ok(())
    }

    /// Flush, sync, and close all open files across every archive stream.
    pub fn shutdown(&mut self) -> Result<(), CrustArcError> {
        let now = Instant::now();
        for stream in &mut self.streams {
            stream.shutdown(now)?;
        }
        Ok(())
    }
}

fn read_last_record_end_ns(
    path: &Path,
    expected_reclen: usize,
) -> Result<Option<i64>, CrustArcError> {
    if expected_reclen == 0 {
        return Ok(None);
    }
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(CrustArcError::Io(e)),
    };
    let len = file.metadata()?.len();
    if len < expected_reclen as u64 {
        return Ok(None);
    }
    file.seek(SeekFrom::End(-(expected_reclen as i64)))?;
    let mut buf = vec![0u8; expected_reclen];
    file.read_exact(&mut buf)?;
    match parse_header(&buf) {
        Ok(hdr) => Ok(Some(hdr.end_time().as_nanos())),
        Err(_) => Ok(None),
    }
}

fn is_fd_exhausted(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(code) if code == libc::EMFILE || code == libc::ENFILE
    )
}

fn raise_rlimit_nofile() -> bool {
    let mut rlim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `rlim` is a valid stack-allocated `libc::rlimit` struct passed to POSIX `getrlimit`/`setrlimit`.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) != 0 {
            return false;
        }
        if rlim.rlim_cur >= rlim.rlim_max {
            return false;
        }
        rlim.rlim_cur = rlim.rlim_max;
        libc::setrlimit(libc::RLIMIT_NOFILE, &rlim) == 0
    }
}
