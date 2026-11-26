use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::path::{Component, Path, PathBuf};
use std::time::Instant;

use crust_mseed::{Endian, RecordHeader, parse_header};
use crust_slink_proto::glob_match;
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
    validate_template_component("network", net)?;
    validate_template_component("station", sta)?;
    validate_template_component("location", loc)?;
    validate_template_component("channel", &chan)?;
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
        vec![PathBuf::new()]
    };

    let raw_segments: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    if raw_segments.contains(&"..") || raw_segments.last().is_some_and(|s| *s == ".") {
        return None;
    }
    let segments: Vec<&str> = raw_segments.into_iter().filter(|s| *s != ".").collect();
    if segments.is_empty() {
        return None;
    }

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
                let read_target = if dir.as_os_str().is_empty() {
                    Path::new(".")
                } else {
                    dir.as_path()
                };
                let Ok(entries) = fs::read_dir(read_target) else {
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
                    if glob_match(name_str, seg) {
                        let path = dir.join(&name);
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

fn validate_template_component(name: &str, val: &str) -> Result<(), CrustArcError> {
    if val == "."
        || val.contains("..")
        || val.contains(['/', '\\', '\0', '*', '?', '[', ']', '.'])
        || val.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(CrustArcError::InvalidTemplate(format!(
            "unsafe SourceId component '{name}': {val:?}"
        )));
    }
    Ok(())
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
    dirty: bool,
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
    last_sync_count: usize,
    total_sync_calls: u64,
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
            last_sync_count: 0,
            total_sync_calls: 0,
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

    /// Number of currently open archive FDs with unsynced kernel writes.
    pub fn dirty_fd_count(&self) -> usize {
        self.groups.values().filter(|g| g.dirty).count()
    }

    /// Returns `true` if any open stream group has buffered RAM bytes or unsynced FD writes.
    pub fn has_pending_data(&self) -> bool {
        self.groups.values().any(|g| g.dirty || !g.buf.is_empty())
    }

    /// Number of `sync_data()` calls executed during the most recent `flush_all` / `sync_dirty`.
    pub fn last_sync_count(&self) -> usize {
        self.last_sync_count
    }

    /// Cumulative number of `sync_data()` calls executed by this archive stream.
    pub fn total_sync_calls(&self) -> u64 {
        self.total_sync_calls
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
                    buf: Vec::with_capacity(self.buffer_capacity.min(4096)),
                    dirty: false,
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
            group.dirty = true;
            group.mod_time = now;
        }

        if group.buf.len() + raw.len() <= self.buffer_capacity {
            group.buf.extend_from_slice(raw);
            group.mod_time = now;
            debug!(
                path = %group.path.display(),
                buffered = group.buf.len(),
                "queued record in archive buffer"
            );
        } else {
            group.file.write_all(raw)?;
            group.dirty = true;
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

    /// Phase 1 of two-phase flush: write every non-empty RAM buffer to its open `File`
    /// and mark each written group `dirty = true` without issuing `sync_data()`.
    pub fn flush_buffers(&mut self, now: Instant) -> Result<usize, CrustArcError> {
        let mut flushed = 0usize;
        for group in self.groups.values_mut() {
            if !group.buf.is_empty() {
                group.file.write_all(&group.buf)?;
                group.buf.clear();
                group.dirty = true;
                group.mod_time = now;
                flushed += 1;
            }
        }
        Ok(flushed)
    }

    /// Phase 2 of 3-phase flush: hint kernel writeback asynchronously across all dirty FDs
    /// (`sync_file_range(SYNC_FILE_RANGE_WRITE)`) so SSD/kernel queues batch dirty pages in
    /// parallel before sequential `sync_data()` (`fdatasync`) durability barriers.
    pub fn prefetch_writeback_dirty(&self) {
        #[cfg(target_os = "linux")]
        {
            for group in self.groups.values() {
                if group.dirty {
                    // SAFETY: `group.file` owns a valid open fd; `offset = 0`, `nbytes = 0`
                    // initiates non-blocking background writeback over the file before `sync_data()`.
                    let _ = unsafe {
                        libc::sync_file_range(
                            group.file.as_raw_fd(),
                            0,
                            0,
                            libc::SYNC_FILE_RANGE_WRITE,
                        )
                    };
                }
            }
        }
    }

    /// Phase 3 of 3-phase flush: call `sync_data()` only on dirty FDs, clearing `dirty = false`.
    pub fn sync_dirty(&mut self) -> Result<usize, CrustArcError> {
        self.sync_dirty_with_hook(|_| {})
    }

    #[doc(hidden)]
    pub fn sync_dirty_with_hook<F>(&mut self, mut on_sync: F) -> Result<usize, CrustArcError>
    where
        F: FnMut(&Path),
    {
        self.last_sync_count = 0;
        for group in self.groups.values_mut() {
            if group.dirty {
                on_sync(&group.path);
                group.file.sync_data()?;
                group.dirty = false;
                self.last_sync_count += 1;
                self.total_sync_calls = self.total_sync_calls.saturating_add(1);
            }
        }
        Ok(self.last_sync_count)
    }

    /// Flush all buffered records across open files using 3-phase write-before-sync ordering:
    /// Phase 1 writes every non-empty buffer to OS page cache; Phase 2 (when `sync == true`)
    /// hints parallel writeback via `sync_file_range(WRITE)`; Phase 3 calls `sync_data()`
    /// only on dirty FDs.
    pub fn flush_all(&mut self, sync: bool, now: Instant) -> Result<(), CrustArcError> {
        self.flush_all_with_sync_hook(sync, now, |_| {})
    }

    #[doc(hidden)]
    pub fn flush_all_with_sync_hook<F>(
        &mut self,
        sync: bool,
        now: Instant,
        on_sync: F,
    ) -> Result<(), CrustArcError>
    where
        F: FnMut(&Path),
    {
        self.flush_buffers(now)?;
        if sync {
            self.prefetch_writeback_dirty();
            self.sync_dirty_with_hook(on_sync)?;
        } else {
            self.last_sync_count = 0;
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

        // Phase 1: flush all buffered bytes on idle groups to OS page cache before syncing.
        for key in &keys_to_close {
            if let Some(group) = self.groups.get_mut(key)
                && !group.buf.is_empty()
            {
                group.file.write_all(&group.buf)?;
                group.buf.clear();
                group.dirty = true;
            }
        }
        // Phase 2: dispatch async writeback across dirty idle groups before `sync_data()`.
        #[cfg(target_os = "linux")]
        for key in &keys_to_close {
            if let Some(group) = self.groups.get(key)
                && group.dirty
            {
                // SAFETY: `group.file` owns a valid open fd; `offset = 0`, `nbytes = 0` hints
                // writeback across the entire dirty file before `sync_data()`.
                let _ = unsafe {
                    libc::sync_file_range(
                        group.file.as_raw_fd(),
                        0,
                        0,
                        libc::SYNC_FILE_RANGE_WRITE,
                    )
                };
            }
        }
        // Phase 3: sync_data only dirty idle groups before dropping their FDs.
        for key in &keys_to_close {
            if let Some(group) = self.groups.get_mut(key)
                && group.dirty
            {
                group.file.sync_data()?;
                group.dirty = false;
                self.total_sync_calls = self.total_sync_calls.saturating_add(1);
            }
        }

        let mut closed = 0usize;
        for key in keys_to_close {
            if self.groups.remove(&key).is_some() {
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
        let canon_base = self.verify_path_containment(path)?;

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
            let canon_parent = fs::canonicalize(parent)?;
            if !canon_parent.starts_with(&canon_base) {
                return Err(CrustArcError::InvalidTemplate(format!(
                    "archive parent '{}' escapes base directory '{}'",
                    parent.display(),
                    canon_base.display()
                )));
            }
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
    fn archive_base_dir(&self) -> PathBuf {
        match self.target.layout {
            ArchiveLayout::Sds | ArchiveLayout::Bud | ArchiveLayout::Dlog => {
                if self.target.path == "/" {
                    PathBuf::from("/")
                } else {
                    let trimmed = self.target.path.trim_end_matches('/');
                    if trimmed.is_empty() {
                        PathBuf::from(".")
                    } else {
                        PathBuf::from(trimmed)
                    }
                }
            }
            ArchiveLayout::Custom => custom_template_base_dir(&self.target.path),
        }
    }

    fn verify_path_containment(&self, path: &Path) -> Result<PathBuf, CrustArcError> {
        let base = self.archive_base_dir();
        let norm_base = normalize_curdir(&base);
        let norm_path = normalize_curdir(path);
        let rel = norm_path.strip_prefix(&norm_base).map_err(|_| {
            CrustArcError::InvalidTemplate(format!(
                "archive path '{}' escapes base directory '{}'",
                path.display(),
                base.display()
            ))
        })?;

        if rel.as_os_str().is_empty()
            || rel.components().any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err(CrustArcError::InvalidTemplate(format!(
                "archive path '{}' contains invalid traversal component",
                path.display()
            )));
        }

        fs::create_dir_all(&base)?;
        let canon_base = fs::canonicalize(&base)?;

        // Check any already-existing ancestor directories and file before creating new dirs/files
        // so an existing symlink inside the archive cannot redirect writes outside `canon_base`.
        let mut cur = base;
        if let Some(rel_parent) = rel.parent() {
            for comp in rel_parent.components() {
                cur.push(comp);
                if cur.symlink_metadata().is_ok() {
                    let canon_cur = fs::canonicalize(&cur)?;
                    if !canon_cur.starts_with(&canon_base) {
                        return Err(CrustArcError::InvalidTemplate(format!(
                            "archive path '{}' escapes base directory '{}' via symlink",
                            path.display(),
                            canon_base.display()
                        )));
                    }
                }
            }
        }
        if path.symlink_metadata().is_ok() {
            let canon_target = fs::canonicalize(path)?;
            if !canon_target.starts_with(&canon_base) {
                return Err(CrustArcError::InvalidTemplate(format!(
                    "archive file '{}' escapes base directory '{}' via symlink",
                    path.display(),
                    canon_base.display()
                )));
            }
        }

        Ok(canon_base)
    }
}

fn normalize_curdir(path: &Path) -> PathBuf {
    path.components()
        .filter(|c| !matches!(c, Component::CurDir))
        .collect()
}

fn custom_template_base_dir(template: &str) -> PathBuf {
    let prefix = template.split(['%', '#']).next().unwrap_or("");
    if prefix.is_empty() {
        return PathBuf::from(".");
    }
    if prefix == "/" {
        return PathBuf::from("/");
    }
    if prefix.ends_with('/') {
        return PathBuf::from(prefix.trim_end_matches('/'));
    }
    match Path::new(prefix).parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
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

    /// Total number of open archive FDs with unsynced kernel writes across all targets.
    pub fn dirty_fd_count(&self) -> usize {
        self.streams
            .iter()
            .map(ArchiveDataStream::dirty_fd_count)
            .sum()
    }

    /// Returns `true` if any target has buffered RAM bytes or unsynced FD writes.
    pub fn has_pending_data(&self) -> bool {
        self.streams.iter().any(ArchiveDataStream::has_pending_data)
    }

    /// Total number of `sync_data()` calls executed during the most recent `flush_all`.
    pub fn last_sync_count(&self) -> usize {
        self.streams
            .iter()
            .map(ArchiveDataStream::last_sync_count)
            .sum()
    }

    /// Cumulative number of `sync_data()` calls executed across all archive targets.
    pub fn total_sync_calls(&self) -> u64 {
        self.streams
            .iter()
            .map(ArchiveDataStream::total_sync_calls)
            .sum()
    }

    /// Close all open stream files across every archive target idle longer than `idle_timeout_secs` at `now`.
    pub fn close_idle_at(&mut self, now: Instant) -> Result<usize, CrustArcError> {
        let mut total_closed = 0usize;
        for stream in &mut self.streams {
            let timeout = stream.idle_timeout_secs;
            total_closed += stream.close_idle_at(timeout, None, now)?;
        }
        Ok(total_closed)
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

    /// Write all non-empty RAM buffers across every archive stream to OS page cache without
    /// issuing `sync_data()`, returning the number of stream groups flushed.
    pub fn flush_buffers(&mut self) -> Result<usize, CrustArcError> {
        let now = Instant::now();
        let mut flushed = 0usize;
        for stream in &mut self.streams {
            flushed += stream.flush_buffers(now)?;
            stream.last_sync_count = 0;
        }
        Ok(flushed)
    }

    /// Flush all buffered data across every archive stream to disk using 3-phase write-before-sync
    /// ordering (`flush_buffers` -> `sync_file_range(WRITE)` -> `sync_data`).
    pub fn flush_all(&mut self, sync: bool) -> Result<(), CrustArcError> {
        self.flush_all_with_sync_hook(sync, |_| {})
    }

    #[doc(hidden)]
    pub fn flush_all_with_sync_hook<F>(
        &mut self,
        sync: bool,
        mut on_sync: F,
    ) -> Result<(), CrustArcError>
    where
        F: FnMut(&Path),
    {
        let now = Instant::now();
        // Phase 1: write all non-empty RAM buffers across all archive targets into OS page cache.
        for stream in &mut self.streams {
            stream.flush_buffers(now)?;
        }
        if sync {
            // Phase 2: initiate parallel writeback across all dirty FDs across all archive targets.
            for stream in &self.streams {
                stream.prefetch_writeback_dirty();
            }
            // Phase 3: sync_data only dirty FDs across all archive targets.
            for stream in &mut self.streams {
                stream.sync_dirty_with_hook(&mut on_sync)?;
            }
        } else {
            for stream in &mut self.streams {
                stream.last_sync_count = 0;
            }
        }
        Ok(())
    }

    /// Flush, sync, and close all open files across every archive stream using two-phase ordering.
    pub fn shutdown(&mut self) -> Result<(), CrustArcError> {
        self.flush_all(true)?;
        for stream in &mut self.streams {
            stream.groups.clear();
        }
        Ok(())
    }
}

const TAIL_SCAN_WINDOWS: [usize; 3] = [64 * 1024, 1024 * 1024, 10 * 1024 * 1024];

fn read_last_record_end_ns(
    path: &Path,
    expected_reclen: usize,
) -> Result<Option<i64>, CrustArcError> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(CrustArcError::Io(e)),
    };
    let len = file.metadata()?.len();
    if len < 40 {
        return Ok(None);
    }

    // Fast path when the on-disk tail matches the incoming record's length (e.g. fixed-width v2).
    if expected_reclen >= 40 && len >= expected_reclen as u64 {
        file.seek(SeekFrom::End(-(expected_reclen as i64)))?;
        let mut buf = vec![0u8; expected_reclen];
        file.read_exact(&mut buf)?;
        if let Ok(hdr) = parse_header(&buf)
            && hdr.record_len == expected_reclen
        {
            return Ok(Some(hdr.end_time().as_nanos()));
        }
    }

    // Variable-length miniSEED v3 or mixed record lengths: scan a bounded tail window
    // for a valid record chain ending at EOF.
    for &window_cap in &TAIL_SCAN_WINDOWS {
        let read_len = usize::try_from(len.min(window_cap as u64)).unwrap_or(window_cap);
        file.seek(SeekFrom::End(-(read_len as i64)))?;
        let mut buf = vec![0u8; read_len];
        file.read_exact(&mut buf)?;
        if let Some(end_ns) = find_last_record_end_ns(&buf) {
            return Ok(Some(end_ns));
        }
        if read_len as u64 >= len {
            break;
        }
    }

    Ok(None)
}

fn is_candidate_record_start(buf: &[u8]) -> bool {
    if buf.len() >= 40 && buf[0] == b'M' && buf[1] == b'S' && buf[2] == 3 {
        return buf[12] <= 23 && buf[13] <= 59 && buf[14] <= 60;
    }
    buf.len() >= 48
        && buf[0..6]
            .iter()
            .all(|&b| b.is_ascii_digit() || b == b' ' || b == 0)
        && matches!(buf[6], b'D' | b'R' | b'Q' | b'M')
        && (buf[7] == b' ' || buf[7] == 0)
        && buf[24] <= 23
        && buf[25] <= 59
        && buf[26] <= 60
}

fn find_last_record_end_ns(buf: &[u8]) -> Option<i64> {
    let n = buf.len();
    if n < 40 {
        return None;
    }
    let mut dead = vec![false; n];
    for start in 0..=n - 40 {
        if dead[start] || !is_candidate_record_start(&buf[start..]) {
            continue;
        }
        let mut cursor = start;
        let mut last_end_ns = None;
        while cursor + 40 <= n {
            if dead[cursor] || !is_candidate_record_start(&buf[cursor..]) {
                last_end_ns = None;
                break;
            }
            let Ok(hdr) = parse_header(&buf[cursor..]) else {
                dead[cursor] = true;
                last_end_ns = None;
                break;
            };
            if hdr.record_len == 0 || cursor + hdr.record_len > n {
                dead[cursor] = true;
                last_end_ns = None;
                break;
            }
            last_end_ns = Some(hdr.end_time().as_nanos());
            cursor += hdr.record_len;
        }
        if cursor == n {
            return last_end_ns;
        }
        dead[start] = true;
    }
    None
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

#[cfg(test)]
mod tests {
    use super::*;
    use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
    use tempfile::TempDir;

    fn make_record(sta: &str, sec: u8) -> Vec<u8> {
        let sid = SourceId::from_nslc("XX", sta, "00", "BHZ").unwrap();
        let t = NsTime::from_ymd_hms_ns(2024, 6, 15, 0, 0, sec, 0).unwrap();
        let mut opts = PackOptions::new(sid, t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        pack_v2(&opts, SampleSlice::I32(&[1, 2, 3, 4]))
            .unwrap()
            .0
            .pop()
            .unwrap()
    }

    #[test]
    fn initial_channel_buffer_is_small_and_flushes_at_capacity() {
        let dir = TempDir::new().unwrap();
        let target = ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: dir.path().to_string_lossy().into_owned(),
        };

        // 1. Default 500 KiB capacity must not eagerly allocate 500 KiB for the first packet.
        let mut large_stream = ArchiveDataStream::new(
            target.clone(),
            1000 * 512,
            300,
            OverlapFilterConfig::default(),
        );
        let rec0 = make_record("STA1", 0);
        let hdr0 = parse_header(&rec0).unwrap();
        assert!(
            large_stream
                .write_record_at(&rec0, &hdr0, PacketType::Data, Instant::now())
                .unwrap()
        );
        assert_eq!(large_stream.open_stream_count(), 1);
        let group = large_stream.groups.values().next().unwrap();
        assert!(
            group.buf.capacity() <= 4096,
            "expected lazy initial buffer capacity <= 4096, got {}",
            group.buf.capacity()
        );
        assert_eq!(group.buf.len(), 512);

        // 2. Verify flush-on-capacity behavior still triggers at `buffer_capacity`.
        let small_dir = TempDir::new().unwrap();
        let small_target = ArchiveTarget {
            layout: ArchiveLayout::Sds,
            path: small_dir.path().to_string_lossy().into_owned(),
        };
        let mut cap_stream =
            ArchiveDataStream::new(small_target, 1024, 300, OverlapFilterConfig::default());
        let now = Instant::now();
        for s in 0..2u8 {
            let rec = make_record("CAP1", s);
            let hdr = parse_header(&rec).unwrap();
            cap_stream
                .write_record_at(&rec, &hdr, PacketType::Data, now)
                .unwrap();
        }
        let g = cap_stream.groups.values().next().unwrap();
        assert_eq!(g.buf.len(), 1024);
        assert!(!g.dirty);
        let path = g.path.clone();
        assert_eq!(fs::metadata(&path).unwrap().len(), 0);

        // Third 512-byte record exceeds 1024-byte capacity, flushing the 2 buffered records.
        let rec2 = make_record("CAP1", 2);
        let hdr2 = parse_header(&rec2).unwrap();
        cap_stream
            .write_record_at(&rec2, &hdr2, PacketType::Data, now)
            .unwrap();
        let g = cap_stream.groups.values().next().unwrap();
        assert!(g.dirty);
        assert_eq!(g.buf.len(), 512);
        assert_eq!(fs::metadata(&path).unwrap().len(), 1024);
    }
}
