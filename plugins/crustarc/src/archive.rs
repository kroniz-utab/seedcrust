use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crust_mseed::{Endian, RecordHeader, parse_header};
use crust_slink_proto::glob_match;
use serde::{Deserialize, Serialize};
use tracing::{error, warn};

use crate::error::CrustArcError;

/// Default per-stream buffer size in 512-byte blocks (`-B 1000` -> `512_000` bytes).
pub const DEFAULT_BUFFER_BLOCKS: usize = 1000;
/// Size of one `-B` block in bytes (matching `slarchive`).
pub const BUFFER_BLOCK_BYTES: usize = 512;
/// Default idle file-descriptor eviction timeout in seconds (`-i 300`).
pub const DEFAULT_IDLE_TIMEOUT_SECS: i64 = 300;
/// Default overlap threshold in seconds for `-Fi` / `-Fc`.
pub const DEFAULT_OVERLAP_SECS: i64 = 2;
/// Default file descriptor headroom reserved below `RLIMIT_NOFILE` for control sockets,
/// SeedLink/SHM transport, stdio, and atomic State File persistence.
pub const DEFAULT_FD_HEADROOM: usize = 256;

const MAX_HEADER_SCAN_LEN: usize = 128;
const MAX_RLIMIT_NOFILE_CAP: usize = 1_048_576;
const MAX_REACTIVE_EMFILE_RETRIES: usize = 3;
/// Threads used to sync dirty archive files together once the daemon is stopping. A serial
/// `fdatasync` loop waits for one journal commit per file; concurrent syncs share commits
/// (measured on ~2,900 files: 29-56 s serial vs 1-7 s with 128 threads, while 16 was still too
/// few). Not used between stops: ~200 concurrent syncs make the drive flush for 60-240 ms and the
/// journal commit blocks the mmapped seedcrust ring that long.
const SYNC_THREADS: usize = 128;

/// Time from the first sight of the stop flag until the archive sync gives up, below the
/// Supervisor's 15 s stop grace (#126) with room for in-flight calls and the exit (#147).
pub const STOP_SYNC_BUDGET: Duration = Duration::from_secs(8);

/// The daemon's stop flag plus when this archive set first saw it, shared by every stream so a
/// checkpoint and the final `shutdown()` count against one budget.
#[derive(Clone)]
struct StopSignal {
    flag: Arc<AtomicBool>,
    seen: Arc<OnceLock<Instant>>,
    budget: Duration,
}

impl Default for StopSignal {
    fn default() -> Self {
        Self {
            flag: Arc::default(),
            seen: Arc::default(),
            budget: STOP_SYNC_BUDGET,
        }
    }
}

impl StopSignal {
    fn is_set(&self) -> bool {
        self.flag.load(Ordering::Relaxed)
    }

    /// `None` while the flag is unset (steady state, reload): no deadline.
    fn deadline(&self) -> Option<Instant> {
        self.is_set()
            .then(|| *self.seen.get_or_init(Instant::now) + self.budget)
    }
}

/// Runs `work` on one item at a time on the calling thread until `stop` is set (or from the start
/// with `force_pool`), then on the remaining items via [`run_on_sync_threads`]. Once stopping,
/// pool workers skip every item not started by the stop deadline. Returns `false` if any pool
/// worker panicked, and the number of skipped items.
fn run_until_stopped<T: Sync>(
    items: &[T],
    stop: &StopSignal,
    force_pool: bool,
    work: &(dyn Fn(&[T]) + Sync),
) -> (bool, usize) {
    let mut done = 0;
    while done < items.len() && !force_pool && !stop.is_set() {
        work(&items[done..=done]);
        done += 1;
    }
    let deadline = stop.deadline();
    let skipped = AtomicUsize::new(0);
    let clean = run_on_sync_threads(&items[done..], &|chunk| {
        for item in chunk {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                skipped.fetch_add(1, Ordering::Relaxed);
            } else {
                work(std::slice::from_ref(item));
            }
        }
    });
    (clean, skipped.into_inner())
}

/// Runs `work` over consecutive chunks of `items` on up to [`SYNC_THREADS`] threads and returns
/// `false` if any worker panicked. A chunk whose worker cannot be spawned runs inline on the
/// calling thread instead of failing.
fn run_on_sync_threads<T: Sync>(items: &[T], work: &(dyn Fn(&[T]) + Sync)) -> bool {
    let chunk_len = items.len().div_ceil(SYNC_THREADS).max(1);
    let mut clean = true;
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for chunk in items.chunks(chunk_len) {
            match std::thread::Builder::new().spawn_scoped(scope, || work(chunk)) {
                Ok(handle) => handles.push(handle),
                Err(_) => work(chunk),
            }
        }
        for handle in handles {
            if handle.join().is_err() {
                clean = false;
            }
        }
    });
    clean
}

fn record_sync_error(slot: &Mutex<Option<CrustArcError>>, err: CrustArcError) {
    let mut guard = match slot.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    if guard.is_none() {
        *guard = Some(err);
    }
}

/// Syncs every `(path, file)` pair, calling `on_sync` right before each `sync_data`: one at a
/// time until `stop` is set, then concurrently (see [`run_until_stopped`]). Returns one success
/// flag per entry plus the first error (a worker panic becomes an error too); every worker is
/// joined before returning.
fn sync_files_concurrently(
    files: &[(&Path, &File)],
    on_sync: &(dyn Fn(&Path) + Sync),
    stop: &StopSignal,
    force_pool: bool,
) -> (Vec<bool>, Option<CrustArcError>) {
    let indexed: Vec<(usize, &Path, &File)> = files
        .iter()
        .enumerate()
        .map(|(idx, (path, file))| (idx, *path, *file))
        .collect();
    let synced: Vec<AtomicUsize> = files.iter().map(|_| AtomicUsize::new(0)).collect();
    let first_err: Mutex<Option<CrustArcError>> = Mutex::new(None);
    let (clean, skipped) = run_until_stopped(&indexed, stop, force_pool, &|chunk| {
        for (idx, path, file) in chunk {
            on_sync(path);
            match file.sync_data() {
                Ok(()) => synced[*idx].store(1, Ordering::Relaxed),
                Err(err) => record_sync_error(&first_err, CrustArcError::Io(err)),
            }
        }
    });
    if !clean {
        record_sync_error(
            &first_err,
            CrustArcError::Io(std::io::Error::other("archive sync worker panicked")),
        );
    }
    // Recorded last: a real sync error takes precedence. Skipped files stay dirty.
    if skipped > 0 {
        record_sync_error(
            &first_err,
            CrustArcError::StopBudgetExceeded { unsynced: skipped },
        );
    }
    let flags = synced
        .iter()
        .map(|s| s.load(Ordering::Relaxed) == 1)
        .collect();
    let err = match first_err.into_inner() {
        Ok(err) => err,
        Err(poisoned) => poisoned.into_inner(),
    };
    (flags, err)
}

/// Issues `sync_file_range(SYNC_FILE_RANGE_WRITE)` on every `(path, file)` pair (one at a time
/// until `stop` is set, then concurrently) so kernel writeback runs across all dirty FDs before
/// the `sync_data` durability barrier.
fn prefetch_files_concurrently(files: &[(&Path, &File)], stop: &StopSignal, force_pool: bool) {
    let _ = run_until_stopped(files, stop, force_pool, &prefetch_files_chunk);
}

fn prefetch_files_chunk(files: &[(&Path, &File)]) {
    #[cfg(target_os = "linux")]
    for (_, file) in files {
        // SAFETY: `file` owns a valid open fd; `offset = 0`, `nbytes = 0` initiates
        // non-blocking background writeback over the file before `sync_data()`.
        let _ =
            unsafe { libc::sync_file_range(file.as_raw_fd(), 0, 0, libc::SYNC_FILE_RANGE_WRITE) };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = files;
}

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
    pub retention_days: Option<u64>,
}

impl ArchiveTarget {
    /// Returns `true` if `self` and `other` write to the same archive layout and path,
    /// ignoring retention-only metadata changes.
    pub fn same_writer_target(&self, other: &Self) -> bool {
        self.layout == other.layout && self.path == other.path
    }

    /// Returns the base directory root for this archive target.
    pub fn base_dir(&self) -> PathBuf {
        match self.layout {
            ArchiveLayout::Sds | ArchiveLayout::Bud | ArchiveLayout::Dlog => {
                if self.path == "/" {
                    PathBuf::from("/")
                } else {
                    let trimmed = self.path.trim_end_matches('/');
                    if trimmed.is_empty() {
                        PathBuf::from(".")
                    } else {
                        PathBuf::from(trimmed)
                    }
                }
            }
            ArchiveLayout::Custom => custom_template_base_dir(&self.path),
        }
    }
}

/// Returns `true` if two archive target slices describe identical writer layouts and paths.
pub fn same_writer_targets(a: &[ArchiveTarget], b: &[ArchiveTarget]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.same_writer_target(y))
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
    glob_existing_file_checked(pattern).ok().flatten()
}

fn glob_existing_file_checked(pattern: &str) -> Result<Option<PathBuf>, CrustArcError> {
    let is_abs = pattern.starts_with('/');
    let mut current: Vec<PathBuf> = if is_abs {
        vec![PathBuf::from("/")]
    } else {
        vec![PathBuf::new()]
    };

    let raw_segments: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    if raw_segments.contains(&"..") || raw_segments.last().is_some_and(|s| *s == ".") {
        return Ok(None);
    }
    let segments: Vec<&str> = raw_segments.into_iter().filter(|s| *s != ".").collect();
    if segments.is_empty() {
        return Ok(None);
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
                let entries = match fs::read_dir(read_target) {
                    Ok(rd) => rd,
                    Err(err) if is_fd_exhausted(&err) => return Err(CrustArcError::Io(err)),
                    Err(_) => continue,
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
            return Ok(None);
        }
        current = next;
    }

    Ok(current.pop())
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

/// A file that still ends in part of a failed write.
struct TornFile {
    /// Kept open so that the system cannot give the inode to a new file while it is marked.
    handle: Arc<File>,
    good_length: u64,
}

/// Keyed by device and inode. Process-wide, so that reopening a file (eviction, reload, a second
/// target, another name) cannot append after its torn tail.
static TORN_FILES: Mutex<BTreeMap<(u64, u64), TornFile>> = Mutex::new(BTreeMap::new());

fn torn_files() -> std::sync::MutexGuard<'static, BTreeMap<(u64, u64), TornFile>> {
    TORN_FILES.lock().unwrap_or_else(|e| e.into_inner())
}

fn file_id(meta: &fs::Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

/// What [`append`] needs from a file, so that tests can make writes and cuts fail.
trait AppendFile {
    /// Shared, so that marking the file needs no new descriptor.
    fn handle(&self) -> &Arc<File>;

    fn write_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()>;

    fn truncate(&self, length: u64) -> std::io::Result<()> {
        self.handle().set_len(length)
    }
}

impl AppendFile for Arc<File> {
    fn handle(&self) -> &Arc<File> {
        self
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        (&**self).write_all(bytes)
    }
}

/// Cuts off what an earlier failed write left on `file`; an error means it is still there.
fn heal(file: &impl AppendFile, path: &Path) -> Result<(), CrustArcError> {
    if torn_files().is_empty() {
        return Ok(());
    }
    // Read before locking: the lock covers file operations on marked files only.
    let meta = file.handle().metadata()?;
    let mut torn = torn_files();
    // Deleted files need no protection, and dropping the handle frees their space.
    torn.retain(|_, t| t.handle.metadata().map_or(true, |m| m.nlink() > 0));
    let id = file_id(&meta);
    if let Some(mark) = torn.get(&id) {
        let length = meta.len().min(mark.good_length);
        file.truncate(length).map_err(|err| {
            std::io::Error::new(
                err.kind(),
                format!(
                    "archive file '{}' ends in a partial write that cannot be cut off: {err}",
                    path.display()
                ),
            )
        })?;
        torn.remove(&id);
    }
    Ok(())
}

/// The only way bytes reach an archive file: all of them, or the file keeps its old length (at the
/// latest before the next append by this process). Relies on this process being the only writer.
fn append(file: &mut impl AppendFile, path: &Path, bytes: &[u8]) -> Result<(), CrustArcError> {
    heal(file, path)?;
    // Everything a mark needs is read before writing, so that marking cannot fail.
    let meta = file.handle().metadata()?;
    let Err(err) = file.write_bytes(bytes) else {
        return Ok(());
    };
    if let Err(cut) = file.truncate(meta.len()) {
        let mark = TornFile {
            handle: Arc::clone(file.handle()),
            good_length: meta.len(),
        };
        torn_files().insert(file_id(&meta), mark);
        error!(
            path = %path.display(),
            write_error = %err,
            truncate_error = %cut,
            "archive file is left with a partial write"
        );
    }
    Err(err.into())
}

struct ArchiveStreamGroup {
    path: PathBuf,
    file: Arc<File>,
    buf: Vec<u8>,
    dirty: bool,
    mod_time: Instant,
    utc_day: (i32, u16),
    last_access_seq: u64,
    last_sample: Option<LastSample>,
    warned_init: bool,
    warned_cont: bool,
}

impl ArchiveStreamGroup {
    /// Writes the gathered bytes. After a failure they stay for a later attempt.
    fn write_gathered(&mut self) -> Result<(), CrustArcError> {
        if self.buf.is_empty() {
            return Ok(());
        }
        append(&mut self.file, &self.path, &self.buf)?;
        self.buf.clear();
        self.dirty = true;
        Ok(())
    }
}

/// Stateful per-archive-layout writer managing per-stream buffers, Overlap Filters,
/// `RLIMIT_NOFILE` raise, and idle-FD halving eviction (`dsarchive.c`).
pub struct ArchiveDataStream {
    target: ArchiveTarget,
    buffer_capacity: usize,
    idle_timeout_secs: i64,
    overlap: OverlapFilterConfig,
    groups: HashMap<String, ArchiveStreamGroup>,
    max_open_files: usize,
    access_seq: u64,
    last_idle_check: Option<Instant>,
    simulated_fd_limit: Option<usize>,
    last_sync_count: usize,
    total_sync_calls: u64,
    /// Set once the daemon is stopping; see [`ArchiveSet::with_stop_flag`].
    stop: StopSignal,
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
        let raised = raise_rlimit_nofile();
        let max_open_files =
            compute_fd_budget(default_process_rlimit_nofile(), DEFAULT_FD_HEADROOM, None);
        Self {
            target,
            buffer_capacity,
            idle_timeout_secs,
            overlap,
            groups: HashMap::new(),
            max_open_files,
            access_seq: 0,
            last_idle_check: None,
            simulated_fd_limit: None,
            last_sync_count: 0,
            total_sync_calls: 0,
            stop: StopSignal::default(),
            eviction_events: 0,
            rlimit_raises: u64::from(raised),
            skipped_overlap: 0,
        }
    }

    fn next_access_seq(&mut self) -> u64 {
        self.access_seq = self.access_seq.wrapping_add(1);
        self.access_seq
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
            self.check_idle(None, now)?;
            return Ok(false);
        }

        let (year, yday, _, _, _, _) = header.start_time.to_yday_hms_ns()?;
        let record_day = (year, yday);

        let template = expand_layout_template(&self.target, header);
        let rendered = render_path_template(&template, header, ptype)?;
        let def_key = rendered.def_key.clone();

        if !self.groups.contains_key(&def_key) {
            if self.groups.len() >= self.max_open_files {
                let needed = self.groups.len() + 1 - self.max_open_files;
                let batch_target = needed.max((self.max_open_files / 16).clamp(1, 64));
                let _ = evict_priority_batch_slice(
                    std::slice::from_mut(self),
                    needed,
                    batch_target,
                    record_day,
                    Some((0, &def_key)),
                )?;
            }

            let (resolved_path, file) = open_rendered_file_with_recovery_slice(
                std::slice::from_mut(self),
                0,
                &rendered,
                record_day,
                now,
                None,
            )?;
            let seq = self.next_access_seq();
            self.open_and_insert_group_with_file(
                &def_key,
                resolved_path,
                file,
                raw.len(),
                ptype,
                now,
                record_day,
                seq,
            )?;
        }

        self.check_idle(Some(&def_key), now)?;

        let seq = self.next_access_seq();
        self.write_to_existing_group(&def_key, raw, header, ptype, now, record_day, seq)
    }

    #[allow(clippy::too_many_arguments)]
    fn open_and_insert_group_with_file(
        &mut self,
        def_key: &str,
        resolved_path: PathBuf,
        file: File,
        raw_len: usize,
        ptype: PacketType,
        now: Instant,
        utc_day: (i32, u16),
        seq: u64,
    ) -> Result<(), CrustArcError> {
        let file = Arc::new(file);
        // Before the tail is read: a torn one gives a wrong last sample.
        heal(&file, &resolved_path)?;
        let last_sample =
            if ptype == PacketType::Data && self.overlap.initial_overlap_secs.is_some() {
                read_last_record_end_ns_from_file(&mut &*file, raw_len)?
                    .map(LastSample::FromExistingFile)
            } else {
                None
            };

        self.groups.insert(
            def_key.to_string(),
            ArchiveStreamGroup {
                path: resolved_path,
                file,
                buf: Vec::with_capacity(self.buffer_capacity.min(4096)),
                dirty: false,
                mod_time: now,
                utc_day,
                last_access_seq: seq,
                last_sample,
                warned_init: false,
                warned_cont: false,
            },
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn write_to_existing_group(
        &mut self,
        def_key: &str,
        raw: &[u8],
        header: &RecordHeader<'_>,
        ptype: PacketType,
        now: Instant,
        utc_day: (i32, u16),
        seq: u64,
    ) -> Result<bool, CrustArcError> {
        let capacity = self.buffer_capacity;
        let overlap = self.overlap;
        let Some(group) = self.groups.get_mut(def_key) else {
            return Err(CrustArcError::Io(std::io::Error::other(
                "archive group is not open",
            )));
        };

        heal(&group.file, &group.path)?;

        if ptype == PacketType::Data {
            let check = match group.last_sample {
                Some(LastSample::FromExistingFile(end)) => overlap
                    .initial_overlap_secs
                    .map(|limit| (end, limit, &mut group.warned_init, "initial")),
                Some(LastSample::FromStream(end)) => overlap
                    .continuous_overlap_secs
                    .map(|limit| (end, limit, &mut group.warned_cont, "continuous")),
                None => None,
            };
            if let Some((end, limit, warned, filter)) = check
                && end.saturating_sub(header.start_time.as_nanos()) / 1_000_000_000 > limit
            {
                if !std::mem::replace(warned, true) {
                    warn!(
                        path = %group.path.display(),
                        "{filter} overlap filter: skipping records"
                    );
                }
                self.skipped_overlap = self.skipped_overlap.saturating_add(1);
                return Ok(false);
            }
        }

        if group.buf.len() + raw.len() > capacity {
            group.write_gathered()?;
        }
        if raw.len() > capacity {
            append(&mut group.file, &group.path, raw)?;
            group.dirty = true;
        } else {
            group.buf.extend_from_slice(raw);
        }

        group.mod_time = now;
        group.last_access_seq = seq;
        group.utc_day = group.utc_day.max(utc_day);
        group.warned_cont = false;
        if ptype == PacketType::Data
            && (overlap.initial_overlap_secs.is_some() || overlap.continuous_overlap_secs.is_some())
        {
            group.last_sample = Some(LastSample::FromStream(header.end_time().as_nanos()));
        }
        Ok(true)
    }

    /// Closes idle files other than `exclude_key`, looking again only after a quarter of the idle
    /// timeout (1 to 30 s) so that a record does not cost a scan of every open file.
    fn check_idle(&mut self, exclude_key: Option<&str>, now: Instant) -> Result<(), CrustArcError> {
        let every = Duration::from_secs((self.idle_timeout_secs / 4).clamp(1, 30) as u64);
        if self
            .last_idle_check
            .is_some_and(|last| now.saturating_duration_since(last) < every)
        {
            return Ok(());
        }
        self.last_idle_check = Some(now);
        self.close_idle_at(self.idle_timeout_secs, exclude_key, now)?;
        Ok(())
    }

    /// Phase 1 of two-phase flush: write every non-empty RAM buffer to its open `File`
    /// and mark each written group `dirty = true` without issuing `sync_data()`.
    pub fn flush_buffers(&mut self, now: Instant) -> Result<usize, CrustArcError> {
        let mut flushed = 0usize;
        for group in self.groups.values_mut() {
            if !group.buf.is_empty() {
                group.write_gathered()?;
                group.mod_time = now;
                flushed += 1;
            }
        }
        Ok(flushed)
    }

    /// Phase 2 of 3-phase flush: hint kernel writeback asynchronously across all dirty FDs
    /// (`sync_file_range(SYNC_FILE_RANGE_WRITE)`) so SSD/kernel queues batch dirty pages in
    /// parallel before the `sync_data()` (`fdatasync`) durability barriers.
    pub fn prefetch_writeback_dirty(&self) {
        self.prefetch_writeback(false);
    }

    fn prefetch_writeback(&self, force_pool: bool) {
        let files: Vec<(&Path, &File)> = self
            .groups
            .values()
            .filter(|group| group.dirty)
            .map(|group| (group.path.as_path(), &*group.file))
            .collect();
        prefetch_files_concurrently(&files, &self.stop, force_pool);
    }

    /// Phase 3 of 3-phase flush: call `sync_data()` only on dirty FDs, clearing `dirty = false`.
    pub fn sync_dirty(&mut self) -> Result<usize, CrustArcError> {
        self.sync_dirty_with_hook(|_| {})
    }

    /// Syncs dirty FDs concurrently (see [`SYNC_THREADS`]) and counts only successful syncs. A
    /// failed file stays `dirty` and the first error is returned after every worker joined.
    #[doc(hidden)]
    pub fn sync_dirty_with_hook<F>(&mut self, on_sync: F) -> Result<usize, CrustArcError>
    where
        F: Fn(&Path) + Sync,
    {
        self.sync_dirty_inner(&on_sync, false)
    }

    fn sync_dirty_inner(
        &mut self,
        on_sync: &(dyn Fn(&Path) + Sync),
        force_pool: bool,
    ) -> Result<usize, CrustArcError> {
        let mut dirty_keys: Vec<String> = Vec::new();
        let mut files: Vec<(&Path, &File)> = Vec::new();
        for (key, group) in &self.groups {
            if group.dirty {
                dirty_keys.push(key.clone());
                files.push((group.path.as_path(), &group.file));
            }
        }
        let (synced, err) = sync_files_concurrently(&files, on_sync, &self.stop, force_pool);
        let mut count = 0usize;
        for (key, ok) in dirty_keys.iter().zip(synced) {
            if ok && let Some(group) = self.groups.get_mut(key) {
                group.dirty = false;
                count += 1;
            }
        }
        self.total_sync_calls = self.total_sync_calls.saturating_add(count as u64);
        self.last_sync_count = count;
        match err {
            Some(err) => Err(err),
            None => Ok(count),
        }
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
        F: Fn(&Path) + Sync,
    {
        self.flush_all_inner(sync, now, &on_sync, false)
    }

    fn flush_all_inner(
        &mut self,
        sync: bool,
        now: Instant,
        on_sync: &(dyn Fn(&Path) + Sync),
        force_pool: bool,
    ) -> Result<(), CrustArcError> {
        self.flush_buffers(now)?;
        if sync {
            self.prefetch_writeback(force_pool);
            self.sync_dirty_inner(on_sync, force_pool)?;
        } else {
            self.last_sync_count = 0;
        }
        Ok(())
    }

    fn idle_keys(
        &self,
        idle_timeout_secs: i64,
        exclude_key: Option<&str>,
        now: Instant,
    ) -> Vec<String> {
        self.groups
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
            .collect()
    }

    fn flush_group_buffers_for_keys(&mut self, keys: &[String]) -> Result<(), CrustArcError> {
        for key in keys {
            if let Some(group) = self.groups.get_mut(key) {
                group.write_gathered()?;
            }
        }
        Ok(())
    }

    fn prefetch_group_writeback_for_keys(&self, keys: &[String]) {
        let files: Vec<(&Path, &File)> = keys
            .iter()
            .filter_map(|key| self.groups.get(key))
            .filter(|group| group.dirty)
            .map(|group| (group.path.as_path(), &*group.file))
            .collect();
        prefetch_files_concurrently(&files, &self.stop, false);
    }

    fn sync_group_dirty_for_keys(&mut self, keys: &[String]) -> Result<(), CrustArcError> {
        let mut dirty_keys: Vec<String> = Vec::new();
        let mut files: Vec<(&Path, &File)> = Vec::new();
        for key in keys {
            if let Some(group) = self.groups.get(key)
                && group.dirty
            {
                dirty_keys.push(key.clone());
                files.push((group.path.as_path(), &group.file));
            }
        }
        let (synced, err) = sync_files_concurrently(&files, &|_| {}, &self.stop, false);
        let mut count = 0u64;
        for (key, ok) in dirty_keys.iter().zip(synced) {
            if ok && let Some(group) = self.groups.get_mut(key) {
                group.dirty = false;
                count += 1;
            }
        }
        self.total_sync_calls = self.total_sync_calls.saturating_add(count);
        match err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn remove_group_keys(&mut self, keys: &[String]) -> usize {
        let mut closed = 0usize;
        for key in keys {
            if self.groups.remove(key).is_some() {
                closed += 1;
            }
        }
        if closed > 0 {
            self.eviction_events = self.eviction_events.saturating_add(closed as u64);
        }
        closed
    }

    fn collect_eviction_candidates(
        &self,
        stream_idx: usize,
        exclude_key: Option<&str>,
    ) -> Vec<EvictionCandidate> {
        self.groups
            .iter()
            .filter_map(|(key, group)| {
                if exclude_key == Some(key.as_str()) {
                    return None;
                }
                Some(EvictionCandidate {
                    stream_idx,
                    key: key.clone(),
                    utc_day: group.utc_day,
                    mod_time: group.mod_time,
                    last_access_seq: group.last_access_seq,
                })
            })
            .collect()
    }

    /// Close all stream groups idle for strictly longer than `idle_timeout_secs` at `now`.
    pub fn close_idle_at(
        &mut self,
        idle_timeout_secs: i64,
        exclude_key: Option<&str>,
        now: Instant,
    ) -> Result<usize, CrustArcError> {
        let selected: Vec<(usize, String)> = self
            .idle_keys(idle_timeout_secs, exclude_key, now)
            .into_iter()
            .map(|k| (0, k))
            .collect();
        evict_selected_slice(std::slice::from_mut(self), selected)
    }

    /// Flush, sync, and close all open stream files cleanly.
    pub fn shutdown(&mut self, now: Instant) -> Result<(), CrustArcError> {
        self.flush_all_inner(true, now, &|_| {}, true)?;
        self.groups.clear();
        Ok(())
    }

    fn prepare_and_open_once(
        &self,
        rendered: &RenderedPath,
        simulated_emfile: bool,
    ) -> Result<(PathBuf, File), CrustArcError> {
        if simulated_emfile {
            return Err(CrustArcError::Io(std::io::Error::from_raw_os_error(
                libc::EMFILE,
            )));
        }

        let resolved_path = if rendered.non_def_count > 0
            && let Some(ref pattern) = rendered.glob_pattern
            && let Some(existing) = glob_existing_file_checked(pattern)?
        {
            existing
        } else {
            rendered.path.clone()
        };

        let canon_base = self.verify_path_containment(&resolved_path)?;
        if let Some(parent) = resolved_path.parent()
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

        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&resolved_path)?;
        Ok((resolved_path, file))
    }
    pub fn archive_base_dir(&self) -> PathBuf {
        self.target.base_dir()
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
    simulated_fd_limit: Option<usize>,
    max_open_files: usize,
    access_seq: u64,
    /// Sticky for the run: an archive flush or sync failed. Linux reports a writeback error only
    /// once per fd, so a retry can succeed and hide it; the State File must not advance past
    /// records that may be lost.
    sync_failed: bool,
}

impl ArchiveSet {
    pub fn new(
        targets: Vec<ArchiveTarget>,
        buffer_blocks: usize,
        idle_timeout_secs: i64,
        overlap: OverlapFilterConfig,
    ) -> Self {
        let _ = raise_rlimit_nofile();
        let max_open_files =
            compute_fd_budget(default_process_rlimit_nofile(), DEFAULT_FD_HEADROOM, None);
        let buffer_capacity = buffer_blocks.saturating_mul(BUFFER_BLOCK_BYTES);
        let streams = targets
            .into_iter()
            .map(|t| ArchiveDataStream::new(t, buffer_capacity, idle_timeout_secs, overlap))
            .collect();
        Self {
            streams,
            simulated_fd_limit: None,
            max_open_files,
            access_seq: 0,
            sync_failed: false,
        }
    }

    /// Whether the State File may advance on exit: `save_on_exit` and no archive flush or sync
    /// has failed in this run.
    pub fn may_save_state_on_exit(&self, save_on_exit: bool) -> bool {
        save_on_exit && !self.sync_failed
    }

    /// Keeps [`Self::sync_failed`] set once an archive flush or sync fails.
    fn note_failure<T>(&mut self, res: &Result<T, CrustArcError>) {
        if res.is_err() {
            self.sync_failed = true;
        }
    }

    /// Configure an explicit proactive open-FD cap across all archive targets
    /// (clamped safely below `RLIMIT_NOFILE - headroom`).
    pub fn with_max_open_files(mut self, max_open_files: Option<usize>) -> Self {
        self.max_open_files = compute_fd_budget_with_warn(max_open_files);
        self
    }

    /// Shares the daemon's stop flag with every stream. While it is unset, dirty files sync one at
    /// a time (a burst of concurrent `fdatasync`s stalls the journal, and with it the mmapped
    /// ring); once it is set, the rest of the checkpoint syncs on [`SYNC_THREADS`] threads.
    pub fn with_stop_flag(mut self, stop: Arc<AtomicBool>) -> Self {
        let stop = StopSignal {
            flag: stop,
            ..StopSignal::default()
        };
        for stream in &mut self.streams {
            stream.stop = stop.clone();
        }
        self
    }

    /// Test hook: overrides [`STOP_SYNC_BUDGET`]. Call after [`Self::with_stop_flag`].
    #[doc(hidden)]
    pub fn with_stop_budget(mut self, budget: Duration) -> Self {
        for stream in &mut self.streams {
            stream.stop.budget = budget;
        }
        self
    }

    /// Test hook to simulate an `EMFILE` ceiling across the [`ArchiveSet`].
    pub fn with_simulated_fd_limit(mut self, max_fds: usize) -> Self {
        self.simulated_fd_limit = Some(max_fds);
        self
    }

    fn next_access_seq(&mut self) -> u64 {
        self.access_seq = self.access_seq.wrapping_add(1);
        self.access_seq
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

    /// Total number of currently open archive FDs across all targets.
    pub fn open_stream_count(&self) -> usize {
        self.streams
            .iter()
            .map(ArchiveDataStream::open_stream_count)
            .sum()
    }

    /// Snapshot all file paths currently held open across all archive targets.
    pub fn open_file_paths(&self) -> HashSet<PathBuf> {
        let mut paths = HashSet::with_capacity(self.open_stream_count());
        for stream in &self.streams {
            for group in stream.groups.values() {
                paths.insert(group.path.clone());
            }
        }
        paths
    }

    /// Effective proactive open-FD budget across all archive targets.
    pub fn max_open_files(&self) -> usize {
        self.max_open_files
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
        let res = (|| {
            for stream in &mut self.streams {
                let timeout = stream.idle_timeout_secs;
                total_closed += stream.close_idle_at(timeout, None, now)?;
            }
            Ok(total_closed)
        })();
        self.note_failure(&res);
        res
    }

    /// Write one raw miniSEED record to every configured archive target.
    pub fn archive_record(&mut self, raw: &[u8]) -> Result<bool, CrustArcError> {
        self.archive_record_at(raw, Instant::now())
    }

    /// Write one raw miniSEED record to every configured archive target at `now`.
    pub fn archive_record_at(&mut self, raw: &[u8], now: Instant) -> Result<bool, CrustArcError> {
        let header = parse_header(raw)?;
        let Some(ptype) = classify_record(raw, &header) else {
            return Ok(false);
        };
        let (year, yday, _, _, _, _) = header.start_time.to_yday_hms_ns()?;
        let record_day = (year, yday);

        let mut archived_any = false;
        for idx in 0..self.streams.len() {
            if self.streams[idx].target.layout == ArchiveLayout::Bud && ptype != PacketType::Data {
                let checked = self.streams[idx].check_idle(None, now);
                self.note_failure(&checked);
                checked?;
                continue;
            }
            let template = expand_layout_template(&self.streams[idx].target, &header);
            let rendered = render_path_template(&template, &header, ptype)?;
            let def_key = rendered.def_key.clone();

            if !self.streams[idx].groups.contains_key(&def_key) {
                let total_open = self.open_stream_count();
                if total_open >= self.max_open_files {
                    let needed = total_open + 1 - self.max_open_files;
                    let batch_target = needed.max((self.max_open_files / 16).clamp(1, 64));
                    let evicted = evict_priority_batch_slice(
                        &mut self.streams,
                        needed,
                        batch_target,
                        record_day,
                        Some((idx, &def_key)),
                    );
                    self.note_failure(&evicted);
                    evicted?;
                }

                // Recovery from FD exhaustion flushes other files, so a failure counts.
                let opened = open_rendered_file_with_recovery_slice(
                    &mut self.streams,
                    idx,
                    &rendered,
                    record_day,
                    now,
                    self.simulated_fd_limit,
                );
                self.note_failure(&opened);
                let (resolved_path, file) = opened?;
                let seq = self.next_access_seq();
                let inserted = self.streams[idx].open_and_insert_group_with_file(
                    &def_key,
                    resolved_path,
                    file,
                    raw.len(),
                    ptype,
                    now,
                    record_day,
                    seq,
                );
                self.note_failure(&inserted);
                inserted?;
            }

            let checked = self.streams[idx].check_idle(Some(&def_key), now);
            self.note_failure(&checked);
            checked?;

            let seq = self.next_access_seq();
            let written = self.streams[idx]
                .write_to_existing_group(&def_key, raw, &header, ptype, now, record_day, seq);
            self.note_failure(&written);
            if written? {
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
        let res = (|| {
            for stream in &mut self.streams {
                flushed += stream.flush_buffers(now)?;
                stream.last_sync_count = 0;
            }
            Ok(flushed)
        })();
        self.note_failure(&res);
        res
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
        on_sync: F,
    ) -> Result<(), CrustArcError>
    where
        F: Fn(&Path) + Sync,
    {
        let res = self.flush_all_inner(sync, &on_sync, false);
        self.note_failure(&res);
        res
    }

    fn flush_all_inner(
        &mut self,
        sync: bool,
        on_sync: &(dyn Fn(&Path) + Sync),
        force_pool: bool,
    ) -> Result<(), CrustArcError> {
        let now = Instant::now();
        // Phase 1: write all non-empty RAM buffers across all archive targets into OS page cache.
        for stream in &mut self.streams {
            stream.flush_buffers(now)?;
        }
        if sync {
            // Phase 2: initiate parallel writeback across all dirty FDs across all archive targets.
            for stream in &self.streams {
                stream.prefetch_writeback(force_pool);
            }
            // Phase 3: sync_data only dirty FDs across all archive targets.
            for stream in &mut self.streams {
                stream.sync_dirty_inner(on_sync, force_pool)?;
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
        // Always on the pool, even if the daemon's stop flag is not set (a reload).
        let res = self.flush_all_inner(true, &|_| {}, true);
        self.note_failure(&res);
        if res.is_ok() {
            for stream in &mut self.streams {
                stream.groups.clear();
            }
        }
        res
    }
}

const TAIL_SCAN_WINDOWS: [usize; 3] = [64 * 1024, 1024 * 1024, 10 * 1024 * 1024];

fn read_last_record_end_ns_from_file(
    file: &mut &File,
    expected_reclen: usize,
) -> Result<Option<i64>, CrustArcError> {
    let res = read_last_record_end_ns_inner(file, expected_reclen);
    file.seek(SeekFrom::End(0))?;
    res
}

fn read_last_record_end_ns_inner(
    file: &mut &File,
    expected_reclen: usize,
) -> Result<Option<i64>, CrustArcError> {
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

struct EvictionCandidate {
    stream_idx: usize,
    key: String,
    utc_day: (i32, u16),
    mod_time: Instant,
    last_access_seq: u64,
}

fn evict_selected_slice(
    streams: &mut [ArchiveDataStream],
    selected: Vec<(usize, String)>,
) -> Result<usize, CrustArcError> {
    if selected.is_empty() {
        return Ok(0);
    }
    let mut per_stream: Vec<Vec<String>> = vec![Vec::new(); streams.len()];
    for (idx, key) in selected {
        if idx < per_stream.len() {
            per_stream[idx].push(key);
        }
    }
    let by_stream: Vec<(usize, Vec<String>)> = per_stream
        .into_iter()
        .enumerate()
        .filter(|(_, keys)| !keys.is_empty())
        .collect();

    for (idx, keys) in &by_stream {
        streams[*idx].flush_group_buffers_for_keys(keys)?;
    }
    for (idx, keys) in &by_stream {
        streams[*idx].prefetch_group_writeback_for_keys(keys);
    }
    for (idx, keys) in &by_stream {
        streams[*idx].sync_group_dirty_for_keys(keys)?;
    }
    let mut closed = 0usize;
    for (idx, keys) in &by_stream {
        closed += streams[*idx].remove_group_keys(keys);
    }
    Ok(closed)
}

fn select_eviction_keys(
    mut candidates: Vec<EvictionCandidate>,
    needed: usize,
    batch_target: usize,
    record_day: (i32, u16),
) -> Vec<(usize, String)> {
    if candidates.is_empty() || batch_target == 0 {
        return Vec::new();
    }
    candidates.sort_by_key(|c| {
        (
            c.utc_day >= record_day,
            (c.utc_day < record_day).then_some(c.utc_day),
            c.mod_time,
            c.last_access_seq,
        )
    });
    let prior_count = candidates
        .iter()
        .take_while(|c| c.utc_day < record_day)
        .count();
    let take_count = if prior_count >= needed {
        batch_target.min(prior_count)
    } else {
        batch_target.min(candidates.len())
    };
    candidates
        .into_iter()
        .take(take_count)
        .map(|c| (c.stream_idx, c.key))
        .collect()
}

fn evict_priority_batch_slice(
    streams: &mut [ArchiveDataStream],
    needed: usize,
    batch_target: usize,
    record_day: (i32, u16),
    exclude: Option<(usize, &str)>,
) -> Result<usize, CrustArcError> {
    if batch_target == 0 {
        return Ok(0);
    }
    let mut candidates = Vec::new();
    for (idx, stream) in streams.iter().enumerate() {
        let excl = exclude.and_then(|(ex_idx, ex_key)| (ex_idx == idx).then_some(ex_key));
        candidates.extend(stream.collect_eviction_candidates(idx, excl));
    }
    let selected = select_eviction_keys(candidates, needed, batch_target, record_day);
    evict_selected_slice(streams, selected)
}

fn close_idle_halving_slice(
    streams: &mut [ArchiveDataStream],
    exclude: Option<(usize, &str)>,
    now: Instant,
) -> Result<usize, CrustArcError> {
    let mut timeout = streams
        .iter()
        .map(|s| s.idle_timeout_secs.max(0))
        .max()
        .unwrap_or(0);
    loop {
        let mut selected = Vec::new();
        for (idx, stream) in streams.iter().enumerate() {
            let eff_timeout = timeout.min(stream.idle_timeout_secs.max(0));
            let excl = exclude.and_then(|(ex_idx, ex_key)| (ex_idx == idx).then_some(ex_key));
            for key in stream.idle_keys(eff_timeout, excl, now) {
                selected.push((idx, key));
            }
        }
        let evicted = evict_selected_slice(streams, selected)?;
        if evicted > 0 || timeout <= 0 {
            return Ok(evicted);
        }
        timeout = if timeout == 1 {
            0
        } else {
            (timeout / 2).saturating_sub(1)
        };
    }
}

fn open_rendered_file_with_recovery_slice(
    streams: &mut [ArchiveDataStream],
    stream_idx: usize,
    rendered: &RenderedPath,
    record_day: (i32, u16),
    now: Instant,
    set_simulated_fd_limit: Option<usize>,
) -> Result<(PathBuf, File), CrustArcError> {
    let mut reactive_attempts = 0usize;
    loop {
        let total_open: usize = streams
            .iter()
            .map(ArchiveDataStream::open_stream_count)
            .sum();
        let simulated_emfile = set_simulated_fd_limit.is_some_and(|limit| total_open >= limit)
            || streams[stream_idx]
                .simulated_fd_limit
                .is_some_and(|limit| streams[stream_idx].groups.len() >= limit);

        match streams[stream_idx].prepare_and_open_once(rendered, simulated_emfile) {
            Ok(res) => return Ok(res),
            Err(CrustArcError::Io(err))
                if is_fd_exhausted(&err) && reactive_attempts < MAX_REACTIVE_EMFILE_RETRIES =>
            {
                reactive_attempts += 1;
                let mut evicted =
                    close_idle_halving_slice(streams, Some((stream_idx, &rendered.def_key)), now)?;
                if evicted == 0 {
                    let batch = (total_open / 16).clamp(1, 64);
                    evicted = evict_priority_batch_slice(
                        streams,
                        1,
                        batch,
                        record_day,
                        Some((stream_idx, &rendered.def_key)),
                    )?;
                }
                if evicted == 0 {
                    return Err(CrustArcError::Io(err));
                }
            }
            Err(err) => return Err(err),
        }
    }
}

fn current_rlimit_nofile() -> Option<usize> {
    let mut rlim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `rlim` is a valid stack-allocated `libc::rlimit` struct passed to POSIX `getrlimit`.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) };
    if rc != 0 {
        return None;
    }
    if rlim.rlim_cur == libc::RLIM_INFINITY {
        Some(MAX_RLIMIT_NOFILE_CAP)
    } else {
        usize::try_from(rlim.rlim_cur).ok()
    }
}

fn default_process_rlimit_nofile() -> usize {
    current_rlimit_nofile().unwrap_or(1024)
}

fn effective_fd_headroom(rlimit_nofile: usize, requested_headroom: usize) -> usize {
    if rlimit_nofile <= 1 {
        0
    } else if rlimit_nofile <= requested_headroom.saturating_mul(2) {
        (rlimit_nofile / 4).max(1)
    } else {
        requested_headroom
    }
}

fn compute_fd_budget(
    rlimit_nofile: usize,
    headroom: usize,
    configured_max: Option<usize>,
) -> usize {
    let eff_headroom = effective_fd_headroom(rlimit_nofile, headroom);
    let safe_cap = rlimit_nofile.saturating_sub(eff_headroom).max(1);
    match configured_max {
        Some(limit) => limit.clamp(1, safe_cap),
        None => safe_cap,
    }
}

fn compute_fd_budget_with_warn(configured_max: Option<usize>) -> usize {
    let rlimit = default_process_rlimit_nofile();
    let safe_cap = compute_fd_budget(rlimit, DEFAULT_FD_HEADROOM, None);
    if let Some(req) = configured_max
        && req > safe_cap
    {
        warn!(
            requested = req,
            safe_cap,
            rlimit,
            headroom = DEFAULT_FD_HEADROOM,
            "configured max_open_files exceeds safe RLIMIT_NOFILE headroom; clamping"
        );
    }
    compute_fd_budget(rlimit, DEFAULT_FD_HEADROOM, configured_max)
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
        let target = if rlim.rlim_max == libc::RLIM_INFINITY {
            MAX_RLIMIT_NOFILE_CAP as libc::rlim_t
        } else {
            rlim.rlim_max.min(MAX_RLIMIT_NOFILE_CAP as libc::rlim_t)
        };
        if rlim.rlim_cur >= target {
            return false;
        }
        rlim.rlim_cur = target;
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
            retention_days: None,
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
            retention_days: None,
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

    #[test]
    fn panicking_sync_worker_becomes_an_error() {
        let dir = TempDir::new().unwrap();
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: dir.path().to_string_lossy().into_owned(),
                retention_days: None,
            }],
            10,
            300,
            OverlapFilterConfig::default(),
        )
        .with_stop_flag(Arc::new(AtomicBool::new(true)));
        for i in 0..8u8 {
            let rec = make_record(&format!("PN{i:02}"), i);
            assert!(set.archive_record(&rec).unwrap());
        }
        assert_eq!(set.flush_buffers().unwrap(), 8);
        // Stopping and one file per worker, so the hook panics on a worker thread, not the caller.
        let res = set.streams_mut()[0].sync_dirty_with_hook(|_| panic!("boom"));
        assert!(res.is_err(), "a worker panic must become an error");
        assert_eq!(set.dirty_fd_count(), 8, "nothing was synced");
    }

    #[test]
    fn sync_failure_stays_sticky_after_a_successful_retry() {
        use std::io::pipe;
        use std::os::fd::OwnedFd;

        let dir = TempDir::new().unwrap();
        let mut set = ArchiveSet::new(
            vec![ArchiveTarget {
                layout: ArchiveLayout::Sds,
                path: dir.path().to_string_lossy().into_owned(),
                retention_days: None,
            }],
            10,
            300,
            OverlapFilterConfig::default(),
        );
        let rec = make_record("STKY", 0);
        assert!(set.archive_record(&rec).unwrap());
        assert!(set.may_save_state_on_exit(true));

        // A pipe fd rejects fdatasync with EINVAL, like a file whose writeback failed.
        let key = set.streams[0].groups.keys().next().unwrap().clone();
        let path = set.streams[0].groups[&key].path.clone();
        let (reader, writer) = pipe().unwrap();
        let fd: OwnedFd = writer.into();
        let group = set.streams[0].groups.get_mut(&key).unwrap();
        group.file = Arc::new(File::from(fd));
        group.dirty = true;

        assert!(set.flush_all(true).is_err());
        assert!(!set.may_save_state_on_exit(true));
        drop(reader);

        // Linux reports a writeback error only once per fd, so a retry on a healthy file succeeds.
        let group = set.streams[0].groups.get_mut(&key).unwrap();
        group.file = Arc::new(OpenOptions::new().append(true).open(&path).unwrap());
        group.dirty = true;
        set.flush_all(true).unwrap();
        assert_eq!(set.dirty_fd_count(), 0);
        assert!(
            !set.may_save_state_on_exit(true),
            "a later successful sync must not clear the sticky failure"
        );

        // Exit path: shutdown succeeds, yet the State File must still not be advanced.
        set.shutdown().unwrap();
        assert!(!set.may_save_state_on_exit(true));
    }

    fn record(start_secs: u32, len: usize) -> Vec<u8> {
        record_of("STA", start_secs, len)
    }

    /// A miniSEED 2 record of 100 samples at 100 Hz (1 s long), starting `start_secs` into a day.
    fn record_of(station: &str, start_secs: u32, len: usize) -> Vec<u8> {
        let mut r = vec![0u8; len];
        r[..8].copy_from_slice(b"000001D ");
        r[8..20].copy_from_slice(format!("{station:<5}00BHZXX").as_bytes());
        r[20..22].copy_from_slice(&2025u16.to_be_bytes());
        r[22..24].copy_from_slice(&40u16.to_be_bytes());
        r[25] = (start_secs / 60) as u8;
        r[26] = (start_secs % 60) as u8;
        r[30..32].copy_from_slice(&100u16.to_be_bytes());
        r[32..34].copy_from_slice(&100i16.to_be_bytes());
        r[34..36].copy_from_slice(&1i16.to_be_bytes());
        r[39] = 1;
        r[44..46].copy_from_slice(&64u16.to_be_bytes());
        r[46..48].copy_from_slice(&48u16.to_be_bytes());
        r[48..50].copy_from_slice(&1000u16.to_be_bytes());
        r[52] = 1;
        r[53] = 1;
        r[54] = len.trailing_zeros() as u8;
        r[64..68].copy_from_slice(&start_secs.to_be_bytes());
        r
    }

    fn writer(
        dir: &Path,
        capacity: usize,
        timeout: i64,
        overlap: OverlapFilterConfig,
    ) -> ArchiveDataStream {
        let target = ArchiveTarget {
            layout: ArchiveLayout::Custom,
            path: format!("{}/%s", dir.display()),
            retention_days: None,
        };
        ArchiveDataStream::new(target, capacity, timeout, overlap)
    }

    fn put(stream: &mut ArchiveDataStream, raw: &[u8], now: Instant) -> bool {
        let header = parse_header(raw).unwrap();
        stream
            .write_record_at(raw, &header, PacketType::Data, now)
            .unwrap()
    }

    #[test]
    fn buffered_records_reach_disk_in_order_and_whole() {
        for capacity in [0, 128, 256, 300] {
            let dir = tempfile::tempdir().unwrap();
            let mut s = writer(dir.path(), capacity, 300, OverlapFilterConfig::default());
            let t0 = Instant::now();
            let records = [
                record(0, 128),
                record(1, 128),
                record(2, 512),
                record(3, 128),
            ];
            let mut all = Vec::new();
            for raw in &records {
                assert!(put(&mut s, raw, t0));
                all.extend_from_slice(raw);
                let group = s.groups.values().next().unwrap();
                assert!(group.buf.len() <= capacity);
                let disk = fs::read(dir.path().join("STA")).unwrap();
                assert_eq!([disk, group.buf.clone()].concat(), all);
                assert_eq!(group.dirty, group.buf.len() < all.len());
            }
            s.shutdown(t0).unwrap();
            assert_eq!(fs::read(dir.path().join("STA")).unwrap(), all);
        }
    }

    #[test]
    fn continuous_overlap_uses_whole_seconds_and_warns_per_run() {
        let dir = tempfile::tempdir().unwrap();
        let overlap = OverlapFilterConfig {
            initial_overlap_secs: None,
            continuous_overlap_secs: Some(2),
        };
        let mut s = writer(dir.path(), 4096, 300, overlap);
        let t0 = Instant::now();
        let later = t0 + Duration::from_secs(1);
        assert!(put(&mut s, &record(10, 128), t0)); // last sample at 10.99 s
        assert!(!put(&mut s, &record(7, 128), later)); // 3.99 s before it
        let group = s.groups.values().next().unwrap();
        assert!(group.warned_cont);
        assert_eq!((group.mod_time, group.buf.len()), (t0, 128));
        assert_eq!(s.skipped_overlap, 1);
        assert!(put(&mut s, &record(8, 128), later)); // 2.99 s before: within the limit
        assert!(!s.groups.values().next().unwrap().warned_cont);
    }

    #[test]
    fn initial_overlap_applies_to_the_end_read_from_an_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("STA"), record(10, 128)).unwrap();
        let overlap = OverlapFilterConfig {
            initial_overlap_secs: Some(0),
            continuous_overlap_secs: None,
        };
        let mut s = writer(dir.path(), 0, 300, overlap);
        let t0 = Instant::now();
        assert!(!put(&mut s, &record(9, 128), t0));
        assert!(put(&mut s, &record(11, 128), t0));
        // The end now comes from this run, where no filter is on.
        assert!(put(&mut s, &record(1, 128), t0));
        assert_eq!(s.skipped_overlap, 1);
    }

    #[test]
    fn idle_files_close_while_another_keeps_receiving() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = writer(dir.path(), 4096, 8, OverlapFilterConfig::default());
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        put(&mut s, &record_of("OLD", 0, 128), at(0));
        put(&mut s, &record(0, 128), at(0));
        put(&mut s, &record(1, 128), at(8));
        assert_eq!(s.open_stream_count(), 2); // idle for the timeout, not longer
        put(&mut s, &record(2, 128), at(9));
        assert_eq!(s.open_stream_count(), 2); // looked 1 s ago; the share is 2 s
        put(&mut s, &record(3, 128), at(10));
        assert_eq!(s.open_stream_count(), 1);
        assert_eq!(fs::read(dir.path().join("OLD")).unwrap().len(), 128);
        // The file about to be written is never closed, however long it sat.
        put(&mut s, &record(4, 128), at(100));
        assert_eq!((s.open_stream_count(), s.eviction_events), (1, 1));
    }

    /// Writes `room` bytes to a real file, then fails like a full disk.
    struct FullDisk {
        file: Arc<File>,
        room: usize,
        cuttable: bool,
    }

    impl FullDisk {
        fn open(path: &Path, room: usize, cuttable: bool) -> Self {
            let file = OpenOptions::new().create(true).append(true).open(path);
            Self {
                file: Arc::new(file.unwrap()),
                room,
                cuttable,
            }
        }
    }

    impl AppendFile for FullDisk {
        fn handle(&self) -> &Arc<File> {
            &self.file
        }

        fn write_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
            let n = bytes.len().min(self.room);
            self.room -= n;
            (&*self.file).write_all(&bytes[..n])?;
            if n < bytes.len() {
                return Err(std::io::Error::from_raw_os_error(libc::ENOSPC));
            }
            Ok(())
        }

        fn truncate(&self, length: u64) -> std::io::Result<()> {
            if !self.cuttable {
                return Err(std::io::Error::from_raw_os_error(libc::EIO));
            }
            self.file.set_len(length)
        }
    }

    /// A file holding "old" followed by the first two bytes of a record that could not be cut.
    fn tear(path: &Path) {
        fs::write(path, b"old").unwrap();
        let mut file = FullDisk::open(path, 2, false);
        assert!(append(&mut file, path, b"record").is_err());
        assert_eq!(fs::read(path).unwrap(), b"oldre");
    }

    fn id_of(path: &Path) -> (u64, u64) {
        file_id(&fs::metadata(path).unwrap())
    }

    fn is_marked(path: &Path) -> bool {
        torn_files().contains_key(&id_of(path))
    }

    #[test]
    fn a_failed_append_is_cut_back_at_once_or_before_the_next_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cut");
        fs::write(&path, b"old").unwrap();
        assert!(append(&mut FullDisk::open(&path, 2, true), &path, b"record").is_err());
        assert_eq!(fs::read(&path).unwrap(), b"old");
        assert!(!is_marked(&path));

        let path = dir.path().join("torn");
        fs::write(&path, b"old").unwrap();
        let mut torn = FullDisk::open(&path, 2, false);
        let first = Arc::clone(&torn.file);
        assert!(append(&mut torn, &path, b"record").is_err());
        // Refused as long as the cut fails, healed as soon as it works.
        let mut file = FullDisk::open(&path, 100, false);
        assert!(append(&mut file, &path, b"record").is_err());
        assert_eq!(fs::read(&path).unwrap(), b"oldre");
        // The mark shares the open handle: no descriptor had to be duplicated for it.
        assert!(Arc::ptr_eq(&torn_files()[&id_of(&path)].handle, &first));
        file.cuttable = true;
        append(&mut file, &path, b"record").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"oldrecord");
        assert!(!is_marked(&path));
    }

    #[test]
    fn a_torn_file_is_known_under_another_name() {
        let dir = tempfile::tempdir().unwrap();
        let (path, link) = (dir.path().join("a"), dir.path().join("b"));
        tear(&path);
        fs::hard_link(&path, &link).unwrap();
        fs::remove_file(&path).unwrap();
        assert!(append(&mut FullDisk::open(&link, 100, false), &link, b"x").is_err());
        append(&mut FullDisk::open(&link, 100, true), &link, b"record").unwrap();
        assert_eq!(fs::read(&link).unwrap(), b"oldrecord");
    }

    #[test]
    fn a_new_file_under_a_torn_files_path_is_not_touched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a");
        tear(&path);
        let old = id_of(&path);
        fs::remove_file(&path).unwrap();
        fs::write(&path, b"new file, longer than the old one").unwrap();
        // It cannot have the old inode while that is held, and it needs no cut.
        append(&mut FullDisk::open(&path, 100, false), &path, b"!").unwrap();
        assert_eq!(
            fs::read(&path).unwrap(),
            b"new file, longer than the old one!"
        );
        assert!(!torn_files().contains_key(&old));
    }

    #[test]
    fn a_torn_file_that_cannot_be_cut_fails_to_open_and_keeps_its_overlap_check() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("STA");
        fs::write(&path, record(10, 128)).unwrap();
        assert!(append(&mut FullDisk::open(&path, 2, false), &path, b"record").is_err());

        let overlap = OverlapFilterConfig {
            initial_overlap_secs: Some(0),
            continuous_overlap_secs: None,
        };
        let mut s = writer(dir.path(), 0, 300, overlap);
        let t0 = Instant::now();
        // A read-only handle cannot cut.
        let opened = s.open_and_insert_group_with_file(
            "STA",
            path.clone(),
            File::open(&path).unwrap(),
            128,
            PacketType::Data,
            t0,
            (2025, 40),
            1,
        );
        assert!(opened.is_err());
        assert_eq!(s.open_stream_count(), 0);
        // The next record opens it again, cuts, and reads the true last sample.
        assert!(!put(&mut s, &record(9, 128), t0));
        assert_eq!(fs::read(&path).unwrap(), record(10, 128));
    }

    #[test]
    fn a_failed_write_is_noted_and_a_torn_file_heals_after_reopening() {
        for capacity_blocks in [0, 1] {
            let dir = tempfile::tempdir().unwrap();
            let mut set = ArchiveSet::new(
                vec![ArchiveTarget {
                    layout: ArchiveLayout::Custom,
                    path: format!("{}/%s", dir.path().display()),
                    retention_days: None,
                }],
                capacity_blocks,
                300,
                OverlapFilterConfig::default(),
            );
            let t0 = Instant::now();
            assert!(set.archive_record_at(&record(0, 512), t0).unwrap());

            // A read-only handle refuses both the write and the cut.
            let path = dir.path().join("STA");
            let group = set.streams[0].groups.values_mut().next().unwrap();
            group.file = Arc::new(File::open(&path).unwrap());
            let before = fs::read(&path).unwrap();

            assert!(set.archive_record_at(&record(1, 512), t0).is_err());
            assert!(!set.may_save_state_on_exit(true));
            assert_eq!(fs::read(&path).unwrap(), before);

            // A fresh, writable handle can cut, so appending works again.
            set.streams[0].groups.clear();
            assert!(set.archive_record_at(&record(2, 512), t0).unwrap());
            set.shutdown().unwrap();
            assert_eq!(fs::read(&path).unwrap(), [before, record(2, 512)].concat());
            assert!(!set.may_save_state_on_exit(true));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn gathered_bytes_outlive_a_failed_flush_and_are_written_whole() {
        use std::os::fd::{FromRawFd, OwnedFd};

        // An in-memory file sealed against growth: writes fail, cutting to the old length works.
        // SAFETY: a static NUL-terminated name; the returned descriptor is owned by nobody else.
        let sealed = unsafe {
            let fd = libc::memfd_create(c"sealed".as_ptr(), libc::MFD_ALLOW_SEALING);
            assert!(fd >= 0);
            assert_eq!(libc::fcntl(fd, libc::F_ADD_SEALS, libc::F_SEAL_GROW), 0);
            File::from(OwnedFd::from_raw_fd(fd))
        };
        let dir = tempfile::tempdir().unwrap();
        let mut s = writer(dir.path(), 4096, 300, OverlapFilterConfig::default());
        let t0 = Instant::now();
        let raw = record(0, 128);
        put(&mut s, &raw, t0);
        let group = s.groups.values_mut().next().unwrap();
        let real = std::mem::replace(&mut group.file, Arc::new(sealed));
        assert!(s.flush_buffers(t0).is_err());
        s.groups.values_mut().next().unwrap().file = real;
        s.flush_buffers(t0).unwrap();
        assert_eq!(fs::read(dir.path().join("STA")).unwrap(), raw);
    }
}
