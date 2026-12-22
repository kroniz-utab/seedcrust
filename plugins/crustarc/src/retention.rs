//! Pure UTC-date retention engine for `crustarc` waveform archives.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use tracing::{debug, info, warn};

use crate::archive::ArchiveLayout;

// Unlinking a fragmented file on a rotational disk can take seconds, and an expired day holds
// thousands. Resting 4x each delete keeps the purge at about 20% of the disk's time; the cap keeps
// a whole day's purge well under 24 h.
const PAUSE_PER_DELETE_FACTOR: u32 = 4;
const MAX_PAUSE: Duration = Duration::from_secs(10);
const MIN_PAUSE: Duration = Duration::from_millis(1);
// Shutdown and reload wait for the sweep, so a resting sweep re-checks `cancel` this often.
const CANCEL_POLL: Duration = Duration::from_millis(100);

const SECS_PER_DAY: u64 = 86_400;
const CIVIL_EPOCH_SHIFT: i128 = 719_468;
const DAYS_PER_ERA: i128 = 146_097;
const JAN1_SHIFTED_DOY: i128 = 306;

/// Returns `true` if `year` is a leap year in the proleptic Gregorian calendar.
pub fn is_leap_year(year: i32) -> bool {
    let y = i64::from(year);
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

/// Returns the number of calendar days in `year` (`366` for leap years, `365` otherwise).
pub fn days_in_year(year: i32) -> u16 {
    if is_leap_year(year) { 366 } else { 365 }
}

/// Converts a Gregorian `(year, yday)` (1-based day-of-year) to days since `1970-01-01`.
///
/// Returns `None` when `yday == 0` or `yday > days_in_year(year)`.
pub fn yday_to_epoch_day(year: i32, yday: u16) -> Option<i64> {
    if yday == 0 || yday > days_in_year(year) {
        return None;
    }
    // Howard Hinnant `days_from_civil(year, 1, 1)` + `(yday - 1)`.
    let y = i128::from(year) - 1;
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + JAN1_SHIFTED_DOY;
    let jan1 = era * DAYS_PER_ERA + doe - CIVIL_EPOCH_SHIFT;
    let day = jan1 + i128::from(yday - 1);
    i64::try_from(day).ok()
}

/// Converts days since `1970-01-01` to a proleptic Gregorian `(year, yday)` (`1..=366`).
pub fn epoch_day_to_yday(epoch_day: i64) -> (i32, u16) {
    // Howard Hinnant `civil_from_days`.
    let z = i128::from(epoch_day) + CIVIL_EPOCH_SHIFT;
    let era = if z >= 0 { z } else { z - (DAYS_PER_ERA - 1) } / DAYS_PER_ERA;
    let doe = z - era * DAYS_PER_ERA;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / (DAYS_PER_ERA - 1)) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year_i128 = y + i128::from(m <= 2);
    let year = year_i128.clamp(i128::from(i32::MIN), i128::from(i32::MAX)) as i32;
    let yday_i128 = if m <= 2 {
        doy - JAN1_SHIFTED_DOY + 1
    } else {
        doy + 1 + if is_leap_year(year) { 60 } else { 59 }
    };
    (year, yday_i128 as u16)
}

/// Returns the current UTC `(year, yday)` with `yday` in `1..=366`.
pub fn utc_today_yday() -> (i32, u16) {
    let epoch_day = match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
        Ok(elapsed) => (elapsed.as_secs() / SECS_PER_DAY) as i64,
        Err(before_epoch) => {
            let secs = before_epoch.duration().as_secs();
            let neg_days = secs.saturating_add(SECS_PER_DAY - 1) / SECS_PER_DAY;
            -(neg_days as i64)
        }
    };
    epoch_day_to_yday(epoch_day)
}

/// Computes `today_utc - retention_days` as `(year, yday)` using exact Gregorian arithmetic.
///
/// Returns `None` when `retention_days == 0` or `today_utc` is not a valid calendar date.
/// Saturates safely at `(i32::MIN, 1)` for huge `retention_days`.
pub fn cutoff_yday(today_utc: (i32, u16), retention_days: u64) -> Option<(i32, u16)> {
    if retention_days == 0 {
        return None;
    }
    let today_epoch = yday_to_epoch_day(today_utc.0, today_utc.1)?;
    let min_epoch = yday_to_epoch_day(i32::MIN, 1)?;
    let target = i128::from(today_epoch) - i128::from(retention_days);
    let clamped = target.max(i128::from(min_epoch)) as i64;
    Some(epoch_day_to_yday(clamped))
}

/// Metadata parsed from a recognized `SDS`, `BUD`, or `DLOG` archive filename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedArchiveFile {
    pub network: String,
    pub station: String,
    pub year: i32,
    pub yday: u16,
}

fn is_valid_type_code(part: &str) -> bool {
    matches!(part, "D" | "E" | "C" | "T" | "L" | "O" | "U" | "I")
}

fn parse_year_yday(year_str: &str, yday_str: &str) -> Option<(i32, u16)> {
    if year_str.len() != 4 || !year_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if yday_str.len() != 3 || !yday_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let year: i32 = year_str.parse().ok()?;
    let yday: u16 = yday_str.parse().ok()?;
    if yday == 0 || yday > days_in_year(year) {
        return None;
    }
    Some((year, yday))
}

fn is_valid_hhmm(hhmm: &str) -> bool {
    if hhmm.len() != 4 || !hhmm.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let Ok(hh) = hhmm[..2].parse::<u8>() else {
        return false;
    };
    let Ok(mm) = hhmm[2..].parse::<u8>() else {
        return false;
    };
    hh <= 23 && mm <= 59
}

/// Parses an archive filename according to `layout`, returning `None` for unrecognized names
/// or [`ArchiveLayout::Custom`].
pub fn parse_archive_filename(layout: &ArchiveLayout, filename: &str) -> Option<ParsedArchiveFile> {
    match layout {
        ArchiveLayout::Sds => {
            let mut parts = filename.split('.');
            let net = parts.next()?;
            let sta = parts.next()?;
            let _loc = parts.next()?;
            let cha = parts.next()?;
            let ptype = parts.next()?;
            let year_str = parts.next()?;
            let yday_str = parts.next()?;
            if parts.next().is_some()
                || net.is_empty()
                || sta.is_empty()
                || cha.is_empty()
                || !is_valid_type_code(ptype)
            {
                return None;
            }
            let (year, yday) = parse_year_yday(year_str, yday_str)?;
            Some(ParsedArchiveFile {
                network: net.to_string(),
                station: sta.to_string(),
                year,
                yday,
            })
        }
        ArchiveLayout::Bud => {
            let mut parts = filename.split('.');
            let sta = parts.next()?;
            let net = parts.next()?;
            let _loc = parts.next()?;
            let cha = parts.next()?;
            let year_str = parts.next()?;
            let yday_str = parts.next()?;
            if parts.next().is_some() || sta.is_empty() || net.is_empty() || cha.is_empty() {
                return None;
            }
            let (year, yday) = parse_year_yday(year_str, yday_str)?;
            Some(ParsedArchiveFile {
                network: net.to_string(),
                station: sta.to_string(),
                year,
                yday,
            })
        }
        ArchiveLayout::Dlog => {
            let mut parts = filename.split('.');
            let sta = parts.next()?;
            let net = parts.next()?;
            let cha = parts.next()?;
            let ptype = parts.next()?;
            let year_str = parts.next()?;
            let yday_str = parts.next()?;
            let hhmm = parts.next()?;
            if parts.next().is_some()
                || sta.is_empty()
                || net.is_empty()
                || cha.is_empty()
                || !is_valid_type_code(ptype)
                || !is_valid_hhmm(hhmm)
            {
                return None;
            }
            let (year, yday) = parse_year_yday(year_str, yday_str)?;
            Some(ParsedArchiveFile {
                network: net.to_string(),
                station: sta.to_string(),
                year,
                yday,
            })
        }
        ArchiveLayout::Custom => None,
    }
}

/// Retention policy for an archive target with optional per-station (`NET_STA`) overrides.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetentionPolicy {
    pub default_days: u64,
    pub station_overrides: BTreeMap<String, u64>,
}

impl RetentionPolicy {
    /// Creates a policy with `default_days` and no per-station overrides.
    pub fn new(default_days: u64) -> Self {
        Self {
            default_days,
            station_overrides: BTreeMap::new(),
        }
    }

    /// Resolves the effective retention window in days for `(network, station)`,
    /// checking `format!("{network}_{station}")` in `station_overrides` before `default_days`.
    pub fn effective_days_for(&self, network: &str, station: &str) -> u64 {
        if self.station_overrides.is_empty() {
            return self.default_days;
        }
        let key = format!("{network}_{station}");
        self.station_overrides
            .get(&key)
            .copied()
            .unwrap_or(self.default_days)
    }

    /// Returns `true` if retention is active for either the default policy or any station override.
    pub fn is_enabled(&self) -> bool {
        self.default_days > 0 || self.station_overrides.values().any(|&d| d > 0)
    }
}

/// Target archive directory, layout, and retention policy for a purge sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgeTarget {
    pub layout: ArchiveLayout,
    pub base_dir: PathBuf,
    pub policy: RetentionPolicy,
}

/// Summary statistics from a single [`purge_archive_target`] sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgeReport {
    pub archive_path: PathBuf,
    pub layout: ArchiveLayout,
    pub cutoff_date: Option<(i32, u16)>,
    pub files_removed: u64,
    pub dirs_removed: u64,
    pub bytes_freed: u64,
    pub errors: u64,
    pub duration_ms: u64,
    pub cancelled: bool,
}

struct OpenPathMatcher {
    paths: HashSet<PathBuf>,
}

impl OpenPathMatcher {
    fn new(open_paths: &HashSet<PathBuf>) -> Self {
        let mut paths = HashSet::with_capacity(open_paths.len() * 2);
        let cwd = std::env::current_dir().ok();
        for p in open_paths {
            let norm = normalize_lexical(p);
            if norm.is_relative()
                && let Some(ref dir) = cwd
            {
                paths.insert(normalize_lexical(&dir.join(&norm)));
            }
            paths.insert(norm);
            if let Ok(canon) = fs::canonicalize(p) {
                paths.insert(canon);
            }
        }
        Self { paths }
    }

    fn contains(&self, candidate: &Path) -> bool {
        if self.paths.is_empty() {
            return false;
        }
        let norm = normalize_lexical(candidate);
        if self.paths.contains(&norm) {
            return true;
        }
        if norm.is_relative()
            && let Ok(cwd) = std::env::current_dir()
            && self.paths.contains(&normalize_lexical(&cwd.join(&norm)))
        {
            return true;
        }
        if let Ok(canon) = fs::canonicalize(candidate) {
            return self.paths.contains(&canon);
        }
        false
    }
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => match out.components().next_back() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                _ => out.push(comp),
            },
            _ => out.push(comp),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

fn is_cancelled(cancel: &AtomicBool, report: &mut PurgeReport) -> bool {
    if cancel.load(Ordering::Relaxed) {
        report.cancelled = true;
        true
    } else {
        false
    }
}

/// How long the sweep rests after a delete that took `took`.
fn pause_after_delete(took: Duration) -> Duration {
    let pause = took.saturating_mul(PAUSE_PER_DELETE_FACTOR).min(MAX_PAUSE);
    if pause < MIN_PAUSE {
        Duration::ZERO
    } else {
        pause
    }
}

/// Sleeps for `wait`, returning early once `cancel` is set.
fn wait_unless_cancelled(wait: Duration, cancel: &AtomicBool) {
    let started = Instant::now();
    while !cancel.load(Ordering::Relaxed) {
        let left = wait.saturating_sub(started.elapsed());
        if left.is_zero() {
            break;
        }
        std::thread::sleep(left.min(CANCEL_POLL));
    }
}

fn should_skip_sds_year_dir(
    target: &PurgeTarget,
    depth: usize,
    dir_name: &str,
    default_cutoff: Option<(i32, u16)>,
) -> bool {
    if depth != 0
        || target.layout != ArchiveLayout::Sds
        || !target.policy.station_overrides.is_empty()
    {
        return false;
    }
    let Some((cutoff_year, _)) = default_cutoff else {
        return false;
    };
    if dir_name.len() != 4 || !dir_name.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    match dir_name.parse::<i32>() {
        Ok(dir_year) => dir_year > cutoff_year,
        Err(_) => false,
    }
}

fn should_prune_file(
    target: &PurgeTarget,
    today_utc: (i32, u16),
    parsed: &ParsedArchiveFile,
) -> bool {
    let file_date = (parsed.year, parsed.yday);
    if file_date >= today_utc {
        return false;
    }
    let keep_days = target
        .policy
        .effective_days_for(&parsed.network, &parsed.station);
    let Some(cutoff) = cutoff_yday(today_utc, keep_days) else {
        return false;
    };
    file_date < cutoff
}

struct SweepCtx<'a> {
    target: &'a PurgeTarget,
    today_utc: (i32, u16),
    default_cutoff: Option<(i32, u16)>,
    open_matcher: &'a OpenPathMatcher,
    cancel: &'a AtomicBool,
    report: &'a mut PurgeReport,
    pause: fn(Duration) -> Duration,
    pause_logged: bool,
}

fn sweep_dir(ctx: &mut SweepCtx<'_>, dir: &Path, depth: usize) -> bool {
    if is_cancelled(ctx.cancel, ctx.report) {
        return false;
    }

    let entries = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return true,
        Err(err) => {
            warn!(
                path = %dir.display(),
                error = %err,
                "failed to read archive directory during retention sweep"
            );
            ctx.report.errors += 1;
            return false;
        }
    };

    let mut has_remaining_child = false;

    for entry_res in entries {
        if is_cancelled(ctx.cancel, ctx.report) {
            return false;
        }

        let entry = match entry_res {
            Ok(e) => e,
            Err(err) => {
                warn!(
                    path = %dir.display(),
                    error = %err,
                    "failed to read archive directory entry during retention sweep"
                );
                ctx.report.errors += 1;
                has_remaining_child = true;
                continue;
            }
        };

        let entry_path = entry.path();
        let meta = match fs::symlink_metadata(&entry_path) {
            Ok(m) => m,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => {
                warn!(
                    path = %entry_path.display(),
                    error = %err,
                    "failed to stat archive entry during retention sweep"
                );
                ctx.report.errors += 1;
                has_remaining_child = true;
                continue;
            }
        };

        if meta.file_type().is_symlink() {
            has_remaining_child = true;
            continue;
        }

        if meta.is_dir() {
            let dir_name = entry.file_name();
            if let Some(name_str) = dir_name.to_str()
                && should_skip_sds_year_dir(ctx.target, depth, name_str, ctx.default_cutoff)
            {
                has_remaining_child = true;
                continue;
            }

            let subdir_cleared = sweep_dir(ctx, &entry_path, depth + 1);
            if ctx.report.cancelled {
                return false;
            }
            if !subdir_cleared {
                has_remaining_child = true;
                continue;
            }
            if is_cancelled(ctx.cancel, ctx.report) {
                return false;
            }
            match fs::remove_dir(&entry_path) {
                Ok(()) => ctx.report.dirs_removed += 1,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::AlreadyExists
                    ) =>
                {
                    has_remaining_child = true;
                }
                Err(err) => {
                    warn!(
                        path = %entry_path.display(),
                        error = %err,
                        "failed to remove empty archive directory"
                    );
                    ctx.report.errors += 1;
                    has_remaining_child = true;
                }
            }
            continue;
        }

        if meta.is_file() {
            let file_name = entry.file_name();
            let Some(name_str) = file_name.to_str() else {
                has_remaining_child = true;
                continue;
            };
            let Some(parsed) = parse_archive_filename(&ctx.target.layout, name_str) else {
                has_remaining_child = true;
                continue;
            };
            if !should_prune_file(ctx.target, ctx.today_utc, &parsed) {
                has_remaining_child = true;
                continue;
            }
            if ctx.open_matcher.contains(&entry_path) {
                has_remaining_child = true;
                continue;
            }
            if is_cancelled(ctx.cancel, ctx.report) {
                return false;
            }
            let delete_started = Instant::now();
            match fs::remove_file(&entry_path) {
                Ok(()) => {
                    let pause = (ctx.pause)(delete_started.elapsed());
                    ctx.report.files_removed += 1;
                    ctx.report.bytes_freed += meta.len();
                    if !pause.is_zero() {
                        // The summary log can be hours away: say once why space returns slowly.
                        if !ctx.pause_logged {
                            ctx.pause_logged = true;
                            info!(
                                archive_path = %ctx.target.base_dir.display(),
                                cutoff_date = ?ctx.report.cutoff_date,
                                "archive retention sweep is pausing between deletes to limit disk load; freed space returns gradually"
                            );
                        }
                        wait_unless_cancelled(pause, ctx.cancel);
                        if is_cancelled(ctx.cancel, ctx.report) {
                            return false;
                        }
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => {
                    warn!(
                        path = %entry_path.display(),
                        error = %err,
                        "failed to remove expired archive file"
                    );
                    ctx.report.errors += 1;
                    has_remaining_child = true;
                }
            }
            continue;
        }

        has_remaining_child = true;
    }

    !has_remaining_child
}

fn emit_summary_log(report: &PurgeReport) {
    if report.files_removed > 0 || report.dirs_removed > 0 || report.errors > 0 {
        info!(
            archive_path = %report.archive_path.display(),
            layout = ?report.layout,
            cutoff_date = ?report.cutoff_date,
            files_removed = report.files_removed,
            dirs_removed = report.dirs_removed,
            bytes_freed = report.bytes_freed,
            errors = report.errors,
            duration_ms = report.duration_ms,
            cancelled = report.cancelled,
            "archive retention sweep completed"
        );
    } else {
        debug!(
            archive_path = %report.archive_path.display(),
            layout = ?report.layout,
            cutoff_date = ?report.cutoff_date,
            files_removed = report.files_removed,
            dirs_removed = report.dirs_removed,
            bytes_freed = report.bytes_freed,
            errors = report.errors,
            duration_ms = report.duration_ms,
            cancelled = report.cancelled,
            "archive retention sweep completed with no changes"
        );
    }
}

/// Sweeps `target.base_dir` and removes files strictly older than the configured UTC-date cutoff.
///
/// Never follows symlinks, never deletes paths present in `open_paths`, and aborts promptly
/// when `cancel` is set. Rests between deletes so the disk stays usable, so a large sweep can
/// take hours.
pub fn purge_archive_target(
    target: &PurgeTarget,
    today_utc: (i32, u16),
    open_paths: &HashSet<PathBuf>,
    cancel: &AtomicBool,
) -> PurgeReport {
    purge_paced(target, today_utc, open_paths, cancel, pause_after_delete)
}

/// [`purge_archive_target`] with the pause rule as a test seam.
fn purge_paced(
    target: &PurgeTarget,
    today_utc: (i32, u16),
    open_paths: &HashSet<PathBuf>,
    cancel: &AtomicBool,
    pause: fn(Duration) -> Duration,
) -> PurgeReport {
    let started = Instant::now();
    let cutoff_date = cutoff_yday(today_utc, target.policy.default_days);
    let mut report = PurgeReport {
        archive_path: target.base_dir.clone(),
        layout: target.layout.clone(),
        cutoff_date,
        files_removed: 0,
        dirs_removed: 0,
        bytes_freed: 0,
        errors: 0,
        duration_ms: 0,
        cancelled: false,
    };

    if !target.policy.is_enabled() || !target.base_dir.exists() {
        report.duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        emit_summary_log(&report);
        return report;
    }

    if target.layout == ArchiveLayout::Custom {
        warn!(
            archive_path = %target.base_dir.display(),
            "skipping archive retention sweep for Custom layout"
        );
        report.duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        emit_summary_log(&report);
        return report;
    }

    let open_matcher = OpenPathMatcher::new(open_paths);
    let mut ctx = SweepCtx {
        target,
        today_utc,
        default_cutoff: cutoff_date,
        open_matcher: &open_matcher,
        cancel,
        report: &mut report,
        pause,
        pause_logged: false,
    };
    sweep_dir(&mut ctx, &target.base_dir, 0);

    report.duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    emit_summary_log(&report);
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pause_is_four_times_the_delete_capped_and_skips_tiny_waits() {
        let ms = Duration::from_millis;
        assert_eq!(pause_after_delete(ms(500)), ms(2_000));
        assert_eq!(pause_after_delete(ms(2_300)), ms(9_200));
        assert_eq!(pause_after_delete(ms(3_000)), ms(10_000));
        assert_eq!(pause_after_delete(Duration::MAX), ms(10_000));
        assert_eq!(pause_after_delete(Duration::from_micros(250)), ms(1));
        assert_eq!(
            pause_after_delete(Duration::from_micros(200)),
            Duration::ZERO
        );
    }

    #[test]
    fn wait_lasts_its_full_length_unless_cancelled() {
        let cancel = AtomicBool::new(false);
        let started = Instant::now();
        wait_unless_cancelled(Duration::from_millis(250), &cancel);
        assert!(started.elapsed() >= Duration::from_millis(250));
    }

    #[test]
    fn wait_returns_promptly_once_cancelled() {
        let cancel = AtomicBool::new(false);
        let started = Instant::now();
        std::thread::scope(|scope| {
            scope.spawn(|| wait_unless_cancelled(Duration::from_secs(60), &cancel));
            std::thread::sleep(Duration::from_millis(50));
            cancel.store(true, Ordering::Relaxed);
        });
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    /// Three expired `SDS` files and one more that is held open.
    fn expired_archive() -> (tempfile::TempDir, PurgeTarget, HashSet<PathBuf>) {
        let dir = tempfile::TempDir::new().unwrap();
        let leaf = dir.path().join("2025/IU/ANMO/BHZ.D");
        fs::create_dir_all(&leaf).unwrap();
        for yday in 1..=4 {
            fs::write(leaf.join(format!("IU.ANMO.00.BHZ.D.2025.{yday:03}")), b"x").unwrap();
        }
        let open = HashSet::from([leaf.join("IU.ANMO.00.BHZ.D.2025.004")]);
        let target = PurgeTarget {
            layout: ArchiveLayout::Sds,
            base_dir: dir.path().to_path_buf(),
            policy: RetentionPolicy::new(7),
        };
        (dir, target, open)
    }

    #[test]
    fn paced_sweep_rests_after_each_delete_and_still_skips_the_open_file() {
        let (_dir, target, open) = expired_archive();
        let cancel = AtomicBool::new(false);
        let started = Instant::now();

        let report = purge_paced(&target, (2026, 100), &open, &cancel, |_| {
            Duration::from_millis(50)
        });

        assert!(started.elapsed() >= Duration::from_millis(150));
        assert!(report.duration_ms >= 150);
        assert_eq!(report.files_removed, 3);
        assert!(!report.cancelled);
        assert!(open.iter().all(|p| p.exists()));
    }

    #[test]
    fn cancel_during_a_pause_ends_the_sweep_promptly() {
        let (dir, target, open) = expired_archive();
        let cancel = AtomicBool::new(false);
        let leaf = dir.path().join("2025/IU/ANMO/BHZ.D");
        let files = || fs::read_dir(&leaf).unwrap().count();
        let started = Instant::now();

        let report = std::thread::scope(|scope| {
            scope.spawn(|| {
                while files() == 4 && started.elapsed() < Duration::from_secs(30) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                cancel.store(true, Ordering::Relaxed);
            });
            purge_paced(&target, (2026, 100), &open, &cancel, |_| {
                Duration::from_secs(60)
            })
        });

        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(report.cancelled);
        assert_eq!(report.files_removed, 1);
        assert_eq!(files(), 3);
    }
}
