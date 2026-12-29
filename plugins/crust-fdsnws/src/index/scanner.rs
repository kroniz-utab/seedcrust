use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crust_mseed::header::{MS2_FSDH_LEN, MS3_FSDH_LEN};
use crust_mseed::{ParseOptions, detect_record_len, parse_header_with_options};
use crust_plugin_sdk::log_structured;
use tokio::sync::watch;

use crate::config::{ArchiveConfig, IndexConfig};
use crate::index::driver::{
    AppendFileUpdate, AvailabilityIndexDriver, ExpectedRow, FileIndexState, IndexError, IndexWrite,
    NewArchiveFile, NewSection, NewSpan, SectionExtension, SpanExtension, TimeIndexEntry,
    decode_timeindex, encode_timeindex,
};
use crate::runtime::resolve_plugin_name;

const READ_CHUNK_BYTES: usize = 64 * 1024;
const SAMPLE_RATE_REL_EPSILON: f64 = 1e-6;

/// Resolved archive root combining `[[archives]]` configuration with its numeric `root_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedArchiveRoot {
    pub root_id: i64,
    pub name: String,
    pub layout: String,
    pub root_path: PathBuf,
    pub template: String,
}

impl ResolvedArchiveRoot {
    /// Resolve all configured `[[archives]]` entries relative to `base_dir` (if provided),
    /// assigning each root a stable non-negative `root_id` independent of slice position.
    pub fn from_configs(archives: &[ArchiveConfig], base_dir: Option<&Path>) -> Vec<Self> {
        let mut used_ids = HashSet::with_capacity(archives.len());
        archives
            .iter()
            .map(|cfg| {
                let raw = PathBuf::from(cfg.path.trim());
                let root_path = if raw.is_absolute() {
                    raw
                } else if let Some(base) = base_dir {
                    base.join(raw)
                } else {
                    raw
                };
                let root_id = stable_root_id(&root_path, &cfg.name, &mut used_ids);
                Self {
                    root_id,
                    name: cfg.name.clone(),
                    layout: cfg.layout.trim().to_ascii_lowercase(),
                    root_path,
                    template: cfg.template.clone(),
                }
            })
            .collect()
    }
}

fn stable_root_id(root_path: &Path, name: &str, used_ids: &mut HashSet<i64>) -> i64 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;

    let mut hash = FNV_OFFSET_BASIS;
    for byte in root_path.to_string_lossy().as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    if !used_ids.insert((hash & 0x7FFF_FFFF_FFFF_FFFF) as i64) {
        for byte in name.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        let mut candidate = (hash & 0x7FFF_FFFF_FFFF_FFFF) as i64;
        while !used_ids.insert(candidate) {
            candidate = candidate.wrapping_add(1) & 0x7FFF_FFFF_FFFF_FFFF;
        }
        return candidate;
    }
    (hash & 0x7FFF_FFFF_FFFF_FFFF) as i64
}

/// Summary statistics returned by an archive reconciliation or single-file scan.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanReport {
    pub files_seen: u64,
    pub files_skipped_unchanged: u64,
    pub files_appended: u64,
    pub files_reindexed: u64,
    pub files_deleted: u64,
}

/// Compute SeisComP / FDSN contiguity jitter tolerance `1 / (2 * sample_rate)` in nanoseconds.
pub fn jitter_ns_for_sample_rate(sample_rate_hz: f64) -> i64 {
    if !sample_rate_hz.is_finite() || sample_rate_hz <= 0.0 {
        return 0;
    }
    let ns = (500_000_000.0 / sample_rate_hz).round();
    if !ns.is_finite() || ns <= 0.0 {
        0
    } else if ns >= i64::MAX as f64 {
        i64::MAX
    } else {
        ns as i64
    }
}

/// Compare two sample rates for equality within relative floating-point tolerance.
pub fn sample_rates_equal(a: f64, b: f64) -> bool {
    let scale = a.abs().max(b.abs()).max(1.0);
    (a - b).abs() <= SAMPLE_RATE_REL_EPSILON * scale
}

/// How a reconciliation reads and commits.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ScanSettings {
    pub subindex_secs: u64,
    /// Writes per commit.
    pub batch_max_files: usize,
    /// Planned `sections` plus `spans` per commit; `0` disables the row cap.
    pub batch_max_sections_and_spans: usize,
    /// Sleep after each full commit, to throttle a first scan.
    pub chunk_pause: Duration,
}

impl ScanSettings {
    pub(crate) fn first_scan(config: &IndexConfig) -> Self {
        Self {
            subindex_secs: config.subindex_secs.max(1),
            batch_max_files: config.batch_max_files,
            batch_max_sections_and_spans: config.batch_max_sections_and_spans,
            chunk_pause: Duration::from_millis(config.scan_pause_ms),
        }
    }

    fn new(subindex_secs: u64) -> Self {
        Self {
            subindex_secs,
            batch_max_files: IndexConfig::default().batch_max_files,
            batch_max_sections_and_spans: IndexConfig::default().batch_max_sections_and_spans,
            chunk_pause: Duration::ZERO,
        }
    }

    pub(crate) fn budget(&self) -> BatchBudget {
        BatchBudget::new(self.batch_max_files, self.batch_max_sections_and_spans)
    }
}

/// Reconcile every configured archive root incrementally against `driver`.
pub async fn reconcile_all_archives(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    roots: &[ResolvedArchiveRoot],
    subindex_secs: u64,
) -> Result<ScanReport, IndexError> {
    reconcile_all_archives_with_shutdown(driver, roots, subindex_secs, None).await
}

/// Reconcile every configured archive root incrementally against `driver`, checking `shutdown_rx`
/// between roots and files so large archives abort cleanly without pruning unvisited files.
pub async fn reconcile_all_archives_with_shutdown(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    roots: &[ResolvedArchiveRoot],
    subindex_secs: u64,
    shutdown_rx: Option<&watch::Receiver<bool>>,
) -> Result<ScanReport, IndexError> {
    reconcile_all(driver, roots, ScanSettings::new(subindex_secs), shutdown_rx).await
}

pub(crate) async fn reconcile_all(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    roots: &[ResolvedArchiveRoot],
    settings: ScanSettings,
    shutdown_rx: Option<&watch::Receiver<bool>>,
) -> Result<ScanReport, IndexError> {
    let mut total = ScanReport::default();
    let mut first_error = None;
    for root in roots {
        if shutdown_rx.is_some_and(|rx| *rx.borrow()) {
            break;
        }
        // One broken root must not keep the others from catching up.
        let rep = match reconcile_root(driver, root, settings, shutdown_rx).await {
            Ok(rep) => rep,
            Err(err) => {
                log_structured(
                    "WARN",
                    &resolve_plugin_name(),
                    &format!(
                        "reconciliation failed for archive root '{}': {err}",
                        root.name
                    ),
                );
                first_error.get_or_insert(err);
                continue;
            }
        };
        total.files_seen += rep.files_seen;
        total.files_skipped_unchanged += rep.files_skipped_unchanged;
        total.files_appended += rep.files_appended;
        total.files_reindexed += rep.files_reindexed;
        total.files_deleted += rep.files_deleted;
    }
    if shutdown_rx.is_some_and(|rx| *rx.borrow()) {
        return first_error.map_or(Ok(total), Err);
    }
    let active_root_ids: HashSet<i64> = roots.iter().map(|r| r.root_id).collect();
    total.files_deleted += driver.delete_roots_not_in(&active_root_ids).await?;
    first_error.map_or(Ok(total), Err)
}

/// Reconcile a single archive root (`sds`, `bud`, `dlog`, or `custom` template) incrementally.
///
/// - Skips unchanged `(size_bytes, mtime_ns, inode)` files with zero file reads.
/// - Uses the append-only fast path when `inode` matches and `size_bytes` grew.
/// - Performs a full reindex on shrink, inode change, or unparseable tail.
/// - Prunes deleted files no longer present on disk.
pub async fn reconcile_archive_root(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root: &ResolvedArchiveRoot,
    subindex_secs: u64,
) -> Result<ScanReport, IndexError> {
    reconcile_archive_root_with_shutdown(driver, root, subindex_secs, None).await
}

/// Reconcile a single archive root incrementally while honoring an optional `shutdown_rx`.
pub async fn reconcile_archive_root_with_shutdown(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root: &ResolvedArchiveRoot,
    subindex_secs: u64,
    shutdown_rx: Option<&watch::Receiver<bool>>,
) -> Result<ScanReport, IndexError> {
    reconcile_root(driver, root, ScanSettings::new(subindex_secs), shutdown_rx).await
}

const ROOT_RETURN_POLL: Duration = Duration::from_millis(100);

/// Delete every row of a root whose directory is missing. `None` means the root returned
/// before the delete reported completion. An uncommitted transaction rolls back on drop,
/// but a COMMIT sent just before the root returned may already have taken effect.
// shortcut: polls the root while the delete waits, until the driver can re-check inside it.
pub(crate) async fn delete_root_rows(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root_id: i64,
    root_path: &Path,
) -> Result<Option<u64>, IndexError> {
    let delete = driver.delete_files_not_in(root_id, &HashSet::new());
    tokio::pin!(delete);
    loop {
        tokio::select! {
            deleted = &mut delete => return deleted.map(Some),
            () = tokio::time::sleep(ROOT_RETURN_POLL) => {
                if tokio::fs::metadata(root_path).await.is_ok_and(|meta| meta.is_dir()) {
                    return Ok(None);
                }
            }
        }
    }
}

pub(crate) async fn reconcile_root(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root: &ResolvedArchiveRoot,
    settings: ScanSettings,
    shutdown_rx: Option<&watch::Receiver<bool>>,
) -> Result<ScanReport, IndexError> {
    let mut report = ScanReport::default();
    let root_path = root.root_path.clone();

    if shutdown_rx.is_some_and(|rx| *rx.borrow()) {
        return Ok(report);
    }

    let root_is_dir = match tokio::fs::metadata(&root_path).await {
        Ok(meta) => meta.is_dir(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(err.into()),
    };
    if !root_is_dir
        && let Some(deleted) = delete_root_rows(driver, root.root_id, &root_path).await?
    {
        report.files_deleted = deleted;
        return Ok(report);
    }

    let existing_list = driver.list_files_for_root(root.root_id).await?;
    let mut existing_map: HashMap<String, _> = existing_list
        .into_iter()
        .map(|f| (f.rel_path.clone(), f))
        .collect();

    let stop_discovery = shutdown_rx.cloned();
    let discovered = tokio::task::spawn_blocking(move || {
        discover_archive_files(&root_path, stop_discovery.as_ref())
    })
    .await
    .map_err(|e| IndexError::Io(std::io::Error::other(format!("scanner join error: {e}"))))??;

    let mut present_rel_paths = HashSet::with_capacity(discovered.len());

    let mut writes = PlannedWrites::new(settings.budget());
    let mut written_keys = HashSet::new();
    for entry in discovered {
        if shutdown_rx.is_some_and(|rx| *rx.borrow()) {
            // Return before delete_files_not_in so unvisited files are not falsely pruned.
            commit_scan_writes(driver, writes.take(), settings.subindex_secs).await?;
            return Ok(report);
        }
        report.files_seen += 1;

        if written_keys.contains(&entry.rel_path) {
            commit_scan_writes(driver, writes.take(), settings.subindex_secs).await?;
            written_keys.clear();
            pause(settings.chunk_pause, shutdown_rx).await;
        }

        if let Some(prev) = existing_map.remove(&entry.rel_path)
            && prev.size_bytes == entry.meta.size_bytes
            && prev.mtime_ns == entry.meta.mtime_ns
            && prev.inode == entry.meta.inode
        {
            present_rel_paths.insert(entry.rel_path);
            report.files_skipped_unchanged += 1;
            continue;
        }

        let planned = plan_single_file(driver, root, &entry.abs_path, settings.subindex_secs).await;
        let (outcome, write) = match planned {
            Ok(planned) => planned,
            Err(err) => {
                // Keep what was planned: one bad file must not hold back the rest of its chunk.
                commit_scan_writes(driver, writes.take(), settings.subindex_secs).await?;
                return Err(err);
            }
        };
        if let Some(write) = write {
            let planned = FileWrite {
                root,
                path: entry.abs_path,
                write,
            };
            if !writes.fits(&planned.write) {
                commit_scan_writes(driver, writes.take(), settings.subindex_secs).await?;
                written_keys.clear();
                pause(settings.chunk_pause, shutdown_rx).await;
            }
            written_keys.insert(entry.rel_path.clone());
            writes.push(planned);
            if writes.at_file_cap() {
                commit_scan_writes(driver, writes.take(), settings.subindex_secs).await?;
                written_keys.clear();
                pause(settings.chunk_pause, shutdown_rx).await;
            }
        }
        match outcome {
            SingleFileOutcome::IndexedFull => {
                present_rel_paths.insert(entry.rel_path);
                report.files_reindexed += 1;
            }
            SingleFileOutcome::Appended => {
                present_rel_paths.insert(entry.rel_path);
                report.files_appended += 1;
            }
            SingleFileOutcome::Unchanged => {
                present_rel_paths.insert(entry.rel_path);
                report.files_skipped_unchanged += 1;
            }
            SingleFileOutcome::EmptyOrNonMseed | SingleFileOutcome::Removed => {}
        }
    }

    commit_scan_writes(driver, writes.take(), settings.subindex_secs).await?;
    if shutdown_rx.is_some_and(|rx| *rx.borrow()) {
        return Ok(report);
    }
    let deleted = driver
        .delete_files_not_in(root.root_id, &present_rel_paths)
        .await?;
    report.files_deleted = deleted;
    Ok(report)
}

/// Result of indexing a single file path under an archive root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SingleFileOutcome {
    Unchanged,
    Appended,
    IndexedFull,
    EmptyOrNonMseed,
    Removed,
}

pub(crate) struct FileWrite<'a> {
    pub root: &'a ResolvedArchiveRoot,
    pub path: PathBuf,
    pub write: IndexWrite,
}

/// Planned `sections` plus `spans` rows one write inserts, including append extensions and the
/// extra spans an append adds to its last section. A delete plans no rows.
pub(crate) fn planned_rows(write: &IndexWrite) -> usize {
    match write {
        IndexWrite::Replace(_, sections) => sections.iter().map(|s| 1 + s.spans.len()).sum(),
        IndexWrite::Append(update) => {
            usize::from(update.extend_section.is_some())
                + usize::from(update.extend_span.is_some())
                + update.extra_spans_for_last_section.len()
                + update
                    .new_sections
                    .iter()
                    .map(|s| 1 + s.spans.len())
                    .sum::<usize>()
        }
        IndexWrite::Delete(_) => 0,
    }
}

/// Commit limits for planned archive index writes: `max_files` slots and `max_rows` planned
/// `sections` plus `spans` rows, where `0` rows disables only the row cap.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BatchBudget {
    max_files: usize,
    max_rows: usize,
}

impl BatchBudget {
    pub(crate) fn new(max_files: usize, max_rows: usize) -> Self {
        Self {
            max_files: max_files.max(1),
            max_rows,
        }
    }

    /// Whether one more write of `next_rows` planned rows fits within both limits.
    fn fits(&self, files: usize, rows: usize, next_rows: usize) -> bool {
        files < self.max_files
            && (self.max_rows == 0 || rows.saturating_add(next_rows) <= self.max_rows)
    }
}

/// Writes planned for one commit, tracking the rows they will insert.
pub(crate) struct PlannedWrites<'a> {
    budget: BatchBudget,
    writes: Vec<FileWrite<'a>>,
    rows: usize,
}

impl<'a> PlannedWrites<'a> {
    pub(crate) fn new(budget: BatchBudget) -> Self {
        Self {
            budget,
            writes: Vec::new(),
            rows: 0,
        }
    }

    /// Whether `write` still fits, so a file over either cap is committed by itself.
    pub(crate) fn fits(&self, write: &IndexWrite) -> bool {
        self.budget
            .fits(self.writes.len(), self.rows, planned_rows(write))
    }

    pub(crate) fn push(&mut self, write: FileWrite<'a>) {
        self.rows = self.rows.saturating_add(planned_rows(&write.write));
        self.writes.push(write);
    }

    pub(crate) fn at_file_cap(&self) -> bool {
        self.writes.len() >= self.budget.max_files
    }

    /// Take the planned writes for a commit and reset the row count.
    pub(crate) fn take(&mut self) -> Vec<FileWrite<'a>> {
        self.rows = 0;
        std::mem::take(&mut self.writes)
    }
}

#[derive(Default)]
pub(crate) struct CommitResult {
    pub failures: Vec<(Vec<PathBuf>, IndexError)>,
    pub replanned: bool,
}

/// Apply the chunk, reprobe only stale writes, and preserve the identities of failed writes.
pub(crate) async fn commit_file_writes(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    writes: Vec<FileWrite<'_>>,
    subindex_secs: u64,
) -> CommitResult {
    let mut result = CommitResult::default();
    if writes.is_empty() {
        return result;
    }
    let (files, writes): (Vec<_>, Vec<_>) = writes
        .into_iter()
        .map(|item| ((item.root, item.path), item.write))
        .unzip();
    let failures = match driver.apply_batch(writes).await {
        Ok(()) => return result,
        Err(IndexError::FailedWrites(failures)) => failures,
        Err(IndexError::StaleBase) if files.len() == 1 => vec![(0, IndexError::StaleBase)],
        Err(err) => {
            result
                .failures
                .push((files.into_iter().map(|(_, path)| path).collect(), err));
            return result;
        }
    };

    for (position, err) in failures {
        let Some((root, path)) = files.get(position) else {
            result.failures.push((Vec::new(), err));
            continue;
        };
        let applied = match err {
            IndexError::StaleBase => {
                result.replanned = true;
                index_single_file(driver, root, path, subindex_secs)
                    .await
                    .map(|_| ())
            }
            err => Err(err),
        };
        if let Err(err) = applied {
            result.failures.push((vec![path.clone()], err));
        }
    }
    result
}

async fn commit_scan_writes(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    writes: Vec<FileWrite<'_>>,
    subindex_secs: u64,
) -> Result<(), IndexError> {
    if let Some((_, err)) = commit_file_writes(driver, writes, subindex_secs)
        .await
        .failures
        .into_iter()
        .next()
    {
        return Err(err);
    }
    Ok(())
}

async fn pause(duration: Duration, shutdown_rx: Option<&watch::Receiver<bool>>) {
    if duration.is_zero() {
        return;
    }
    match shutdown_rx.cloned() {
        Some(mut rx) => tokio::select! {
            () = tokio::time::sleep(duration) => {}
            _ = rx.wait_for(|stop| *stop) => {}
        },
        None => tokio::time::sleep(duration).await,
    }
}

/// Incrementally index or remove a single file inside `root`.
pub async fn index_single_file(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root: &ResolvedArchiveRoot,
    abs_path: &Path,
    subindex_secs: u64,
) -> Result<SingleFileOutcome, IndexError> {
    for _ in 0..2 {
        match apply_single_file(driver, root, abs_path, subindex_secs).await {
            Err(IndexError::StaleBase) => {}
            result => return result,
        }
    }
    apply_single_file(driver, root, abs_path, subindex_secs).await
}

async fn apply_single_file(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root: &ResolvedArchiveRoot,
    abs_path: &Path,
    subindex_secs: u64,
) -> Result<SingleFileOutcome, IndexError> {
    let (outcome, write) = plan_single_file(driver, root, abs_path, subindex_secs).await?;
    if let Some(write) = write {
        crate::index::driver::apply_file_write(driver.as_ref(), write).await?;
    }
    Ok(outcome)
}

pub(crate) fn normalized_rel_path(root: &ResolvedArchiveRoot, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(&root.root_path).ok()?;
    Some(rel.to_string_lossy().replace('\\', "/"))
}

/// Read `abs_path` and work out its index write without applying it. The plan is against committed
/// state, so plan each file at most once per batch and apply the batch before planning it again.
pub(crate) async fn plan_single_file(
    driver: &Arc<dyn AvailabilityIndexDriver>,
    root: &ResolvedArchiveRoot,
    abs_path: &Path,
    subindex_secs: u64,
) -> Result<(SingleFileOutcome, Option<IndexWrite>), IndexError> {
    let Some(rel_path) = normalized_rel_path(root, abs_path) else {
        return Ok((SingleFileOutcome::EmptyOrNonMseed, None));
    };
    if rel_path.is_empty() || should_skip_rel_path(&rel_path) {
        return Ok((SingleFileOutcome::EmptyOrNonMseed, None));
    }

    let meta = match tokio::fs::metadata(abs_path).await {
        Ok(m) if m.is_file() => FileStat::from_metadata(&m),
        Ok(_) => return Ok((SingleFileOutcome::EmptyOrNonMseed, None)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let prev = driver.get_file_state(root.root_id, &rel_path).await?;
            let delete = prev.map(|p| IndexWrite::Delete(p.file.file_id));
            return Ok((SingleFileOutcome::Removed, delete));
        }
        Err(err) => return Err(IndexError::Io(err)),
    };

    let existing_state = driver.get_file_state(root.root_id, &rel_path).await?;
    if let Some(state) = &existing_state
        && state.file.size_bytes == meta.size_bytes
        && state.file.mtime_ns == meta.mtime_ns
        && state.file.inode == meta.inode
    {
        return Ok((SingleFileOutcome::Unchanged, None));
    }

    let subindex_ns = i64::try_from(subindex_secs)
        .unwrap_or(3600)
        .saturating_mul(1_000_000_000);
    let scanned_ns = current_utc_ns();
    let updated_ns = if meta.mtime_ns > 0 {
        meta.mtime_ns
    } else {
        scanned_ns
    };

    // Append-only fast path: same inode, file grew, and we have a prior indexed prefix.
    if let Some(state) = existing_state.as_ref()
        && state.file.inode == meta.inode
        && meta.size_bytes > state.file.size_bytes
        && state.file.size_bytes > 0
    {
        let start_offset = state.file.size_bytes as u64;
        let stat_len = meta.size_bytes as u64;
        let path_owned = abs_path.to_path_buf();
        let parsed_tail = tokio::task::spawn_blocking(move || {
            parse_mseed_records_from_offset(&path_owned, start_offset, stat_len)
        })
        .await
        .map_err(|e| IndexError::Io(std::io::Error::other(format!("scanner join error: {e}"))))?;

        if let Ok(tail) = parsed_tail {
            if tail.valid_prefix_at_start && !tail.records.is_empty() {
                let append_update = build_append_update(
                    state,
                    tail.end_offset as i64,
                    meta.mtime_ns,
                    scanned_ns,
                    updated_ns,
                    subindex_ns,
                    &tail.records,
                );
                let write = IndexWrite::Append(append_update);
                return Ok((SingleFileOutcome::Appended, Some(write)));
            }
            if tail.records.is_empty() && tail.truncated_at_eof {
                // Incomplete trailing record mid-flush; keep prior indexed prefix intact.
                return Ok((SingleFileOutcome::Unchanged, None));
            }
        }
    }

    // Full scan fallback (new file, shrunk/truncated file, rotated inode, or rewritten tail).
    let path_owned = abs_path.to_path_buf();
    let stat_len = meta.size_bytes as u64;
    let parsed = tokio::task::spawn_blocking(move || {
        parse_mseed_records_from_offset(&path_owned, 0, stat_len)
    })
    .await
    .map_err(|e| IndexError::Io(std::io::Error::other(format!("scanner join error: {e}"))))?;
    let full = match parsed {
        // Purged between metadata() and open(): gone, not a reason to abort the root's sweep.
        Err(IndexError::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => {
            let delete = existing_state.map(|p| IndexWrite::Delete(p.file.file_id));
            return Ok((SingleFileOutcome::Removed, delete));
        }
        other => other?,
    };

    if full.records.is_empty() {
        if let Some(prev) = existing_state {
            let delete = IndexWrite::Delete(prev.file.file_id);
            return Ok((SingleFileOutcome::Removed, Some(delete)));
        }
        return Ok((SingleFileOutcome::EmptyOrNonMseed, None));
    }

    let sections = build_sections_from_records(&full.records, subindex_ns, updated_ns);
    let new_file = NewArchiveFile {
        root_id: root.root_id,
        rel_path,
        size_bytes: full.end_offset as i64,
        mtime_ns: meta.mtime_ns,
        inode: meta.inode,
        scanned_ns,
        replaces: existing_state.map_or(ExpectedRow::Absent, |s| ExpectedRow::Base {
            file_id: s.file.file_id,
            size_bytes: s.file.size_bytes,
            mtime_ns: s.file.mtime_ns,
            inode: s.file.inode,
        }),
    };
    let write = IndexWrite::Replace(new_file, sections);
    Ok((SingleFileOutcome::IndexedFull, Some(write)))
}

#[derive(Debug, Clone, Copy)]
struct FileStat {
    size_bytes: i64,
    mtime_ns: i64,
    inode: i64,
}

impl FileStat {
    fn from_metadata(meta: &fs::Metadata) -> Self {
        let size_bytes = i64::try_from(meta.len()).unwrap_or(i64::MAX);
        let mtime_ns = meta
            .mtime()
            .saturating_mul(1_000_000_000)
            .saturating_add(meta.mtime_nsec());
        let inode = meta.ino() as i64;
        Self {
            size_bytes,
            mtime_ns,
            inode,
        }
    }
}

struct DiscoveredFile {
    abs_path: PathBuf,
    rel_path: String,
    meta: FileStat,
}

/// The indexable files below `dir`, which may be any directory inside a root.
pub(crate) async fn files_under(dir: PathBuf) -> Result<Vec<PathBuf>, IndexError> {
    tokio::task::spawn_blocking(move || {
        let files = discover_archive_files(&dir, None)?;
        Ok(files.into_iter().map(|file| file.abs_path).collect())
    })
    .await
    .map_err(|e| IndexError::Io(std::io::Error::other(format!("scanner join error: {e}"))))?
}

fn discover_archive_files(
    root: &Path,
    shutdown_rx: Option<&watch::Receiver<bool>>,
) -> Result<Vec<DiscoveredFile>, IndexError> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];

    while let Some(dir) = stack.pop() {
        if shutdown_rx.is_some_and(|rx| *rx.borrow()) {
            return Ok(out);
        }
        let entries = match fs::read_dir(&dir) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(IndexError::Io(err)),
        };

        for entry_res in entries {
            if shutdown_rx.is_some_and(|rx| *rx.borrow()) {
                return Ok(out);
            }
            let entry = match entry_res {
                Ok(e) => e,
                Err(_) => continue,
            };
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str.starts_with('.') {
                continue;
            }
            let path = entry.path();
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                stack.push(path);
            } else if ft.is_file() {
                let Ok(rel) = path.strip_prefix(root) else {
                    continue;
                };
                let rel_path = rel.to_string_lossy().replace('\\', "/");
                if should_skip_rel_path(&rel_path) {
                    continue;
                }
                if let Ok(meta) = entry.metadata() {
                    out.push(DiscoveredFile {
                        abs_path: path,
                        rel_path,
                        meta: FileStat::from_metadata(&meta),
                    });
                }
            }
        }
    }

    out.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    Ok(out)
}

pub(crate) fn should_skip_rel_path(rel_path: &str) -> bool {
    has_hidden_segment(rel_path) || has_ignored_extension(rel_path)
}

pub(crate) fn has_hidden_segment(rel_path: &str) -> bool {
    rel_path.split('/').any(|seg| seg.starts_with('.'))
}

pub(crate) fn has_ignored_extension(rel_path: &str) -> bool {
    let lower = rel_path.to_ascii_lowercase();
    const IGNORED_EXTS: &[&str] = &[
        ".tmp", ".part", ".lock", ".db", ".db-wal", ".db-shm", ".sqlite", ".sqlite3", ".toml",
        ".json", ".xml", ".txt", ".md", ".log", ".rkyv",
    ];
    IGNORED_EXTS.iter().any(|ext| lower.ends_with(ext))
}

#[derive(Debug, Clone)]
struct ParsedMseedRecord {
    network: String,
    station: String,
    location: String,
    channel: String,
    quality: String,
    sample_rate: f64,
    format_version: i32,
    start_ns: i64,
    end_ns: i64,
    byte_offset: i64,
    byte_len: i64,
}

struct ParseResult {
    records: Vec<ParsedMseedRecord>,
    end_offset: u64,
    valid_prefix_at_start: bool,
    truncated_at_eof: bool,
}

fn is_partial_v2_header_prefix(buf: &[u8]) -> bool {
    buf.len() >= 7
        && buf[..6].iter().all(u8::is_ascii_digit)
        && matches!(buf[6], b'D' | b'R' | b'Q' | b'M' | b' ')
}

/// Reads no further than `stat_len`, the size taken together with the mtime that gets stored:
/// a record appended since would give the row a newer size than its mtime, and the next event
/// would then reindex the whole file.
fn parse_mseed_records_from_offset(
    path: &Path,
    start_offset: u64,
    stat_len: u64,
) -> Result<ParseResult, IndexError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len().min(stat_len);
    if start_offset >= file_len {
        return Ok(ParseResult {
            records: Vec::new(),
            end_offset: start_offset,
            valid_prefix_at_start: true,
            truncated_at_eof: false,
        });
    }
    file.seek(SeekFrom::Start(start_offset))?;
    let mut file = file.take(file_len - start_offset);

    let mut records = Vec::new();
    let mut buf = Vec::with_capacity(READ_CHUNK_BYTES);
    let mut read_buf = vec![0u8; READ_CHUNK_BYTES];
    let mut cursor_file_offset = start_offset;
    let mut eof = false;
    let mut valid_prefix_at_start = false;
    let mut truncated_at_eof = false;
    let parse_opts = ParseOptions {
        validate_crc: false,
        validate_extra_json: false,
    };

    loop {
        while !eof && buf.len() < MS2_FSDH_LEN.max(READ_CHUNK_BYTES) {
            let n = file.read(&mut read_buf)?;
            if n == 0 {
                eof = true;
                break;
            }
            buf.extend_from_slice(&read_buf[..n]);
        }

        if buf.len() < MS3_FSDH_LEN {
            if !buf.is_empty() {
                truncated_at_eof = true;
            }
            break;
        }

        let (_ver, reclen) = match detect_record_len(&buf) {
            Ok(v) => v,
            Err(_) => {
                if eof && buf.len() < MS2_FSDH_LEN && is_partial_v2_header_prefix(&buf) {
                    truncated_at_eof = true;
                }
                break;
            }
        };

        while !eof && buf.len() < reclen {
            let n = file.read(&mut read_buf)?;
            if n == 0 {
                eof = true;
                break;
            }
            buf.extend_from_slice(&read_buf[..n]);
        }

        if buf.len() < reclen {
            // Trailing partial record still being flushed; stop cleanly at last complete record.
            truncated_at_eof = true;
            break;
        }

        let rec_slice = &buf[..reclen];
        let header = match parse_header_with_options(rec_slice, parse_opts) {
            Ok(h) => h,
            Err(_) => break,
        };

        if cursor_file_offset == start_offset {
            valid_prefix_at_start = true;
        }

        let sr_hz = header.sample_rate_hz();
        if header.sample_count > 0 && sr_hz.is_finite() && sr_hz > 0.0 {
            let start_ns = header.start_time.as_nanos();
            // SeisComP / FDSN DataSegment exclusive end timestamp: start + sample_count / sample_rate.
            let end_ns = header
                .start_time
                .sample_time(i64::from(header.sample_count), header.sample_rate)
                .as_nanos();
            let quality = crate::dataselect::extract_record_quality(&header);
            records.push(ParsedMseedRecord {
                network: header.source_id.network().to_string(),
                station: header.source_id.station().to_string(),
                location: header.source_id.location().to_string(),
                channel: header.source_id.channel_code(),
                quality,
                sample_rate: sr_hz,
                format_version: i32::from(header.format_version),
                start_ns,
                end_ns: end_ns.max(start_ns),
                byte_offset: i64::try_from(cursor_file_offset).unwrap_or(i64::MAX),
                byte_len: i64::try_from(reclen).unwrap_or(i64::MAX),
            });
        }

        buf.drain(..reclen);
        cursor_file_offset = cursor_file_offset.saturating_add(reclen as u64);
    }

    Ok(ParseResult {
        records,
        end_offset: cursor_file_offset,
        valid_prefix_at_start,
        truncated_at_eof,
    })
}

struct SectionBuilder {
    network: String,
    station: String,
    location: String,
    channel: String,
    quality: String,
    sample_rate: f64,
    format_version: i32,
    start_ns: i64,
    end_ns: i64,
    byte_offset: i64,
    byte_len: i64,
    timeindex: Option<Vec<TimeIndexEntry>>,
    updated_ns: i64,
    spans: Vec<NewSpan>,
}

impl SectionBuilder {
    fn new(rec: &ParsedMseedRecord, updated_ns: i64) -> Self {
        Self {
            network: rec.network.clone(),
            station: rec.station.clone(),
            location: rec.location.clone(),
            channel: rec.channel.clone(),
            quality: rec.quality.clone(),
            sample_rate: rec.sample_rate,
            format_version: rec.format_version,
            start_ns: rec.start_ns,
            end_ns: rec.end_ns,
            byte_offset: rec.byte_offset,
            byte_len: rec.byte_len,
            timeindex: Some(vec![TimeIndexEntry {
                timestamp_ns: rec.start_ns,
                byte_offset: rec.byte_offset,
            }]),
            updated_ns,
            spans: vec![NewSpan {
                network: rec.network.clone(),
                station: rec.station.clone(),
                location: rec.location.clone(),
                channel: rec.channel.clone(),
                quality: rec.quality.clone(),
                sample_rate: rec.sample_rate,
                start_ns: rec.start_ns,
                end_ns: rec.end_ns,
                updated_ns,
            }],
        }
    }

    fn matches_section(&self, rec: &ParsedMseedRecord) -> bool {
        self.network == rec.network
            && self.station == rec.station
            && self.location == rec.location
            && self.channel == rec.channel
            && self.quality == rec.quality
            && sample_rates_equal(self.sample_rate, rec.sample_rate)
            && self.format_version == rec.format_version
            && self.byte_offset.saturating_add(self.byte_len) == rec.byte_offset
    }

    fn push_record(&mut self, rec: &ParsedMseedRecord, subindex_ns: i64, updated_ns: i64) {
        // Invalidate sparse timeindex whenever a record starts before the section's prior max
        // end time so overlapping or negative-jitter records cannot cause byte seeks to skip data.
        if rec.start_ns < self.end_ns {
            self.timeindex = None;
        } else if let Some(entries) = &mut self.timeindex {
            let should_add = entries
                .last()
                .is_none_or(|last| rec.start_ns.saturating_sub(last.timestamp_ns) >= subindex_ns);
            if should_add {
                entries.push(TimeIndexEntry {
                    timestamp_ns: rec.start_ns,
                    byte_offset: rec.byte_offset,
                });
            }
        }
        self.start_ns = self.start_ns.min(rec.start_ns);
        self.end_ns = self.end_ns.max(rec.end_ns);
        self.byte_len = self.byte_len.saturating_add(rec.byte_len);
        self.updated_ns = updated_ns;

        if let Some(last_span) = self.spans.last_mut()
            && can_merge_contiguous(
                last_span.sample_rate,
                last_span.end_ns,
                rec.sample_rate,
                rec.start_ns,
            )
        {
            last_span.start_ns = last_span.start_ns.min(rec.start_ns);
            last_span.end_ns = last_span.end_ns.max(rec.end_ns);
            last_span.updated_ns = updated_ns;
            return;
        }

        self.spans.push(NewSpan {
            network: rec.network.clone(),
            station: rec.station.clone(),
            location: rec.location.clone(),
            channel: rec.channel.clone(),
            quality: rec.quality.clone(),
            sample_rate: rec.sample_rate,
            start_ns: rec.start_ns,
            end_ns: rec.end_ns,
            updated_ns,
        });
    }

    fn finish(self) -> NewSection {
        NewSection {
            network: self.network,
            station: self.station,
            location: self.location,
            channel: self.channel,
            quality: self.quality,
            sample_rate: self.sample_rate,
            format_version: self.format_version,
            start_ns: self.start_ns,
            end_ns: self.end_ns,
            byte_offset: self.byte_offset,
            byte_len: self.byte_len,
            timeindex_blob: self.timeindex.map(|entries| encode_timeindex(&entries)),
            updated_ns: self.updated_ns,
            spans: self.spans,
        }
    }
}

fn can_merge_contiguous(
    prev_rate: f64,
    prev_end_ns: i64,
    next_rate: f64,
    next_start_ns: i64,
) -> bool {
    if !sample_rates_equal(prev_rate, next_rate) {
        return false;
    }
    let jitter_ns = jitter_ns_for_sample_rate(prev_rate);
    let diff = next_start_ns.saturating_sub(prev_end_ns);
    diff <= jitter_ns && diff.saturating_neg() <= jitter_ns
}

fn build_sections_from_records(
    records: &[ParsedMseedRecord],
    subindex_ns: i64,
    updated_ns: i64,
) -> Vec<NewSection> {
    let mut sections: Vec<SectionBuilder> = Vec::new();
    for rec in records {
        if let Some(current) = sections.last_mut()
            && current.matches_section(rec)
        {
            current.push_record(rec, subindex_ns, updated_ns);
            continue;
        }
        sections.push(SectionBuilder::new(rec, updated_ns));
    }
    sections.into_iter().map(SectionBuilder::finish).collect()
}

fn build_append_update(
    state: &FileIndexState,
    new_size_bytes: i64,
    new_mtime_ns: i64,
    scanned_ns: i64,
    updated_ns: i64,
    subindex_ns: i64,
    tail_records: &[ParsedMseedRecord],
) -> AppendFileUpdate {
    let mut idx = 0usize;
    let mut extend_section: Option<SectionExtension> = None;
    let mut extend_span: Option<SpanExtension> = None;
    let mut extra_spans_for_last_section: Vec<NewSpan> = Vec::new();

    if let Some(last_sec) = &state.last_section {
        let mut sec_start_ns = last_sec.start_ns;
        let mut sec_end_ns = last_sec.end_ns;
        let mut sec_byte_len = last_sec.byte_len;
        let mut timeindex = last_sec.timeindex_blob.as_deref().map(decode_timeindex);
        let mut cur_span_ext = state
            .last_span
            .as_ref()
            .map(|sp| (sp.span_id, sp.sample_rate, sp.start_ns, sp.end_ns, false));
        let mut extended_any = false;

        while idx < tail_records.len() {
            let rec = &tail_records[idx];
            let expected_off = last_sec.byte_offset.saturating_add(sec_byte_len);
            if rec.network != last_sec.network
                || rec.station != last_sec.station
                || rec.location != last_sec.location
                || rec.channel != last_sec.channel
                || rec.quality != last_sec.quality
                || !sample_rates_equal(last_sec.sample_rate, rec.sample_rate)
                || rec.format_version != last_sec.format_version
                || rec.byte_offset != expected_off
            {
                break;
            }

            extended_any = true;
            if rec.start_ns < sec_end_ns
                || timeindex
                    .as_ref()
                    .and_then(|e| e.last())
                    .is_some_and(|last| rec.start_ns < last.timestamp_ns)
            {
                timeindex = None;
            } else if let Some(entries) = &mut timeindex {
                let should_add = entries.last().is_none_or(|last| {
                    rec.start_ns.saturating_sub(last.timestamp_ns) >= subindex_ns
                });
                if should_add {
                    entries.push(TimeIndexEntry {
                        timestamp_ns: rec.start_ns,
                        byte_offset: rec.byte_offset,
                    });
                }
            }
            sec_start_ns = sec_start_ns.min(rec.start_ns);
            sec_end_ns = sec_end_ns.max(rec.end_ns);
            sec_byte_len = sec_byte_len.saturating_add(rec.byte_len);

            if let Some(last_extra) = extra_spans_for_last_section.last_mut() {
                if can_merge_contiguous(
                    last_extra.sample_rate,
                    last_extra.end_ns,
                    rec.sample_rate,
                    rec.start_ns,
                ) {
                    last_extra.start_ns = last_extra.start_ns.min(rec.start_ns);
                    last_extra.end_ns = last_extra.end_ns.max(rec.end_ns);
                    last_extra.updated_ns = updated_ns;
                } else {
                    extra_spans_for_last_section.push(NewSpan {
                        network: rec.network.clone(),
                        station: rec.station.clone(),
                        location: rec.location.clone(),
                        channel: rec.channel.clone(),
                        quality: rec.quality.clone(),
                        sample_rate: rec.sample_rate,
                        start_ns: rec.start_ns,
                        end_ns: rec.end_ns,
                        updated_ns,
                    });
                }
            } else if let Some((_, sp_rate, sp_start, sp_end, modified)) = &mut cur_span_ext
                && can_merge_contiguous(*sp_rate, *sp_end, rec.sample_rate, rec.start_ns)
            {
                *sp_start = (*sp_start).min(rec.start_ns);
                *sp_end = (*sp_end).max(rec.end_ns);
                *modified = true;
            } else {
                extra_spans_for_last_section.push(NewSpan {
                    network: rec.network.clone(),
                    station: rec.station.clone(),
                    location: rec.location.clone(),
                    channel: rec.channel.clone(),
                    quality: rec.quality.clone(),
                    sample_rate: rec.sample_rate,
                    start_ns: rec.start_ns,
                    end_ns: rec.end_ns,
                    updated_ns,
                });
            }

            idx += 1;
        }

        if extended_any {
            extend_section = Some(SectionExtension {
                section_id: last_sec.section_id,
                start_ns: sec_start_ns,
                end_ns: sec_end_ns,
                byte_len: sec_byte_len,
                timeindex_blob: timeindex.map(|entries| encode_timeindex(&entries)),
                updated_ns,
            });
            if let Some((span_id, _, start_ns, end_ns, true)) = cur_span_ext {
                extend_span = Some(SpanExtension {
                    span_id,
                    start_ns,
                    end_ns,
                    updated_ns,
                });
            }
        }
    }

    let new_sections = if idx < tail_records.len() {
        build_sections_from_records(&tail_records[idx..], subindex_ns, updated_ns)
    } else {
        Vec::new()
    };

    AppendFileUpdate {
        file_id: state.file.file_id,
        previous_size_bytes: state.file.size_bytes,
        previous_mtime_ns: state.file.mtime_ns,
        previous_inode: state.file.inode,
        size_bytes: new_size_bytes,
        mtime_ns: new_mtime_ns,
        scanned_ns,
        extend_section,
        extend_span,
        extra_spans_for_last_section,
        new_sections,
    }
}

fn current_utc_ns() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(dur) => {
            let secs = i64::try_from(dur.as_secs()).unwrap_or(0);
            secs.saturating_mul(1_000_000_000)
                .saturating_add(i64::from(dur.subsec_nanos()))
        }
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_appended_after_the_stat_is_left_for_the_next_event() {
        use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
        let sid = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").unwrap();
        let start = NsTime::parse_str("2024-02-01T00:00:00Z").unwrap();
        let mut opts = PackOptions::new(sid, start, 10.0);
        opts.encoding = Encoding::Int32;
        opts.record_len = 512;
        let (recs, _) = pack_v2(&opts, SampleSlice::I32(&[1; 50])).unwrap();
        let record = recs.concat();
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("file");
        std::fs::write(&path, [&record[..], &record[..]].concat()).unwrap();

        // The file held one record when it was stat'ed.
        let parsed = parse_mseed_records_from_offset(&path, 0, 512).unwrap();
        assert_eq!((parsed.records.len(), parsed.end_offset), (1, 512));
    }

    #[test]
    fn jitter_tolerance_matches_half_sample_period() {
        assert_eq!(jitter_ns_for_sample_rate(100.0), 5_000_000);
        assert_eq!(jitter_ns_for_sample_rate(50.0), 10_000_000);
        assert_eq!(jitter_ns_for_sample_rate(20.0), 25_000_000);
        assert_eq!(jitter_ns_for_sample_rate(1.0), 500_000_000);
        assert_eq!(jitter_ns_for_sample_rate(0.0), 0);
    }

    #[test]
    fn can_merge_contiguous_enforces_exact_jitter_bound() {
        // 100 Hz -> jitter = 5 ms
        assert!(can_merge_contiguous(
            100.0,
            1_000_000_000,
            100.0,
            1_000_000_000
        ));
        assert!(can_merge_contiguous(
            100.0,
            1_000_000_000,
            100.0,
            1_005_000_000
        ));
        assert!(can_merge_contiguous(
            100.0,
            1_000_000_000,
            100.0,
            995_000_000
        ));
        assert!(!can_merge_contiguous(
            100.0,
            1_000_000_000,
            100.0,
            1_005_000_001
        ));
        assert!(!can_merge_contiguous(
            100.0,
            1_000_000_000,
            100.0,
            994_999_999
        ));
        assert!(!can_merge_contiguous(
            100.0,
            1_000_000_000,
            50.0,
            1_000_000_000
        ));
    }

    #[tokio::test]
    async fn an_unreadable_root_does_not_stop_the_others() {
        use crate::index::sql::SqlAvailabilityIndexDriver;

        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("file"), b"x").unwrap();
        let root = |root_id, root_path| ResolvedArchiveRoot {
            root_id,
            name: format!("root{root_id}"),
            layout: "sds".into(),
            root_path,
            template: String::new(),
        };
        // Below a regular file, so stat fails with ENOTDIR even when the tests run as root.
        let broken = root(1, dir.path().join("file/sub"));
        let healthy = root(2, dir.path().join("healthy"));
        fs::create_dir(&healthy.root_path).unwrap();
        let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
            SqlAvailabilityIndexDriver::connect_in_memory()
                .await
                .unwrap(),
        );
        let stale = NewArchiveFile {
            root_id: 2,
            rel_path: "gone".into(),
            size_bytes: 1,
            mtime_ns: 1,
            inode: 1,
            scanned_ns: 1,
            replaces: ExpectedRow::Any,
        };
        driver.replace_file_index(stale, Vec::new()).await.unwrap();

        let res = reconcile_all_archives(&driver, &[broken, healthy], 3600).await;

        assert!(res.is_err(), "the unreadable root is still reported");
        assert!(driver.list_files_for_root(2).await.unwrap().is_empty());
    }

    // Another process indexes a file between this process planning it as new and committing.
    #[tokio::test]
    async fn stale_insert_plan_is_replanned_against_the_newer_row() {
        use crate::index::sql::SqlAvailabilityIndexDriver;
        use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};

        let record = |start: &str| {
            let sid = SourceId::from_nslc("IU", "RACE", "00", "LHZ").unwrap();
            let mut opts = PackOptions::new(sid, NsTime::parse_str(start).unwrap(), 1.0);
            opts.encoding = Encoding::Int32;
            opts.record_len = 512;
            pack_v2(&opts, SampleSlice::I32(&[0; 10]))
                .unwrap()
                .0
                .concat()
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("day");
        fs::write(&path, record("2024-01-01T00:00:00Z")).unwrap();
        let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
            SqlAvailabilityIndexDriver::connect_in_memory()
                .await
                .unwrap(),
        );
        let root = ResolvedArchiveRoot {
            root_id: 1,
            name: "arch".into(),
            layout: "custom".into(),
            root_path: tmp.path().to_path_buf(),
            template: "day".into(),
        };

        let (_, stale) = plan_single_file(&driver, &root, &path, 3600).await.unwrap();
        let mut grown = fs::read(&path).unwrap();
        grown.extend(record("2024-01-01T00:01:40Z"));
        fs::write(&path, grown).unwrap();
        index_single_file(&driver, &root, &path, 3600)
            .await
            .unwrap();

        let write = FileWrite {
            root: &root,
            path: path.clone(),
            write: stale.unwrap(),
        };
        let commit = commit_file_writes(&driver, vec![write], 3600).await;

        assert!(commit.replanned && commit.failures.is_empty());
        let row = driver.get_file_state(1, "day").await.unwrap().unwrap().file;
        assert_eq!(row.size_bytes, 1024, "stale plan regressed the newer row");
    }
}
