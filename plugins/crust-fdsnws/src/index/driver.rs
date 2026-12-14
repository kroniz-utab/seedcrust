use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

use sqlx::error::DatabaseError;
use thiserror::Error;

/// Boxed `Send` future alias used by the object-safe [`AvailabilityIndexDriver`] trait.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Errors emitted by [`AvailabilityIndexDriver`], SQL backends, archive scanners, or watchers.
#[derive(Debug, Error)]
pub enum IndexError {
    #[error("unsupported or invalid [index].database_url '{0}'")]
    UnsupportedDatabaseUrl(String),

    #[error("SQL database error: {0}")]
    Sql(#[from] sqlx::Error),

    #[error("SQLite wal_autocheckpoint_pages must be in 1..=2147483647")]
    InvalidWalAutocheckpoint,

    #[error("planned base for an archive file changed")]
    StaleBase,

    /// Failures indexed by their position in the batch. All other writes committed.
    #[error("{} index writes failed", .0.len())]
    FailedWrites(Vec<(usize, IndexError)>),

    #[error("filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("miniSEED indexing error: {0}")]
    Mseed(String),

    #[error("invalid archive configuration: {0}")]
    InvalidArchiveConfig(String),

    #[error("filesystem watcher error: {0}")]
    Watch(String),
}

impl IndexError {
    pub(crate) fn is_retryable(&self) -> bool {
        use std::io::ErrorKind;
        match self {
            Self::StaleBase | Self::Sql(sqlx::Error::PoolTimedOut | sqlx::Error::Io(_)) => true,
            Self::Io(err) => matches!(
                err.kind(),
                ErrorKind::Interrupted | ErrorKind::WouldBlock | ErrorKind::TimedOut
            ),
            Self::Sql(sqlx::Error::Database(err)) => {
                if let Some(sqlite) = err.try_downcast_ref::<sqlx::sqlite::SqliteError>() {
                    return sqlite
                        .code()
                        .and_then(|code| code.parse::<i32>().ok())
                        .is_some_and(|code| matches!(code & 0xff, 5 | 6));
                }
                if let Some(mysql) = err.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                    && matches!(mysql.number(), 1205 | 1213)
                {
                    return true;
                }
                err.code().is_some_and(|code| {
                    matches!(code.as_ref(), "40001" | "40P01" | "55P03" | "57P01")
                        || code.starts_with("08")
                })
            }
            _ => false,
        }
    }
}

/// Sparse time-index anchor inside a section's `timeindex_blob`.
///
/// Encoded as packed 16-byte little-endian `(timestamp_ns: i64, byte_offset: i64)` pairs
/// spaced at `[index].subindex_secs` intervals for Wave F3 `fdsnws-dataselect` byte seeks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeIndexEntry {
    pub timestamp_ns: i64,
    pub byte_offset: i64,
}

/// Encode sparse [`TimeIndexEntry`] pairs into packed 16-byte little-endian `timeindex_blob` bytes.
pub fn encode_timeindex(entries: &[TimeIndexEntry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(entries.len().saturating_mul(16));
    for entry in entries {
        out.extend_from_slice(&entry.timestamp_ns.to_le_bytes());
        out.extend_from_slice(&entry.byte_offset.to_le_bytes());
    }
    out
}

/// Decode packed 16-byte little-endian `timeindex_blob` bytes into [`TimeIndexEntry`] pairs.
pub fn decode_timeindex(blob: &[u8]) -> Vec<TimeIndexEntry> {
    let count = blob.len() / 16;
    let mut out = Vec::with_capacity(count);
    for chunk in blob.as_chunks::<16>().0 {
        let ts = i64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        let off = i64::from_le_bytes([
            chunk[8], chunk[9], chunk[10], chunk[11], chunk[12], chunk[13], chunk[14], chunk[15],
        ]);
        out.push(TimeIndexEntry {
            timestamp_ns: ts,
            byte_offset: off,
        });
    }
    out
}

/// Return the largest indexed `byte_offset` whose `timestamp_ns <= target_ns`, if any.
pub fn lookup_timeindex_offset(blob: &[u8], target_ns: i64) -> Option<i64> {
    let entries = decode_timeindex(blob);
    let idx = entries.partition_point(|entry| entry.timestamp_ns <= target_ns);
    if idx == 0 {
        None
    } else {
        Some(entries[idx - 1].byte_offset)
    }
}

/// Persisted row in `archive_files`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveFileRecord {
    pub file_id: i64,
    pub root_id: i64,
    pub rel_path: String,
    pub size_bytes: i64,
    pub mtime_ns: i64,
    pub inode: i64,
    pub scanned_ns: i64,
}

/// Row a Replace expects at `(root_id, rel_path)` when it commits; a mismatch is
/// [`IndexError::StaleBase`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedRow {
    /// Unconditional, for direct `replace_file_index` callers.
    Any,
    /// Planned against no row.
    Absent,
    /// Planned against this row.
    Base {
        file_id: i64,
        size_bytes: i64,
        mtime_ns: i64,
        inode: i64,
    },
}

/// Metadata payload for inserting or replacing an `archive_files` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewArchiveFile {
    pub root_id: i64,
    pub rel_path: String,
    pub size_bytes: i64,
    pub mtime_ns: i64,
    pub inode: i64,
    pub scanned_ns: i64,
    pub replaces: ExpectedRow,
}

/// Persisted row in `sections`.
#[derive(Debug, Clone, PartialEq)]
pub struct SectionRecord {
    pub section_id: i64,
    pub file_id: i64,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub quality: String,
    pub sample_rate: f64,
    pub format_version: i32,
    pub start_ns: i64,
    pub end_ns: i64,
    pub byte_offset: i64,
    pub byte_len: i64,
    pub timeindex_blob: Option<Vec<u8>>,
    pub updated_ns: i64,
}

/// Section joined with its owning `archive_files` `(root_id, rel_path)` for byte-range seeks.
#[derive(Debug, Clone, PartialEq)]
pub struct SectionWithFile {
    pub root_id: i64,
    pub rel_path: String,
    pub section: SectionRecord,
}

/// Persisted row in `spans`.
#[derive(Debug, Clone, PartialEq)]
pub struct SpanRecord {
    pub span_id: i64,
    pub section_id: i64,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub quality: String,
    pub sample_rate: f64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub updated_ns: i64,
}

/// New span to insert under a parent section.
#[derive(Debug, Clone, PartialEq)]
pub struct NewSpan {
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub quality: String,
    pub sample_rate: f64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub updated_ns: i64,
}

/// New section and its child spans to insert for an archive file.
#[derive(Debug, Clone, PartialEq)]
pub struct NewSection {
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub quality: String,
    pub sample_rate: f64,
    pub format_version: i32,
    pub start_ns: i64,
    pub end_ns: i64,
    pub byte_offset: i64,
    pub byte_len: i64,
    pub timeindex_blob: Option<Vec<u8>>,
    pub updated_ns: i64,
    pub spans: Vec<NewSpan>,
}

/// Existing file state loaded for append-only incremental indexing.
#[derive(Debug, Clone, PartialEq)]
pub struct FileIndexState {
    pub file: ArchiveFileRecord,
    pub last_section: Option<SectionRecord>,
    pub last_span: Option<SpanRecord>,
}

/// In-place extension of the tail section during an append-only fast-path scan.
#[derive(Debug, Clone, PartialEq)]
pub struct SectionExtension {
    pub section_id: i64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub byte_len: i64,
    pub timeindex_blob: Option<Vec<u8>>,
    pub updated_ns: i64,
}

/// In-place extension of the tail span during an append-only fast-path scan.
#[derive(Debug, Clone, PartialEq)]
pub struct SpanExtension {
    pub span_id: i64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub updated_ns: i64,
}

/// Atomic append-only update applying newly appended records to an existing indexed file.
#[derive(Debug, Clone, PartialEq)]
pub struct AppendFileUpdate {
    pub file_id: i64,
    pub previous_size_bytes: i64,
    pub previous_mtime_ns: i64,
    pub previous_inode: i64,
    pub size_bytes: i64,
    pub mtime_ns: i64,
    pub scanned_ns: i64,
    pub extend_section: Option<SectionExtension>,
    pub extend_span: Option<SpanExtension>,
    pub extra_spans_for_last_section: Vec<NewSpan>,
    pub new_sections: Vec<NewSection>,
}

/// Time and quality pre-filter pushed into SQL queries against `spans` and `sections`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpanQuery {
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    /// SEED quality indicators (`D`, `R`, `Q`, `M`). Empty or containing `*` disables filtering.
    pub qualities: Option<Vec<String>>,
    /// Exact non-wildcard network pre-filter list when all selectors are literal network codes.
    pub exact_networks: Option<Vec<String>>,
    /// Exact non-wildcard station pre-filter list when all selectors are literal station codes.
    pub exact_stations: Option<Vec<String>>,
}

/// One index write, so a watcher flush or a sweep chunk can commit them together.
#[derive(Debug, Clone, PartialEq)]
pub enum IndexWrite {
    Replace(NewArchiveFile, Vec<NewSection>),
    Append(AppendFileUpdate),
    Delete(i64),
}

/// `apply_batch` for backends that commit per file.
pub(crate) async fn apply_per_file<D: AvailabilityIndexDriver + ?Sized>(
    driver: &D,
    writes: Vec<IndexWrite>,
) -> Result<(), IndexError> {
    let mut failures = Vec::new();
    for (position, write) in writes.into_iter().enumerate() {
        if let Err(err) = apply_file_write(driver, write).await {
            failures.push((position, err));
        }
    }
    batch_result(failures)
}

pub(crate) async fn apply_file_write<D: AvailabilityIndexDriver + ?Sized>(
    driver: &D,
    write: IndexWrite,
) -> Result<(), IndexError> {
    match write {
        IndexWrite::Replace(file, sections) => {
            driver.replace_file_index(file, sections).await.map(|_| ())
        }
        IndexWrite::Append(update) => driver.append_file_index(update).await,
        IndexWrite::Delete(file_id) => driver.delete_file(file_id).await,
    }
}

pub(crate) fn batch_result(failures: Vec<(usize, IndexError)>) -> Result<(), IndexError> {
    if failures.is_empty() {
        Ok(())
    } else {
        Err(IndexError::FailedWrites(failures))
    }
}

/// Pluggable SQL persistence trait behind `crust-fdsnws` availability and archive indexing.
///
/// Implementations store normalized `archive_files`, `sections` (with sparse `timeindex_blob`),
/// and `spans` rows across SQLite WAL, PostgreSQL, and MySQL/MariaDB.
pub trait AvailabilityIndexDriver: Send + Sync + fmt::Debug {
    /// Human-readable backend name (`"sqlite"`, `"postgres"`, `"mysql"`).
    fn backend_name(&self) -> &'static str;

    /// Create tables and indexes idempotently if they do not exist.
    fn ensure_schema(&self) -> BoxFuture<'_, Result<(), IndexError>>;

    /// List all indexed files belonging to archive root `root_id`.
    fn list_files_for_root(
        &self,
        root_id: i64,
    ) -> BoxFuture<'_, Result<Vec<ArchiveFileRecord>, IndexError>>;

    /// Fetch existing file metadata plus its trailing section and span for append-only scanning.
    fn get_file_state(
        &self,
        root_id: i64,
        rel_path: &str,
    ) -> BoxFuture<'_, Result<Option<FileIndexState>, IndexError>>;

    /// Atomically replace all indexed sections and spans for `(file.root_id, file.rel_path)`,
    /// or return [`IndexError::StaleBase`] without writing if `file.replaces` no longer holds.
    fn replace_file_index(
        &self,
        file: NewArchiveFile,
        sections: Vec<NewSection>,
    ) -> BoxFuture<'_, Result<i64, IndexError>>;

    /// Atomically append to the expected file state or return [`IndexError::StaleBase`].
    fn append_file_index(&self, update: AppendFileUpdate) -> BoxFuture<'_, Result<(), IndexError>>;

    /// Delete one `archive_files` row (cascading to `sections` and `spans`).
    fn delete_file(&self, file_id: i64) -> BoxFuture<'_, Result<(), IndexError>>;

    /// Apply `writes` in one transaction where the backend supports it.
    ///
    /// Return [`IndexError::FailedWrites`] for individual failures with all other writes committed.
    /// An error for the whole batch means the caller must replan it from current file state.
    /// The default runs the per-file methods, one commit each.
    fn apply_batch(&self, writes: Vec<IndexWrite>) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(apply_per_file(self, writes))
    }

    /// Delete every indexed file below the directory `rel_dir` of `root_id`, without listing rows.
    fn delete_files_under(
        &self,
        root_id: i64,
        rel_dir: &str,
    ) -> BoxFuture<'_, Result<u64, IndexError>>;

    /// Delete any indexed files for `root_id` whose `rel_path` is absent from `present_rel_paths`.
    fn delete_files_not_in(
        &self,
        root_id: i64,
        present_rel_paths: &HashSet<String>,
    ) -> BoxFuture<'_, Result<u64, IndexError>>;

    /// Delete any indexed files belonging to orphaned `root_id` values not in `active_root_ids`.
    fn delete_roots_not_in(
        &self,
        active_root_ids: &HashSet<i64>,
    ) -> BoxFuture<'_, Result<u64, IndexError>>;

    /// Return the total number of rows in `spans`.
    fn count_spans(&self) -> BoxFuture<'_, Result<u64, IndexError>>;

    /// Query matching `spans` rows ordered by `(network, station, location, channel, start_ns, end_ns, quality, sample_rate)`.
    fn query_spans(&self, query: &SpanQuery) -> BoxFuture<'_, Result<Vec<SpanRecord>, IndexError>>;

    /// Query matching `sections` joined with `archive_files` for Wave F3 byte-range seeking.
    fn query_sections(
        &self,
        query: &SpanQuery,
    ) -> BoxFuture<'_, Result<Vec<SectionWithFile>, IndexError>>;

    /// Run a non-blocking WAL checkpoint on SQLite (no-op on PostgreSQL/MySQL).
    fn checkpoint(&self) -> BoxFuture<'_, Result<(), IndexError>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeindex_roundtrip_and_binary_search_lookup() {
        let entries = vec![
            TimeIndexEntry {
                timestamp_ns: 1_000_000_000,
                byte_offset: 0,
            },
            TimeIndexEntry {
                timestamp_ns: 3_601_000_000_000,
                byte_offset: 65_536,
            },
            TimeIndexEntry {
                timestamp_ns: 7_201_000_000_000,
                byte_offset: 131_072,
            },
        ];
        let blob = encode_timeindex(&entries);
        assert_eq!(blob.len(), 48);
        assert_eq!(decode_timeindex(&blob), entries);

        assert_eq!(lookup_timeindex_offset(&blob, 500_000_000), None);
        assert_eq!(lookup_timeindex_offset(&blob, 1_000_000_000), Some(0));
        assert_eq!(
            lookup_timeindex_offset(&blob, 5_000_000_000_000),
            Some(65_536)
        );
        assert_eq!(
            lookup_timeindex_offset(&blob, 9_000_000_000_000),
            Some(131_072)
        );
    }
}
