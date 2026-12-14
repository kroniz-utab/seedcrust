//! Pluggable SQL `AvailabilityIndexDriver` indexing miniSEED v2 & v3 archive trees across
//! SQLite WAL, PostgreSQL, and MySQL/MariaDB.

pub mod driver;
pub mod scanner;
pub mod span_cache;
pub mod sql;
pub mod watcher;

pub use driver::{
    AppendFileUpdate, ArchiveFileRecord, AvailabilityIndexDriver, BoxFuture, ExpectedRow,
    FileIndexState, IndexError, IndexWrite, NewArchiveFile, NewSection, NewSpan, SectionExtension,
    SectionRecord, SectionWithFile, SpanExtension, SpanQuery, SpanRecord, TimeIndexEntry,
    decode_timeindex, encode_timeindex, lookup_timeindex_offset,
};
pub use scanner::{
    ResolvedArchiveRoot, ScanReport, SingleFileOutcome, index_single_file,
    jitter_ns_for_sample_rate, reconcile_all_archives, reconcile_all_archives_with_shutdown,
    reconcile_archive_root, reconcile_archive_root_with_shutdown, sample_rates_equal,
};
pub use span_cache::{
    AvailabilitySpanCache, SpanSnapshot, query_spans_cached, span_cache_allowed_for_backend,
};
pub use sql::{DatabaseTarget, SqlAvailabilityIndexDriver};
pub use watcher::spawn_availability_indexer;
