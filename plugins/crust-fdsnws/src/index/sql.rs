use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use sqlx::error::ErrorKind;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{
    Acquire, MySqlConnection, MySqlPool, PgConnection, PgPool, Row, SqliteConnection, SqlitePool,
};

use crate::config::IndexConfig;
use crate::index::driver::{
    AppendFileUpdate, ArchiveFileRecord, AvailabilityIndexDriver, BoxFuture, ExpectedRow,
    FileIndexState, IndexError, IndexWrite, NewArchiveFile, NewSection, SectionRecord,
    SectionWithFile, SpanQuery, SpanRecord, batch_result,
};

/// Parsed SQL backend dialect extracted from `[index].database_url`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseTarget {
    SqliteMemory,
    SqliteFile(PathBuf),
    Postgres(String),
    Mysql(String),
}

impl DatabaseTarget {
    /// Parse `[index].database_url`, resolving relative SQLite paths against `base_dir` when given.
    pub fn parse(raw_url: &str, base_dir: Option<&Path>) -> Result<Self, IndexError> {
        let trimmed = raw_url.trim();
        if trimmed.is_empty() {
            return Err(IndexError::UnsupportedDatabaseUrl(raw_url.to_string()));
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower == "sqlite::memory:"
            || lower == "sqlite://:memory:"
            || lower == "sqlite:///:memory:"
        {
            return Ok(Self::SqliteMemory);
        }
        if let Some(rest) = strip_prefix_ci(trimmed, "sqlite://") {
            let path_part = rest.split_once('?').map_or(rest, |(p, _)| p);
            if path_part.is_empty() {
                return Err(IndexError::UnsupportedDatabaseUrl(raw_url.to_string()));
            }
            if path_part == ":memory:" {
                return Ok(Self::SqliteMemory);
            }
            let raw_path = PathBuf::from(path_part);
            let resolved = if raw_path.is_absolute() {
                raw_path
            } else if let Some(base) = base_dir {
                base.join(raw_path)
            } else {
                raw_path
            };
            return Ok(Self::SqliteFile(resolved));
        }
        if let Some(rest) = strip_prefix_ci(trimmed, "sqlite:") {
            let path_part = rest.split_once('?').map_or(rest, |(p, _)| p);
            if path_part == ":memory:" {
                return Ok(Self::SqliteMemory);
            }
            if path_part.is_empty() {
                return Err(IndexError::UnsupportedDatabaseUrl(raw_url.to_string()));
            }
            let raw_path = PathBuf::from(path_part);
            let resolved = if raw_path.is_absolute() {
                raw_path
            } else if let Some(base) = base_dir {
                base.join(raw_path)
            } else {
                raw_path
            };
            return Ok(Self::SqliteFile(resolved));
        }
        if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
            return Ok(Self::Postgres(trimmed.to_string()));
        }
        if lower.starts_with("mysql://") {
            return Ok(Self::Mysql(trimmed.to_string()));
        }
        if let Some(rest) = strip_prefix_ci(trimmed, "mariadb://") {
            return Ok(Self::Mysql(format!("mysql://{rest}")));
        }

        Err(IndexError::UnsupportedDatabaseUrl(raw_url.to_string()))
    }
}

fn strip_prefix_ci<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    if input.len() < prefix.len() {
        return None;
    }
    let (head, tail) = input.split_at(prefix.len());
    if head.eq_ignore_ascii_case(prefix) {
        Some(tail)
    } else {
        None
    }
}

enum SqlBackend {
    Sqlite {
        writer: SqlitePool,
        reader: SqlitePool,
        is_memory: bool,
    },
    Postgres(PgPool),
    Mysql(MySqlPool),
}

/// Pluggable SQL [`AvailabilityIndexDriver`] backed by pure-Rust `sqlx` across SQLite WAL,
/// PostgreSQL, and MySQL.
pub struct SqlAvailabilityIndexDriver {
    backend: SqlBackend,
}

impl fmt::Debug for SqlAvailabilityIndexDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlAvailabilityIndexDriver")
            .field("backend", &self.backend_name())
            .finish()
    }
}

impl SqlAvailabilityIndexDriver {
    /// Open and initialize a [`SqlAvailabilityIndexDriver`] from [`IndexConfig`].
    ///
    /// Automatically creates parent directories for file-based SQLite databases, enables
    /// SQLite WAL (`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL`), and ensures the
    /// normalized 3-table schema exists.
    pub async fn connect(cfg: &IndexConfig, base_dir: Option<&Path>) -> Result<Self, IndexError> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let target = DatabaseTarget::parse(&cfg.database_url, base_dir)?;
        let read_pool_size = cfg.read_pool_size.max(1);

        let driver = match target {
            DatabaseTarget::SqliteMemory => {
                let opts = SqliteConnectOptions::from_str("sqlite::memory:")?
                    .foreign_keys(true)
                    .busy_timeout(Duration::from_millis(5000))
                    .pragma("case_sensitive_like", "ON")
                    .pragma("temp_store", "MEMORY");
                let pool = SqlitePoolOptions::new()
                    .max_connections(1)
                    .connect_with(opts)
                    .await?;
                Self {
                    backend: SqlBackend::Sqlite {
                        writer: pool.clone(),
                        reader: pool,
                        is_memory: true,
                    },
                }
            }
            DatabaseTarget::SqliteFile(path) => {
                let checkpoint_pages = cfg
                    .sqlite_wal_autocheckpoint()
                    .ok_or(IndexError::InvalidWalAutocheckpoint)?;
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    fs::create_dir_all(parent)?;
                }
                let writer_opts = SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
                    .foreign_keys(true)
                    .busy_timeout(Duration::from_millis(5000))
                    .pragma("case_sensitive_like", "ON")
                    .pragma("temp_store", "MEMORY")
                    .pragma("cache_size", "-64000")
                    .pragma("wal_autocheckpoint", checkpoint_pages.to_string());
                let writer = SqlitePoolOptions::new()
                    .max_connections(1)
                    .connect_with(writer_opts)
                    .await?;

                // Initialize schema on writer first so the DB file and WAL are ready before
                // opening the concurrent read-only pool.
                ensure_sqlite_schema(&writer).await?;

                let reader_opts = SqliteConnectOptions::new()
                    .filename(&path)
                    .read_only(true)
                    .foreign_keys(true)
                    .busy_timeout(Duration::from_millis(5000))
                    .pragma("case_sensitive_like", "ON")
                    .pragma("temp_store", "MEMORY")
                    .pragma("cache_size", "-64000");
                let reader = SqlitePoolOptions::new()
                    .max_connections(read_pool_size)
                    .connect_with(reader_opts)
                    .await?;

                return Ok(Self {
                    backend: SqlBackend::Sqlite {
                        writer,
                        reader,
                        is_memory: false,
                    },
                });
            }
            DatabaseTarget::Postgres(url) => {
                let opts = PgConnectOptions::from_str(&url)?;
                let pool = PgPoolOptions::new()
                    .max_connections(read_pool_size.max(2))
                    .connect_with(opts)
                    .await?;
                Self {
                    backend: SqlBackend::Postgres(pool),
                }
            }
            DatabaseTarget::Mysql(url) => {
                let opts = MySqlConnectOptions::from_str(&url)?;
                let pool = MySqlPoolOptions::new()
                    .max_connections(read_pool_size.max(2))
                    .connect_with(opts)
                    .await?;
                Self {
                    backend: SqlBackend::Mysql(pool),
                }
            }
        };

        driver.ensure_schema().await?;
        Ok(driver)
    }

    /// Convenience constructor for an in-memory SQLite availability index (ideal for tests).
    pub async fn connect_in_memory() -> Result<Self, IndexError> {
        let cfg = IndexConfig {
            database_url: "sqlite::memory:".to_string(),
            ..IndexConfig::default()
        };
        Self::connect(&cfg, None).await
    }

    /// Query the active SQLite `journal_mode` pragma (returns `None` for non-SQLite backends).
    pub async fn sqlite_journal_mode(&self) -> Result<Option<String>, IndexError> {
        match &self.backend {
            SqlBackend::Sqlite { writer, .. } => {
                let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
                    .fetch_one(writer)
                    .await?;
                Ok(Some(mode))
            }
            _ => Ok(None),
        }
    }
}

impl AvailabilityIndexDriver for SqlAvailabilityIndexDriver {
    fn backend_name(&self) -> &'static str {
        match &self.backend {
            SqlBackend::Sqlite { .. } => "sqlite",
            SqlBackend::Postgres(_) => "postgres",
            SqlBackend::Mysql(_) => "mysql",
        }
    }

    fn ensure_schema(&self) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { writer, .. } => ensure_sqlite_schema(writer).await,
                SqlBackend::Postgres(pool) => ensure_postgres_schema(pool).await,
                SqlBackend::Mysql(pool) => ensure_mysql_schema(pool).await,
            }
        })
    }

    fn list_files_for_root(
        &self,
        root_id: i64,
    ) -> BoxFuture<'_, Result<Vec<ArchiveFileRecord>, IndexError>> {
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { reader, .. } => sqlite_list_files(reader, root_id).await,
                SqlBackend::Postgres(pool) => pg_list_files(pool, root_id).await,
                SqlBackend::Mysql(pool) => mysql_list_files(pool, root_id).await,
            }
        })
    }

    fn get_file_state(
        &self,
        root_id: i64,
        rel_path: &str,
    ) -> BoxFuture<'_, Result<Option<FileIndexState>, IndexError>> {
        let rel_path = rel_path.to_string();
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { reader, .. } => {
                    sqlite_get_file_state(reader, root_id, &rel_path).await
                }
                SqlBackend::Postgres(pool) => pg_get_file_state(pool, root_id, &rel_path).await,
                SqlBackend::Mysql(pool) => mysql_get_file_state(pool, root_id, &rel_path).await,
            }
        })
    }

    fn replace_file_index(
        &self,
        file: NewArchiveFile,
        sections: Vec<NewSection>,
    ) -> BoxFuture<'_, Result<i64, IndexError>> {
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { writer, .. } => {
                    sqlite_replace_file_index(writer, &file, &sections).await
                }
                SqlBackend::Postgres(pool) => pg_replace_file_index(pool, &file, &sections).await,
                SqlBackend::Mysql(pool) => mysql_replace_file_index(pool, &file, &sections).await,
            }
        })
    }

    fn append_file_index(&self, update: AppendFileUpdate) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { writer, .. } => {
                    sqlite_append_file_index(writer, &update).await
                }
                SqlBackend::Postgres(pool) => pg_append_file_index(pool, &update).await,
                SqlBackend::Mysql(pool) => mysql_append_file_index(pool, &update).await,
            }
        })
    }

    fn apply_batch(&self, writes: Vec<IndexWrite>) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { writer, .. } => sqlite_apply_batch(writer, &writes).await,
                SqlBackend::Postgres(pool) => pg_apply_batch(pool, &writes).await,
                SqlBackend::Mysql(pool) => mysql_apply_batch(pool, &writes).await,
            }
        })
    }

    fn delete_file(&self, file_id: i64) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { writer, .. } => {
                    sqlx::query("DELETE FROM archive_files WHERE file_id = ?")
                        .bind(file_id)
                        .execute(writer)
                        .await?;
                    Ok(())
                }
                SqlBackend::Postgres(pool) => {
                    sqlx::query("DELETE FROM archive_files WHERE file_id = $1")
                        .bind(file_id)
                        .execute(pool)
                        .await?;
                    Ok(())
                }
                SqlBackend::Mysql(pool) => {
                    sqlx::query("DELETE FROM archive_files WHERE file_id = ?")
                        .bind(file_id)
                        .execute(pool)
                        .await?;
                    Ok(())
                }
            }
        })
    }

    fn delete_files_under(
        &self,
        root_id: i64,
        rel_dir: &str,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        // In byte order every path below `dir` lies in ["dir/", "dir0"), since '0' follows '/'.
        // Unlike LIKE, a range needs no wildcard escaping; each backend must compare bytes.
        let from = format!("{rel_dir}/");
        let to = format!("{rel_dir}0");
        Box::pin(async move {
            let deleted = match &self.backend {
                SqlBackend::Sqlite { writer, .. } => sqlx::query(
                    "DELETE FROM archive_files
                     WHERE root_id = ? AND rel_path >= ? AND rel_path < ?",
                )
                .bind(root_id)
                .bind(from)
                .bind(to)
                .execute(writer)
                .await?
                .rows_affected(),
                SqlBackend::Postgres(pool) => sqlx::query(
                    "DELETE FROM archive_files
                     WHERE root_id = $1
                       AND rel_path COLLATE \"C\" >= $2 AND rel_path COLLATE \"C\" < $3",
                )
                .bind(root_id)
                .bind(from)
                .bind(to)
                .execute(pool)
                .await?
                .rows_affected(),
                // The BINARY casts keep the comparison byte-exact but hide the column from the
                // (root_id, rel_path) index; the collation-insensitive LIKE prefilter is a
                // superset of the range and restores the index range scan.
                SqlBackend::Mysql(pool) => sqlx::query(
                    "DELETE FROM archive_files
                     WHERE root_id = ?
                       AND rel_path LIKE ? ESCAPE '|'
                       AND CAST(rel_path AS BINARY) >= CAST(? AS BINARY)
                       AND CAST(rel_path AS BINARY) < CAST(? AS BINARY)",
                )
                .bind(root_id)
                .bind(like_prefix(&from))
                .bind(from)
                .bind(to)
                .execute(pool)
                .await?
                .rows_affected(),
            };
            Ok(deleted)
        })
    }

    fn delete_files_not_in(
        &self,
        root_id: i64,
        present_rel_paths: &HashSet<String>,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        let present = present_rel_paths.clone();
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { writer, .. } => {
                    sqlite_delete_files_not_in(writer, root_id, &present).await
                }
                SqlBackend::Postgres(pool) => pg_delete_files_not_in(pool, root_id, &present).await,
                SqlBackend::Mysql(pool) => mysql_delete_files_not_in(pool, root_id, &present).await,
            }
        })
    }

    fn delete_roots_not_in(
        &self,
        active_root_ids: &HashSet<i64>,
    ) -> BoxFuture<'_, Result<u64, IndexError>> {
        let active = active_root_ids.clone();
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { writer, .. } => {
                    sqlite_delete_roots_not_in(writer, &active).await
                }
                SqlBackend::Postgres(pool) => pg_delete_roots_not_in(pool, &active).await,
                SqlBackend::Mysql(pool) => mysql_delete_roots_not_in(pool, &active).await,
            }
        })
    }

    fn count_spans(&self) -> BoxFuture<'_, Result<u64, IndexError>> {
        Box::pin(async move {
            let count: i64 = match &self.backend {
                SqlBackend::Sqlite { reader, .. } => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM spans")
                        .fetch_one(reader)
                        .await?
                }
                SqlBackend::Postgres(pool) => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM spans")
                        .fetch_one(pool)
                        .await?
                }
                SqlBackend::Mysql(pool) => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM spans")
                        .fetch_one(pool)
                        .await?
                }
            };
            Ok(u64::try_from(count).unwrap_or(0))
        })
    }

    fn query_spans(&self, query: &SpanQuery) -> BoxFuture<'_, Result<Vec<SpanRecord>, IndexError>> {
        let query = query.clone();
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { reader, .. } => sqlite_query_spans(reader, &query).await,
                SqlBackend::Postgres(pool) => pg_query_spans(pool, &query).await,
                SqlBackend::Mysql(pool) => mysql_query_spans(pool, &query).await,
            }
        })
    }

    fn query_sections(
        &self,
        query: &SpanQuery,
    ) -> BoxFuture<'_, Result<Vec<SectionWithFile>, IndexError>> {
        let query = query.clone();
        Box::pin(async move {
            match &self.backend {
                SqlBackend::Sqlite { reader, .. } => sqlite_query_sections(reader, &query).await,
                SqlBackend::Postgres(pool) => pg_query_sections(pool, &query).await,
                SqlBackend::Mysql(pool) => mysql_query_sections(pool, &query).await,
            }
        })
    }

    fn checkpoint(&self) -> BoxFuture<'_, Result<(), IndexError>> {
        Box::pin(async move {
            if let SqlBackend::Sqlite {
                writer,
                is_memory: false,
                ..
            } = &self.backend
            {
                let _ = sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
                    .execute(writer)
                    .await?;
            }
            Ok(())
        })
    }
}

const DELETE_CHUNK_SIZE: usize = 500;

/// `pool.begin()` that survives its caller being dropped. sqlx installs the rollback guard only
/// once the server acknowledged `BEGIN`; a drop in between would return a connection with an open
/// transaction to the pool. The detached task owns a pool handle and finishes the `BEGIN`; if
/// nobody is waiting any more it drops the transaction, which rolls it back. Only the `BEGIN` is
/// detached. The caller owns the transaction and its rollback guard; a COMMIT already sent
/// to the server can still complete after the caller stops waiting.
async fn begin_cancel_safe<DB: sqlx::Database>(
    pool: &sqlx::Pool<DB>,
) -> Result<sqlx::Transaction<'static, DB>, IndexError> {
    let pool = pool.clone();
    tokio::spawn(async move { pool.begin().await })
        .await
        .map_err(|err| IndexError::Io(std::io::Error::other(err)))?
        .map_err(IndexError::from)
}

fn build_qmark_placeholders(count: usize) -> String {
    let mut out = String::with_capacity(count.saturating_mul(3));
    for i in 0..count {
        if i > 0 {
            out.push_str(", ");
        }
        out.push('?');
    }
    out
}

async fn sqlite_delete_files_not_in(
    pool: &SqlitePool,
    root_id: i64,
    present: &HashSet<String>,
) -> Result<u64, IndexError> {
    let mut tx = pool.begin().await?;
    if present.is_empty() {
        // An empty set means every indexed file of the root: delete them without listing rows.
        let res = sqlx::query("DELETE FROM archive_files WHERE root_id = ?")
            .bind(root_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(res.rows_affected());
    }
    let rows = sqlx::query("SELECT file_id, rel_path FROM archive_files WHERE root_id = ?")
        .bind(root_id)
        .fetch_all(&mut *tx)
        .await?;

    let mut stale_ids = Vec::new();
    for row in rows {
        let file_id: i64 = row.try_get("file_id")?;
        let rel_path: String = row.try_get("rel_path")?;
        if !present.contains(&rel_path) {
            stale_ids.push(file_id);
        }
    }

    let mut deleted = 0u64;
    for chunk in stale_ids.chunks(DELETE_CHUNK_SIZE) {
        let placeholders = build_qmark_placeholders(chunk.len());
        let sql = format!("DELETE FROM archive_files WHERE file_id IN ({placeholders})");
        let mut q = sqlx::query(&sql);
        for &id in chunk {
            q = q.bind(id);
        }
        deleted += q.execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(deleted)
}

async fn sqlite_delete_roots_not_in(
    pool: &SqlitePool,
    active_root_ids: &HashSet<i64>,
) -> Result<u64, IndexError> {
    let mut tx = pool.begin().await?;
    if active_root_ids.is_empty() {
        let res = sqlx::query("DELETE FROM archive_files")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(res.rows_affected());
    }

    let rows = sqlx::query("SELECT DISTINCT root_id FROM archive_files")
        .fetch_all(&mut *tx)
        .await?;
    let mut stale_roots = Vec::new();
    for row in rows {
        let root_id: i64 = row.try_get("root_id")?;
        if !active_root_ids.contains(&root_id) {
            stale_roots.push(root_id);
        }
    }

    let mut deleted = 0u64;
    for chunk in stale_roots.chunks(DELETE_CHUNK_SIZE) {
        let placeholders = build_qmark_placeholders(chunk.len());
        let sql = format!("DELETE FROM archive_files WHERE root_id IN ({placeholders})");
        let mut q = sqlx::query(&sql);
        for &id in chunk {
            q = q.bind(id);
        }
        deleted += q.execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(deleted)
}

async fn pg_delete_files_not_in(
    pool: &PgPool,
    root_id: i64,
    present: &HashSet<String>,
) -> Result<u64, IndexError> {
    // Only the empty-set root purge is dropped when its root returns (`delete_root_rows`).
    let mut tx = if present.is_empty() {
        begin_cancel_safe(pool).await?
    } else {
        pool.begin().await?
    };
    if present.is_empty() {
        // An empty set means every indexed file of the root: delete them without listing rows.
        let res = sqlx::query("DELETE FROM archive_files WHERE root_id = $1")
            .bind(root_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(res.rows_affected());
    }
    let rows = sqlx::query("SELECT file_id, rel_path FROM archive_files WHERE root_id = $1")
        .bind(root_id)
        .fetch_all(&mut *tx)
        .await?;

    let mut stale_ids = Vec::new();
    for row in rows {
        let file_id: i64 = row.try_get("file_id")?;
        let rel_path: String = row.try_get("rel_path")?;
        if !present.contains(&rel_path) {
            stale_ids.push(file_id);
        }
    }

    let mut deleted = 0u64;
    for chunk in stale_ids.chunks(DELETE_CHUNK_SIZE) {
        let res = sqlx::query("DELETE FROM archive_files WHERE file_id = ANY($1)")
            .bind(chunk)
            .execute(&mut *tx)
            .await?;
        deleted += res.rows_affected();
    }

    tx.commit().await?;
    Ok(deleted)
}

async fn pg_delete_roots_not_in(
    pool: &PgPool,
    active_root_ids: &HashSet<i64>,
) -> Result<u64, IndexError> {
    let mut tx = pool.begin().await?;
    if active_root_ids.is_empty() {
        let res = sqlx::query("DELETE FROM archive_files")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(res.rows_affected());
    }

    let rows = sqlx::query("SELECT DISTINCT root_id FROM archive_files")
        .fetch_all(&mut *tx)
        .await?;
    let mut stale_roots = Vec::new();
    for row in rows {
        let root_id: i64 = row.try_get("root_id")?;
        if !active_root_ids.contains(&root_id) {
            stale_roots.push(root_id);
        }
    }

    let mut deleted = 0u64;
    for chunk in stale_roots.chunks(DELETE_CHUNK_SIZE) {
        let res = sqlx::query("DELETE FROM archive_files WHERE root_id = ANY($1)")
            .bind(chunk)
            .execute(&mut *tx)
            .await?;
        deleted += res.rows_affected();
    }

    tx.commit().await?;
    Ok(deleted)
}

async fn mysql_delete_files_not_in(
    pool: &MySqlPool,
    root_id: i64,
    present: &HashSet<String>,
) -> Result<u64, IndexError> {
    // Only the empty-set root purge is dropped when its root returns (`delete_root_rows`).
    let mut tx = if present.is_empty() {
        begin_cancel_safe(pool).await?
    } else {
        pool.begin().await?
    };
    if present.is_empty() {
        // An empty set means every indexed file of the root: delete them without listing rows.
        // Use MySQL's text protocol: cancellation during statement preparation can leave
        // the connection unusable in sqlx 0.8. root_id is already an i64.
        let sql = format!("DELETE FROM archive_files WHERE root_id = {root_id}");
        let res = sqlx::Executor::execute(&mut *tx, sql.as_str()).await?;
        tx.commit().await?;
        return Ok(res.rows_affected());
    }
    let rows = sqlx::query("SELECT file_id, rel_path FROM archive_files WHERE root_id = ?")
        .bind(root_id)
        .fetch_all(&mut *tx)
        .await?;

    let mut stale_ids = Vec::new();
    for row in rows {
        let file_id: i64 = row.try_get("file_id")?;
        let rel_path: String = row.try_get("rel_path")?;
        if !present.contains(&rel_path) {
            stale_ids.push(file_id);
        }
    }

    let mut deleted = 0u64;
    for chunk in stale_ids.chunks(DELETE_CHUNK_SIZE) {
        let placeholders = build_qmark_placeholders(chunk.len());
        let sql = format!("DELETE FROM archive_files WHERE file_id IN ({placeholders})");
        let mut q = sqlx::query(&sql);
        for &id in chunk {
            q = q.bind(id);
        }
        deleted += q.execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(deleted)
}

async fn mysql_delete_roots_not_in(
    pool: &MySqlPool,
    active_root_ids: &HashSet<i64>,
) -> Result<u64, IndexError> {
    let mut tx = pool.begin().await?;
    if active_root_ids.is_empty() {
        let res = sqlx::query("DELETE FROM archive_files")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(res.rows_affected());
    }

    let rows = sqlx::query("SELECT DISTINCT root_id FROM archive_files")
        .fetch_all(&mut *tx)
        .await?;
    let mut stale_roots = Vec::new();
    for row in rows {
        let root_id: i64 = row.try_get("root_id")?;
        if !active_root_ids.contains(&root_id) {
            stale_roots.push(root_id);
        }
    }

    let mut deleted = 0u64;
    for chunk in stale_roots.chunks(DELETE_CHUNK_SIZE) {
        let placeholders = build_qmark_placeholders(chunk.len());
        let sql = format!("DELETE FROM archive_files WHERE root_id IN ({placeholders})");
        let mut q = sqlx::query(&sql);
        for &id in chunk {
            q = q.bind(id);
        }
        deleted += q.execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(deleted)
}

// ---------------------------------------------------------------------------
// Schema DDL per SQL dialect
// ---------------------------------------------------------------------------

async fn ensure_sqlite_schema(pool: &SqlitePool) -> Result<(), IndexError> {
    const STATEMENTS: &[&str] = &[
        "CREATE TABLE IF NOT EXISTS archive_files (
            file_id    INTEGER PRIMARY KEY AUTOINCREMENT,
            root_id    INTEGER NOT NULL,
            rel_path   TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            mtime_ns   INTEGER NOT NULL,
            inode      INTEGER NOT NULL,
            scanned_ns INTEGER NOT NULL,
            UNIQUE(root_id, rel_path)
        )",
        "CREATE TABLE IF NOT EXISTS sections (
            section_id     INTEGER PRIMARY KEY AUTOINCREMENT,
            file_id        INTEGER NOT NULL REFERENCES archive_files(file_id) ON DELETE CASCADE,
            network        TEXT NOT NULL,
            station        TEXT NOT NULL,
            location       TEXT NOT NULL,
            channel        TEXT NOT NULL,
            quality        TEXT NOT NULL,
            sample_rate    REAL NOT NULL,
            format_version INTEGER NOT NULL,
            start_ns       INTEGER NOT NULL,
            end_ns         INTEGER NOT NULL,
            byte_offset    INTEGER NOT NULL,
            byte_len       INTEGER NOT NULL,
            timeindex_blob BLOB,
            updated_ns     INTEGER NOT NULL
        )",
        "CREATE TABLE IF NOT EXISTS spans (
            span_id     INTEGER PRIMARY KEY AUTOINCREMENT,
            section_id  INTEGER NOT NULL REFERENCES sections(section_id) ON DELETE CASCADE,
            network     TEXT NOT NULL,
            station     TEXT NOT NULL,
            location    TEXT NOT NULL,
            channel     TEXT NOT NULL,
            quality     TEXT NOT NULL,
            sample_rate REAL NOT NULL,
            start_ns    INTEGER NOT NULL,
            end_ns      INTEGER NOT NULL,
            updated_ns  INTEGER NOT NULL
        )",
        "CREATE INDEX IF NOT EXISTS idx_sections_nslc_time
            ON sections(network, station, location, channel, start_ns, end_ns)",
        "CREATE INDEX IF NOT EXISTS idx_sections_file
            ON sections(file_id)",
        "CREATE INDEX IF NOT EXISTS idx_spans_nslc_time
            ON spans(network, station, location, channel, start_ns, end_ns)",
        "CREATE INDEX IF NOT EXISTS idx_spans_section
            ON spans(section_id)",
        // Older releases created this index; no query uses it (#135).
        "DROP INDEX IF EXISTS idx_spans_updated",
    ];

    for stmt in STATEMENTS {
        sqlx::query(stmt).execute(pool).await?;
    }
    Ok(())
}

async fn ensure_postgres_schema(pool: &PgPool) -> Result<(), IndexError> {
    const STATEMENTS: &[&str] = &[
        "CREATE TABLE IF NOT EXISTS archive_files (
            file_id    BIGSERIAL PRIMARY KEY,
            root_id    BIGINT NOT NULL,
            rel_path   TEXT NOT NULL,
            size_bytes BIGINT NOT NULL,
            mtime_ns   BIGINT NOT NULL,
            inode      BIGINT NOT NULL,
            scanned_ns BIGINT NOT NULL,
            UNIQUE(root_id, rel_path)
        )",
        "CREATE TABLE IF NOT EXISTS sections (
            section_id     BIGSERIAL PRIMARY KEY,
            file_id        BIGINT NOT NULL REFERENCES archive_files(file_id) ON DELETE CASCADE,
            network        TEXT NOT NULL,
            station        TEXT NOT NULL,
            location       TEXT NOT NULL,
            channel        TEXT NOT NULL,
            quality        TEXT NOT NULL,
            sample_rate    DOUBLE PRECISION NOT NULL,
            format_version INTEGER NOT NULL,
            start_ns       BIGINT NOT NULL,
            end_ns         BIGINT NOT NULL,
            byte_offset    BIGINT NOT NULL,
            byte_len       BIGINT NOT NULL,
            timeindex_blob BYTEA,
            updated_ns     BIGINT NOT NULL
        )",
        "CREATE TABLE IF NOT EXISTS spans (
            span_id     BIGSERIAL PRIMARY KEY,
            section_id  BIGINT NOT NULL REFERENCES sections(section_id) ON DELETE CASCADE,
            network     TEXT NOT NULL,
            station     TEXT NOT NULL,
            location    TEXT NOT NULL,
            channel     TEXT NOT NULL,
            quality     TEXT NOT NULL,
            sample_rate DOUBLE PRECISION NOT NULL,
            start_ns    BIGINT NOT NULL,
            end_ns      BIGINT NOT NULL,
            updated_ns  BIGINT NOT NULL
        )",
        "CREATE INDEX IF NOT EXISTS idx_sections_nslc_time
            ON sections(network, station, location, channel, start_ns, end_ns)",
        "CREATE INDEX IF NOT EXISTS idx_sections_file
            ON sections(file_id)",
        "CREATE INDEX IF NOT EXISTS idx_spans_nslc_time
            ON spans(network, station, location, channel, start_ns, end_ns)",
        "CREATE INDEX IF NOT EXISTS idx_spans_section
            ON spans(section_id)",
        // Older releases created this index; no query uses it (#135).
        "DROP INDEX IF EXISTS idx_spans_updated",
    ];

    for stmt in STATEMENTS {
        sqlx::query(stmt).execute(pool).await?;
    }
    Ok(())
}

/// `prefix%` as a LIKE pattern with `|`, `%` and `_` taken literally, for `LIKE ? ESCAPE '|'`.
/// A backslash is not the escape char: its meaning depends on `NO_BACKSLASH_ESCAPES`.
fn like_prefix(prefix: &str) -> String {
    let mut pattern = String::with_capacity(prefix.len() + 1);
    for c in prefix.chars() {
        if matches!(c, '|' | '%' | '_') {
            pattern.push('|');
        }
        pattern.push(c);
    }
    pattern.push('%');
    pattern
}

async fn ensure_mysql_schema(pool: &MySqlPool) -> Result<(), IndexError> {
    const TABLE_STATEMENTS: &[&str] = &[
        "CREATE TABLE IF NOT EXISTS archive_files (
            file_id    BIGINT AUTO_INCREMENT PRIMARY KEY,
            root_id    BIGINT NOT NULL,
            rel_path   VARCHAR(512) NOT NULL,
            size_bytes BIGINT NOT NULL,
            mtime_ns   BIGINT NOT NULL,
            inode      BIGINT NOT NULL,
            scanned_ns BIGINT NOT NULL,
            UNIQUE KEY uq_archive_files_root_path (root_id, rel_path)
        ) ENGINE=InnoDB",
        "CREATE TABLE IF NOT EXISTS sections (
            section_id     BIGINT AUTO_INCREMENT PRIMARY KEY,
            file_id        BIGINT NOT NULL,
            network        VARCHAR(16) NOT NULL,
            station        VARCHAR(32) NOT NULL,
            location       VARCHAR(16) NOT NULL,
            channel        VARCHAR(32) NOT NULL,
            quality        VARCHAR(4) NOT NULL,
            sample_rate    DOUBLE NOT NULL,
            format_version INT NOT NULL,
            start_ns       BIGINT NOT NULL,
            end_ns         BIGINT NOT NULL,
            byte_offset    BIGINT NOT NULL,
            byte_len       BIGINT NOT NULL,
            timeindex_blob LONGBLOB,
            updated_ns     BIGINT NOT NULL,
            KEY idx_sections_nslc_time (network, station, location, channel, start_ns, end_ns),
            KEY idx_sections_file (file_id),
            CONSTRAINT fk_sections_file FOREIGN KEY (file_id) REFERENCES archive_files(file_id) ON DELETE CASCADE
        ) ENGINE=InnoDB",
        "CREATE TABLE IF NOT EXISTS spans (
            span_id     BIGINT AUTO_INCREMENT PRIMARY KEY,
            section_id  BIGINT NOT NULL,
            network     VARCHAR(16) NOT NULL,
            station     VARCHAR(32) NOT NULL,
            location    VARCHAR(16) NOT NULL,
            channel     VARCHAR(32) NOT NULL,
            quality     VARCHAR(4) NOT NULL,
            sample_rate DOUBLE NOT NULL,
            start_ns    BIGINT NOT NULL,
            end_ns      BIGINT NOT NULL,
            updated_ns  BIGINT NOT NULL,
            KEY idx_spans_nslc_time (network, station, location, channel, start_ns, end_ns),
            KEY idx_spans_section (section_id),
            CONSTRAINT fk_spans_section FOREIGN KEY (section_id) REFERENCES sections(section_id) ON DELETE CASCADE
        ) ENGINE=InnoDB",
    ];

    for stmt in TABLE_STATEMENTS {
        sqlx::query(stmt).execute(pool).await?;
    }

    // Older releases created this index; no query uses it (#135). MySQL has no
    // `DROP INDEX IF EXISTS`, so error 1091 (no such index) means there is nothing to do.
    const ER_CANT_DROP_FIELD_OR_KEY: u16 = 1091;
    match sqlx::query("ALTER TABLE spans DROP INDEX idx_spans_updated")
        .execute(pool)
        .await
    {
        Err(sqlx::Error::Database(e))
            if e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .is_some_and(|e| e.number() == ER_CANT_DROP_FIELD_OR_KEY) => {}
        res => {
            res?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// SQLite operations
// ---------------------------------------------------------------------------

async fn sqlite_list_files(
    pool: &SqlitePool,
    root_id: i64,
) -> Result<Vec<ArchiveFileRecord>, IndexError> {
    let rows = sqlx::query(
        "SELECT file_id, root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns
         FROM archive_files
         WHERE root_id = ?
         ORDER BY rel_path",
    )
    .bind(root_id)
    .fetch_all(pool)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(ArchiveFileRecord {
            file_id: row.try_get("file_id")?,
            root_id: row.try_get("root_id")?,
            rel_path: row.try_get("rel_path")?,
            size_bytes: row.try_get("size_bytes")?,
            mtime_ns: row.try_get("mtime_ns")?,
            inode: row.try_get("inode")?,
            scanned_ns: row.try_get("scanned_ns")?,
        });
    }
    Ok(out)
}

async fn sqlite_get_file_state(
    pool: &SqlitePool,
    root_id: i64,
    rel_path: &str,
) -> Result<Option<FileIndexState>, IndexError> {
    let Some(file_row) = sqlx::query(
        "SELECT file_id, root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns
         FROM archive_files
         WHERE root_id = ? AND rel_path = ?",
    )
    .bind(root_id)
    .bind(rel_path)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let file = ArchiveFileRecord {
        file_id: file_row.try_get("file_id")?,
        root_id: file_row.try_get("root_id")?,
        rel_path: file_row.try_get("rel_path")?,
        size_bytes: file_row.try_get("size_bytes")?,
        mtime_ns: file_row.try_get("mtime_ns")?,
        inode: file_row.try_get("inode")?,
        scanned_ns: file_row.try_get("scanned_ns")?,
    };

    let last_section = match sqlx::query(
        "SELECT section_id, file_id, network, station, location, channel, quality,
                sample_rate, format_version, start_ns, end_ns, byte_offset, byte_len,
                timeindex_blob, updated_ns
         FROM sections
         WHERE file_id = ?
         ORDER BY byte_offset DESC, section_id DESC
         LIMIT 1",
    )
    .bind(file.file_id)
    .fetch_optional(pool)
    .await?
    {
        Some(r) => Some(SectionRecord {
            section_id: r.try_get("section_id")?,
            file_id: r.try_get("file_id")?,
            network: r.try_get("network")?,
            station: r.try_get("station")?,
            location: r.try_get("location")?,
            channel: r.try_get("channel")?,
            quality: r.try_get("quality")?,
            sample_rate: r.try_get("sample_rate")?,
            format_version: r.try_get("format_version")?,
            start_ns: r.try_get("start_ns")?,
            end_ns: r.try_get("end_ns")?,
            byte_offset: r.try_get("byte_offset")?,
            byte_len: r.try_get("byte_len")?,
            timeindex_blob: r.try_get("timeindex_blob")?,
            updated_ns: r.try_get("updated_ns")?,
        }),
        None => None,
    };

    let last_span = if let Some(sec) = &last_section {
        match sqlx::query(
            "SELECT span_id, section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
             FROM spans
             WHERE section_id = ?
             ORDER BY span_id DESC
             LIMIT 1",
        )
        .bind(sec.section_id)
        .fetch_optional(pool)
        .await?
        {
            Some(r) => Some(SpanRecord {
                span_id: r.try_get("span_id")?,
                section_id: r.try_get("section_id")?,
                network: r.try_get("network")?,
                station: r.try_get("station")?,
                location: r.try_get("location")?,
                channel: r.try_get("channel")?,
                quality: r.try_get("quality")?,
                sample_rate: r.try_get("sample_rate")?,
                start_ns: r.try_get("start_ns")?,
                end_ns: r.try_get("end_ns")?,
                updated_ns: r.try_get("updated_ns")?,
            }),
            None => None,
        }
    } else {
        None
    };

    Ok(Some(FileIndexState {
        file,
        last_section,
        last_span,
    }))
}

/// One transaction for the whole batch: a page rewritten by many files reaches the WAL once.
async fn sqlite_apply_batch(pool: &SqlitePool, writes: &[IndexWrite]) -> Result<(), IndexError> {
    let batched = async {
        let mut tx = pool.begin().await?;
        let mut stale = Vec::new();
        for (position, write) in writes.iter().enumerate() {
            match sqlite_apply_write(&mut tx, write).await {
                Ok(()) => {}
                Err(err @ IndexError::StaleBase) => stale.push((position, err)),
                Err(err) => return Err(err),
            }
        }
        tx.commit().await?;
        Ok(stale)
    }
    .await;
    match batched {
        Ok(stale) => return batch_result(stale),
        // A lock or full database fails the whole chunk. Individual attempts would wait
        // out busy_timeout once per file.
        Err(IndexError::Sql(sqlx::Error::Database(e))) if !matches!(e.kind(), ErrorKind::Other) => {
        }
        Err(err) => return Err(err),
    }

    // The first transaction rolled back. Commit each valid write once, including the suffix.
    let mut failures = Vec::new();
    for (position, write) in writes.iter().enumerate() {
        let res = async {
            let mut tx = pool.begin().await?;
            sqlite_apply_write(&mut tx, write).await?;
            tx.commit().await?;
            Ok(())
        }
        .await;
        if let Err(err) = res {
            failures.push((position, err));
        }
    }
    batch_result(failures)
}

async fn sqlite_apply_write(
    conn: &mut SqliteConnection,
    write: &IndexWrite,
) -> Result<(), IndexError> {
    match write {
        IndexWrite::Replace(file, sections) => {
            sqlite_replace_file_index_in(conn, file, sections).await?;
        }
        IndexWrite::Append(update) => sqlite_append_file_index_in(conn, update).await?,
        IndexWrite::Delete(file_id) => {
            sqlx::query("DELETE FROM archive_files WHERE file_id = ?")
                .bind(file_id)
                .execute(conn)
                .await?;
        }
    }
    Ok(())
}

async fn sqlite_replace_file_index(
    pool: &SqlitePool,
    file: &NewArchiveFile,
    sections: &[NewSection],
) -> Result<i64, IndexError> {
    let mut tx = pool.begin().await?;
    let file_id = sqlite_replace_file_index_in(&mut tx, file, sections).await?;
    tx.commit().await?;
    Ok(file_id)
}

fn stale_on_conflict(err: sqlx::Error) -> IndexError {
    match &err {
        sqlx::Error::Database(e) if matches!(e.kind(), ErrorKind::UniqueViolation) => {
            IndexError::StaleBase
        }
        _ => err.into(),
    }
}

async fn sqlite_replace_file_index_in(
    conn: &mut SqliteConnection,
    file: &NewArchiveFile,
    sections: &[NewSection],
) -> Result<i64, IndexError> {
    // Writes before any read: nothing is mutated on a stale plan, and no read-then-upgrade race.
    match file.replaces {
        ExpectedRow::Any => {
            sqlx::query("DELETE FROM archive_files WHERE root_id = ? AND rel_path = ?")
                .bind(file.root_id)
                .bind(&file.rel_path)
                .execute(&mut *conn)
                .await?;
        }
        ExpectedRow::Base {
            file_id,
            size_bytes,
            mtime_ns,
            inode,
        } => {
            let deleted = sqlx::query(
                "DELETE FROM archive_files
                 WHERE file_id = ? AND size_bytes = ? AND mtime_ns = ? AND inode = ?
                   AND root_id = ? AND rel_path = ?",
            )
            .bind(file_id)
            .bind(size_bytes)
            .bind(mtime_ns)
            .bind(inode)
            .bind(file.root_id)
            .bind(&file.rel_path)
            .execute(&mut *conn)
            .await?;
            if deleted.rows_affected() == 0 {
                return Err(IndexError::StaleBase);
            }
        }
        // UNIQUE(root_id, rel_path) rejects the insert if a row appeared.
        ExpectedRow::Absent => {}
    }

    let file_res = sqlx::query(
        "INSERT INTO archive_files (root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns)
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(file.root_id)
    .bind(&file.rel_path)
    .bind(file.size_bytes)
    .bind(file.mtime_ns)
    .bind(file.inode)
    .bind(file.scanned_ns)
    .execute(&mut *conn)
    .await
    .map_err(stale_on_conflict)?;
    let file_id = file_res.last_insert_rowid();

    for sec in sections {
        let sec_res = sqlx::query(
            "INSERT INTO sections (
                file_id, network, station, location, channel, quality, sample_rate,
                format_version, start_ns, end_ns, byte_offset, byte_len, timeindex_blob, updated_ns
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(file_id)
        .bind(&sec.network)
        .bind(&sec.station)
        .bind(&sec.location)
        .bind(&sec.channel)
        .bind(&sec.quality)
        .bind(sec.sample_rate)
        .bind(sec.format_version)
        .bind(sec.start_ns)
        .bind(sec.end_ns)
        .bind(sec.byte_offset)
        .bind(sec.byte_len)
        .bind(&sec.timeindex_blob)
        .bind(sec.updated_ns)
        .execute(&mut *conn)
        .await?;
        let section_id = sec_res.last_insert_rowid();

        for span in &sec.spans {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    Ok(file_id)
}

async fn sqlite_append_file_index(
    pool: &SqlitePool,
    update: &AppendFileUpdate,
) -> Result<(), IndexError> {
    let mut tx = pool.begin().await?;
    sqlite_append_file_index_in(&mut tx, update).await?;
    tx.commit().await?;
    Ok(())
}

async fn sqlite_append_file_index_in(
    conn: &mut SqliteConnection,
    update: &AppendFileUpdate,
) -> Result<(), IndexError> {
    let updated = sqlx::query(
        "UPDATE archive_files
         SET size_bytes = ?, mtime_ns = ?, scanned_ns = ?
         WHERE file_id = ? AND size_bytes = ? AND mtime_ns = ? AND inode = ?",
    )
    .bind(update.size_bytes)
    .bind(update.mtime_ns)
    .bind(update.scanned_ns)
    .bind(update.file_id)
    .bind(update.previous_size_bytes)
    .bind(update.previous_mtime_ns)
    .bind(update.previous_inode)
    .execute(&mut *conn)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(IndexError::StaleBase);
    }

    if let Some(ext) = &update.extend_section {
        sqlx::query(
            "UPDATE sections
             SET start_ns = ?, end_ns = ?, byte_len = ?, timeindex_blob = ?, updated_ns = ?
             WHERE section_id = ?",
        )
        .bind(ext.start_ns)
        .bind(ext.end_ns)
        .bind(ext.byte_len)
        .bind(&ext.timeindex_blob)
        .bind(ext.updated_ns)
        .bind(ext.section_id)
        .execute(&mut *conn)
        .await?;

        if let Some(span_ext) = &update.extend_span {
            sqlx::query(
                "UPDATE spans
                 SET start_ns = ?, end_ns = ?, updated_ns = ?
                 WHERE span_id = ?",
            )
            .bind(span_ext.start_ns)
            .bind(span_ext.end_ns)
            .bind(span_ext.updated_ns)
            .bind(span_ext.span_id)
            .execute(&mut *conn)
            .await?;
        }

        for span in &update.extra_spans_for_last_section {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(ext.section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    for sec in &update.new_sections {
        let sec_res = sqlx::query(
            "INSERT INTO sections (
                file_id, network, station, location, channel, quality, sample_rate,
                format_version, start_ns, end_ns, byte_offset, byte_len, timeindex_blob, updated_ns
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(update.file_id)
        .bind(&sec.network)
        .bind(&sec.station)
        .bind(&sec.location)
        .bind(&sec.channel)
        .bind(&sec.quality)
        .bind(sec.sample_rate)
        .bind(sec.format_version)
        .bind(sec.start_ns)
        .bind(sec.end_ns)
        .bind(sec.byte_offset)
        .bind(sec.byte_len)
        .bind(&sec.timeindex_blob)
        .bind(sec.updated_ns)
        .execute(&mut *conn)
        .await?;
        let section_id = sec_res.last_insert_rowid();

        for span in &sec.spans {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// PostgreSQL operations
// ---------------------------------------------------------------------------

async fn pg_list_files(pool: &PgPool, root_id: i64) -> Result<Vec<ArchiveFileRecord>, IndexError> {
    let rows = sqlx::query(
        "SELECT file_id, root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns
         FROM archive_files
         WHERE root_id = $1
         ORDER BY rel_path",
    )
    .bind(root_id)
    .fetch_all(pool)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(ArchiveFileRecord {
            file_id: row.try_get("file_id")?,
            root_id: row.try_get("root_id")?,
            rel_path: row.try_get("rel_path")?,
            size_bytes: row.try_get("size_bytes")?,
            mtime_ns: row.try_get("mtime_ns")?,
            inode: row.try_get("inode")?,
            scanned_ns: row.try_get("scanned_ns")?,
        });
    }
    Ok(out)
}

async fn pg_get_file_state(
    pool: &PgPool,
    root_id: i64,
    rel_path: &str,
) -> Result<Option<FileIndexState>, IndexError> {
    let Some(file_row) = sqlx::query(
        "SELECT file_id, root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns
         FROM archive_files
         WHERE root_id = $1 AND rel_path = $2",
    )
    .bind(root_id)
    .bind(rel_path)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let file = ArchiveFileRecord {
        file_id: file_row.try_get("file_id")?,
        root_id: file_row.try_get("root_id")?,
        rel_path: file_row.try_get("rel_path")?,
        size_bytes: file_row.try_get("size_bytes")?,
        mtime_ns: file_row.try_get("mtime_ns")?,
        inode: file_row.try_get("inode")?,
        scanned_ns: file_row.try_get("scanned_ns")?,
    };

    let last_section = match sqlx::query(
        "SELECT section_id, file_id, network, station, location, channel, quality,
                sample_rate, format_version, start_ns, end_ns, byte_offset, byte_len,
                timeindex_blob, updated_ns
         FROM sections
         WHERE file_id = $1
         ORDER BY byte_offset DESC, section_id DESC
         LIMIT 1",
    )
    .bind(file.file_id)
    .fetch_optional(pool)
    .await?
    {
        Some(r) => Some(SectionRecord {
            section_id: r.try_get("section_id")?,
            file_id: r.try_get("file_id")?,
            network: r.try_get("network")?,
            station: r.try_get("station")?,
            location: r.try_get("location")?,
            channel: r.try_get("channel")?,
            quality: r.try_get("quality")?,
            sample_rate: r.try_get("sample_rate")?,
            format_version: r.try_get("format_version")?,
            start_ns: r.try_get("start_ns")?,
            end_ns: r.try_get("end_ns")?,
            byte_offset: r.try_get("byte_offset")?,
            byte_len: r.try_get("byte_len")?,
            timeindex_blob: r.try_get("timeindex_blob")?,
            updated_ns: r.try_get("updated_ns")?,
        }),
        None => None,
    };

    let last_span = if let Some(sec) = &last_section {
        match sqlx::query(
            "SELECT span_id, section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
             FROM spans
             WHERE section_id = $1
             ORDER BY span_id DESC
             LIMIT 1",
        )
        .bind(sec.section_id)
        .fetch_optional(pool)
        .await?
        {
            Some(r) => Some(SpanRecord {
                span_id: r.try_get("span_id")?,
                section_id: r.try_get("section_id")?,
                network: r.try_get("network")?,
                station: r.try_get("station")?,
                location: r.try_get("location")?,
                channel: r.try_get("channel")?,
                quality: r.try_get("quality")?,
                sample_rate: r.try_get("sample_rate")?,
                start_ns: r.try_get("start_ns")?,
                end_ns: r.try_get("end_ns")?,
                updated_ns: r.try_get("updated_ns")?,
            }),
            None => None,
        }
    } else {
        None
    };

    Ok(Some(FileIndexState {
        file,
        last_section,
        last_span,
    }))
}

/// One transaction for the whole batch: one commit per batch instead of one per file.
///
/// Each write runs in its own savepoint. A stale plan that collides with a newer row (a unique
/// violation) aborts only that write's savepoint, so the other writes still commit and only the
/// stale positions are reported. Any other failure abandons the batch and retries every write in
/// its own transaction below.
async fn pg_apply_batch(pool: &PgPool, writes: &[IndexWrite]) -> Result<(), IndexError> {
    let batched = async {
        let mut tx = pool.begin().await?;
        let mut stale = Vec::new();
        for (position, write) in writes.iter().enumerate() {
            let mut sp = (&mut *tx).begin().await?;
            match pg_apply_write(&mut sp, write).await {
                Ok(()) => sp.commit().await?,
                Err(err @ IndexError::StaleBase) => {
                    sp.rollback().await?;
                    stale.push((position, err));
                }
                Err(err) => return Err(err),
            }
        }
        tx.commit().await?;
        Ok(stale)
    }
    .await;
    match batched {
        Ok(stale) => return batch_result(stale),
        // No connection: per-write retries would each wait out acquire_timeout. Fail the batch;
        // the watcher retries it (is_retryable).
        Err(
            err @ IndexError::Sql(
                sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_),
            ),
        ) => {
            return Err(err);
        }
        Err(_) => {}
    }

    // The batch rolled back: a lock timeout, deadlock or similar fails the whole batch. Commit
    // each valid write once, in its own transaction, reporting only failures.
    let mut failures = Vec::new();
    for (position, write) in writes.iter().enumerate() {
        let res = async {
            let mut tx = pool.begin().await?;
            pg_apply_write(&mut tx, write).await?;
            tx.commit().await?;
            Ok(())
        }
        .await;
        if let Err(err) = res {
            failures.push((position, err));
        }
    }
    batch_result(failures)
}

async fn pg_apply_write(conn: &mut PgConnection, write: &IndexWrite) -> Result<(), IndexError> {
    match write {
        IndexWrite::Replace(file, sections) => {
            pg_replace_file_index_in(conn, file, sections).await?;
        }
        IndexWrite::Append(update) => pg_append_file_index_in(conn, update).await?,
        IndexWrite::Delete(file_id) => {
            sqlx::query("DELETE FROM archive_files WHERE file_id = $1")
                .bind(file_id)
                .execute(conn)
                .await?;
        }
    }
    Ok(())
}

async fn pg_replace_file_index(
    pool: &PgPool,
    file: &NewArchiveFile,
    sections: &[NewSection],
) -> Result<i64, IndexError> {
    let mut tx = pool.begin().await?;
    let file_id = pg_replace_file_index_in(&mut tx, file, sections).await?;
    tx.commit().await?;
    Ok(file_id)
}

async fn pg_replace_file_index_in(
    conn: &mut PgConnection,
    file: &NewArchiveFile,
    sections: &[NewSection],
) -> Result<i64, IndexError> {
    // Writes before any read: nothing is mutated on a stale plan, and no read-then-upgrade race.
    match file.replaces {
        ExpectedRow::Any => {
            sqlx::query("DELETE FROM archive_files WHERE root_id = $1 AND rel_path = $2")
                .bind(file.root_id)
                .bind(&file.rel_path)
                .execute(&mut *conn)
                .await?;
        }
        ExpectedRow::Base {
            file_id,
            size_bytes,
            mtime_ns,
            inode,
        } => {
            let deleted = sqlx::query(
                "DELETE FROM archive_files
                 WHERE file_id = $1 AND size_bytes = $2 AND mtime_ns = $3 AND inode = $4
                   AND root_id = $5 AND rel_path = $6",
            )
            .bind(file_id)
            .bind(size_bytes)
            .bind(mtime_ns)
            .bind(inode)
            .bind(file.root_id)
            .bind(&file.rel_path)
            .execute(&mut *conn)
            .await?;
            if deleted.rows_affected() == 0 {
                return Err(IndexError::StaleBase);
            }
        }
        // UNIQUE(root_id, rel_path) rejects the insert if a row appeared.
        ExpectedRow::Absent => {}
    }

    let file_id: i64 = sqlx::query_scalar(
        "INSERT INTO archive_files (root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING file_id",
    )
    .bind(file.root_id)
    .bind(&file.rel_path)
    .bind(file.size_bytes)
    .bind(file.mtime_ns)
    .bind(file.inode)
    .bind(file.scanned_ns)
    .fetch_one(&mut *conn)
    .await
    .map_err(stale_on_conflict)?;

    for sec in sections {
        let section_id: i64 = sqlx::query_scalar(
            "INSERT INTO sections (
                file_id, network, station, location, channel, quality, sample_rate,
                format_version, start_ns, end_ns, byte_offset, byte_len, timeindex_blob, updated_ns
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             RETURNING section_id",
        )
        .bind(file_id)
        .bind(&sec.network)
        .bind(&sec.station)
        .bind(&sec.location)
        .bind(&sec.channel)
        .bind(&sec.quality)
        .bind(sec.sample_rate)
        .bind(sec.format_version)
        .bind(sec.start_ns)
        .bind(sec.end_ns)
        .bind(sec.byte_offset)
        .bind(sec.byte_len)
        .bind(&sec.timeindex_blob)
        .bind(sec.updated_ns)
        .fetch_one(&mut *conn)
        .await?;

        for span in &sec.spans {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .bind(section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    Ok(file_id)
}

async fn pg_append_file_index(pool: &PgPool, update: &AppendFileUpdate) -> Result<(), IndexError> {
    let mut tx = pool.begin().await?;
    pg_append_file_index_in(&mut tx, update).await?;
    tx.commit().await?;
    Ok(())
}

async fn pg_append_file_index_in(
    conn: &mut PgConnection,
    update: &AppendFileUpdate,
) -> Result<(), IndexError> {
    let updated = sqlx::query(
        "UPDATE archive_files
         SET size_bytes = $1, mtime_ns = $2, scanned_ns = $3
         WHERE file_id = $4 AND size_bytes = $5 AND mtime_ns = $6 AND inode = $7",
    )
    .bind(update.size_bytes)
    .bind(update.mtime_ns)
    .bind(update.scanned_ns)
    .bind(update.file_id)
    .bind(update.previous_size_bytes)
    .bind(update.previous_mtime_ns)
    .bind(update.previous_inode)
    .execute(&mut *conn)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(IndexError::StaleBase);
    }

    if let Some(ext) = &update.extend_section {
        sqlx::query(
            "UPDATE sections
             SET start_ns = $1, end_ns = $2, byte_len = $3, timeindex_blob = $4, updated_ns = $5
             WHERE section_id = $6",
        )
        .bind(ext.start_ns)
        .bind(ext.end_ns)
        .bind(ext.byte_len)
        .bind(&ext.timeindex_blob)
        .bind(ext.updated_ns)
        .bind(ext.section_id)
        .execute(&mut *conn)
        .await?;

        if let Some(span_ext) = &update.extend_span {
            sqlx::query(
                "UPDATE spans
                 SET start_ns = $1, end_ns = $2, updated_ns = $3
                 WHERE span_id = $4",
            )
            .bind(span_ext.start_ns)
            .bind(span_ext.end_ns)
            .bind(span_ext.updated_ns)
            .bind(span_ext.span_id)
            .execute(&mut *conn)
            .await?;
        }

        for span in &update.extra_spans_for_last_section {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .bind(ext.section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    for sec in &update.new_sections {
        let section_id: i64 = sqlx::query_scalar(
            "INSERT INTO sections (
                file_id, network, station, location, channel, quality, sample_rate,
                format_version, start_ns, end_ns, byte_offset, byte_len, timeindex_blob, updated_ns
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             RETURNING section_id",
        )
        .bind(update.file_id)
        .bind(&sec.network)
        .bind(&sec.station)
        .bind(&sec.location)
        .bind(&sec.channel)
        .bind(&sec.quality)
        .bind(sec.sample_rate)
        .bind(sec.format_version)
        .bind(sec.start_ns)
        .bind(sec.end_ns)
        .bind(sec.byte_offset)
        .bind(sec.byte_len)
        .bind(&sec.timeindex_blob)
        .bind(sec.updated_ns)
        .fetch_one(&mut *conn)
        .await?;

        for span in &sec.spans {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .bind(section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// MySQL / MariaDB operations
// ---------------------------------------------------------------------------

async fn mysql_list_files(
    pool: &MySqlPool,
    root_id: i64,
) -> Result<Vec<ArchiveFileRecord>, IndexError> {
    let rows = sqlx::query(
        "SELECT file_id, root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns
         FROM archive_files
         WHERE root_id = ?
         ORDER BY rel_path",
    )
    .bind(root_id)
    .fetch_all(pool)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(ArchiveFileRecord {
            file_id: row.try_get("file_id")?,
            root_id: row.try_get("root_id")?,
            rel_path: row.try_get("rel_path")?,
            size_bytes: row.try_get("size_bytes")?,
            mtime_ns: row.try_get("mtime_ns")?,
            inode: row.try_get("inode")?,
            scanned_ns: row.try_get("scanned_ns")?,
        });
    }
    Ok(out)
}

async fn mysql_get_file_state(
    pool: &MySqlPool,
    root_id: i64,
    rel_path: &str,
) -> Result<Option<FileIndexState>, IndexError> {
    let Some(file_row) = sqlx::query(
        "SELECT file_id, root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns
         FROM archive_files
         WHERE root_id = ? AND rel_path = ?",
    )
    .bind(root_id)
    .bind(rel_path)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let file = ArchiveFileRecord {
        file_id: file_row.try_get("file_id")?,
        root_id: file_row.try_get("root_id")?,
        rel_path: file_row.try_get("rel_path")?,
        size_bytes: file_row.try_get("size_bytes")?,
        mtime_ns: file_row.try_get("mtime_ns")?,
        inode: file_row.try_get("inode")?,
        scanned_ns: file_row.try_get("scanned_ns")?,
    };

    let last_section = match sqlx::query(
        "SELECT section_id, file_id, network, station, location, channel, quality,
                sample_rate, format_version, start_ns, end_ns, byte_offset, byte_len,
                timeindex_blob, updated_ns
         FROM sections
         WHERE file_id = ?
         ORDER BY byte_offset DESC, section_id DESC
         LIMIT 1",
    )
    .bind(file.file_id)
    .fetch_optional(pool)
    .await?
    {
        Some(r) => Some(SectionRecord {
            section_id: r.try_get("section_id")?,
            file_id: r.try_get("file_id")?,
            network: r.try_get("network")?,
            station: r.try_get("station")?,
            location: r.try_get("location")?,
            channel: r.try_get("channel")?,
            quality: r.try_get("quality")?,
            sample_rate: r.try_get("sample_rate")?,
            format_version: r.try_get("format_version")?,
            start_ns: r.try_get("start_ns")?,
            end_ns: r.try_get("end_ns")?,
            byte_offset: r.try_get("byte_offset")?,
            byte_len: r.try_get("byte_len")?,
            timeindex_blob: r.try_get("timeindex_blob")?,
            updated_ns: r.try_get("updated_ns")?,
        }),
        None => None,
    };

    let last_span = if let Some(sec) = &last_section {
        match sqlx::query(
            "SELECT span_id, section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
             FROM spans
             WHERE section_id = ?
             ORDER BY span_id DESC
             LIMIT 1",
        )
        .bind(sec.section_id)
        .fetch_optional(pool)
        .await?
        {
            Some(r) => Some(SpanRecord {
                span_id: r.try_get("span_id")?,
                section_id: r.try_get("section_id")?,
                network: r.try_get("network")?,
                station: r.try_get("station")?,
                location: r.try_get("location")?,
                channel: r.try_get("channel")?,
                quality: r.try_get("quality")?,
                sample_rate: r.try_get("sample_rate")?,
                start_ns: r.try_get("start_ns")?,
                end_ns: r.try_get("end_ns")?,
                updated_ns: r.try_get("updated_ns")?,
            }),
            None => None,
        }
    } else {
        None
    };

    Ok(Some(FileIndexState {
        file,
        last_section,
        last_span,
    }))
}

/// One transaction for the whole batch; see [`pg_apply_batch`] for the savepoint and fallback rules.
async fn mysql_apply_batch(pool: &MySqlPool, writes: &[IndexWrite]) -> Result<(), IndexError> {
    let batched = async {
        let mut tx = pool.begin().await?;
        let mut stale = Vec::new();
        for (position, write) in writes.iter().enumerate() {
            let mut sp = (&mut *tx).begin().await?;
            match mysql_apply_write(&mut sp, write).await {
                Ok(()) => sp.commit().await?,
                Err(err @ IndexError::StaleBase) => {
                    sp.rollback().await?;
                    stale.push((position, err));
                }
                Err(err) => return Err(err),
            }
        }
        tx.commit().await?;
        Ok(stale)
    }
    .await;
    match batched {
        Ok(stale) => return batch_result(stale),
        // No connection: per-write retries would each wait out acquire_timeout. Fail the batch;
        // the watcher retries it (is_retryable).
        Err(
            err @ IndexError::Sql(
                sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_),
            ),
        ) => {
            return Err(err);
        }
        Err(_) => {}
    }

    // The batch rolled back: a lock timeout, deadlock or similar fails the whole batch. Commit
    // each valid write once, in its own transaction, reporting only failures.
    let mut failures = Vec::new();
    for (position, write) in writes.iter().enumerate() {
        let res = async {
            let mut tx = pool.begin().await?;
            mysql_apply_write(&mut tx, write).await?;
            tx.commit().await?;
            Ok(())
        }
        .await;
        if let Err(err) = res {
            failures.push((position, err));
        }
    }
    batch_result(failures)
}

async fn mysql_apply_write(
    conn: &mut MySqlConnection,
    write: &IndexWrite,
) -> Result<(), IndexError> {
    match write {
        IndexWrite::Replace(file, sections) => {
            mysql_replace_file_index_in(conn, file, sections).await?;
        }
        IndexWrite::Append(update) => mysql_append_file_index_in(conn, update).await?,
        IndexWrite::Delete(file_id) => {
            sqlx::query("DELETE FROM archive_files WHERE file_id = ?")
                .bind(file_id)
                .execute(conn)
                .await?;
        }
    }
    Ok(())
}

async fn mysql_replace_file_index(
    pool: &MySqlPool,
    file: &NewArchiveFile,
    sections: &[NewSection],
) -> Result<i64, IndexError> {
    let mut tx = pool.begin().await?;
    let file_id = mysql_replace_file_index_in(&mut tx, file, sections).await?;
    tx.commit().await?;
    Ok(file_id)
}

async fn mysql_replace_file_index_in(
    conn: &mut MySqlConnection,
    file: &NewArchiveFile,
    sections: &[NewSection],
) -> Result<i64, IndexError> {
    // Writes before any read: nothing is mutated on a stale plan, and no read-then-upgrade race.
    match file.replaces {
        ExpectedRow::Any => {
            sqlx::query("DELETE FROM archive_files WHERE root_id = ? AND rel_path = ?")
                .bind(file.root_id)
                .bind(&file.rel_path)
                .execute(&mut *conn)
                .await?;
        }
        ExpectedRow::Base {
            file_id,
            size_bytes,
            mtime_ns,
            inode,
        } => {
            let deleted = sqlx::query(
                "DELETE FROM archive_files
                 WHERE file_id = ? AND size_bytes = ? AND mtime_ns = ? AND inode = ?
                   AND root_id = ? AND rel_path = ?",
            )
            .bind(file_id)
            .bind(size_bytes)
            .bind(mtime_ns)
            .bind(inode)
            .bind(file.root_id)
            .bind(&file.rel_path)
            .execute(&mut *conn)
            .await?;
            if deleted.rows_affected() == 0 {
                return Err(IndexError::StaleBase);
            }
        }
        // UNIQUE(root_id, rel_path) rejects the insert if a row appeared.
        ExpectedRow::Absent => {}
    }

    let file_res = sqlx::query(
        "INSERT INTO archive_files (root_id, rel_path, size_bytes, mtime_ns, inode, scanned_ns)
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(file.root_id)
    .bind(&file.rel_path)
    .bind(file.size_bytes)
    .bind(file.mtime_ns)
    .bind(file.inode)
    .bind(file.scanned_ns)
    .execute(&mut *conn)
    .await
    .map_err(stale_on_conflict)?;
    let file_id = i64::try_from(file_res.last_insert_id()).unwrap_or(0);

    for sec in sections {
        let sec_res = sqlx::query(
            "INSERT INTO sections (
                file_id, network, station, location, channel, quality, sample_rate,
                format_version, start_ns, end_ns, byte_offset, byte_len, timeindex_blob, updated_ns
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(file_id)
        .bind(&sec.network)
        .bind(&sec.station)
        .bind(&sec.location)
        .bind(&sec.channel)
        .bind(&sec.quality)
        .bind(sec.sample_rate)
        .bind(sec.format_version)
        .bind(sec.start_ns)
        .bind(sec.end_ns)
        .bind(sec.byte_offset)
        .bind(sec.byte_len)
        .bind(&sec.timeindex_blob)
        .bind(sec.updated_ns)
        .execute(&mut *conn)
        .await?;
        let section_id = i64::try_from(sec_res.last_insert_id()).unwrap_or(0);

        for span in &sec.spans {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    Ok(file_id)
}

async fn mysql_append_file_index(
    pool: &MySqlPool,
    update: &AppendFileUpdate,
) -> Result<(), IndexError> {
    let mut tx = pool.begin().await?;
    mysql_append_file_index_in(&mut tx, update).await?;
    tx.commit().await?;
    Ok(())
}

async fn mysql_append_file_index_in(
    conn: &mut MySqlConnection,
    update: &AppendFileUpdate,
) -> Result<(), IndexError> {
    let updated = sqlx::query(
        "UPDATE archive_files
         SET size_bytes = ?, mtime_ns = ?, scanned_ns = ?
         WHERE file_id = ? AND size_bytes = ? AND mtime_ns = ? AND inode = ?",
    )
    .bind(update.size_bytes)
    .bind(update.mtime_ns)
    .bind(update.scanned_ns)
    .bind(update.file_id)
    .bind(update.previous_size_bytes)
    .bind(update.previous_mtime_ns)
    .bind(update.previous_inode)
    .execute(&mut *conn)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(IndexError::StaleBase);
    }

    if let Some(ext) = &update.extend_section {
        sqlx::query(
            "UPDATE sections
             SET start_ns = ?, end_ns = ?, byte_len = ?, timeindex_blob = ?, updated_ns = ?
             WHERE section_id = ?",
        )
        .bind(ext.start_ns)
        .bind(ext.end_ns)
        .bind(ext.byte_len)
        .bind(&ext.timeindex_blob)
        .bind(ext.updated_ns)
        .bind(ext.section_id)
        .execute(&mut *conn)
        .await?;

        if let Some(span_ext) = &update.extend_span {
            sqlx::query(
                "UPDATE spans
                 SET start_ns = ?, end_ns = ?, updated_ns = ?
                 WHERE span_id = ?",
            )
            .bind(span_ext.start_ns)
            .bind(span_ext.end_ns)
            .bind(span_ext.updated_ns)
            .bind(span_ext.span_id)
            .execute(&mut *conn)
            .await?;
        }

        for span in &update.extra_spans_for_last_section {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(ext.section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    for sec in &update.new_sections {
        let sec_res = sqlx::query(
            "INSERT INTO sections (
                file_id, network, station, location, channel, quality, sample_rate,
                format_version, start_ns, end_ns, byte_offset, byte_len, timeindex_blob, updated_ns
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(update.file_id)
        .bind(&sec.network)
        .bind(&sec.station)
        .bind(&sec.location)
        .bind(&sec.channel)
        .bind(&sec.quality)
        .bind(sec.sample_rate)
        .bind(sec.format_version)
        .bind(sec.start_ns)
        .bind(sec.end_ns)
        .bind(sec.byte_offset)
        .bind(sec.byte_len)
        .bind(&sec.timeindex_blob)
        .bind(sec.updated_ns)
        .execute(&mut *conn)
        .await?;
        let section_id = i64::try_from(sec_res.last_insert_id()).unwrap_or(0);

        for span in &sec.spans {
            sqlx::query(
                "INSERT INTO spans (
                    section_id, network, station, location, channel, quality,
                    sample_rate, start_ns, end_ns, updated_ns
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(section_id)
            .bind(&span.network)
            .bind(&span.station)
            .bind(&span.location)
            .bind(&span.channel)
            .bind(&span.quality)
            .bind(span.sample_rate)
            .bind(span.start_ns)
            .bind(span.end_ns)
            .bind(span.updated_ns)
            .execute(&mut *conn)
            .await?;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Dialect-safe read queries (spans & sections)
// ---------------------------------------------------------------------------

enum BindVal {
    I64(i64),
    Text(String),
}

fn build_where_clause(
    query: &SpanQuery,
    table_prefix: &str,
    numbered_placeholders: bool,
) -> (String, Vec<BindVal>) {
    let mut clauses = Vec::new();
    let mut binds = Vec::new();
    let mut next_idx = 1usize;

    let mut ph = || {
        let s = if numbered_placeholders {
            format!("${next_idx}")
        } else {
            "?".to_string()
        };
        next_idx += 1;
        s
    };

    if let Some(start_ns) = query.start_ns {
        clauses.push(format!("{table_prefix}end_ns >= {}", ph()));
        binds.push(BindVal::I64(start_ns));
    }
    if let Some(end_ns) = query.end_ns {
        clauses.push(format!("{table_prefix}start_ns <= {}", ph()));
        binds.push(BindVal::I64(end_ns));
    }
    if let Some(qualities) = &query.qualities
        && !qualities.is_empty()
        && !qualities.iter().any(|q| q == "*")
    {
        let placeholders: Vec<String> = qualities
            .iter()
            .map(|q| {
                binds.push(BindVal::Text(q.clone()));
                ph()
            })
            .collect();
        clauses.push(format!(
            "{table_prefix}quality IN ({})",
            placeholders.join(", ")
        ));
    }
    if let Some(nets) = &query.exact_networks
        && !nets.is_empty()
    {
        let placeholders: Vec<String> = nets
            .iter()
            .map(|n| {
                binds.push(BindVal::Text(n.clone()));
                ph()
            })
            .collect();
        clauses.push(format!(
            "{table_prefix}network IN ({})",
            placeholders.join(", ")
        ));
    }
    if let Some(stas) = &query.exact_stations
        && !stas.is_empty()
    {
        let placeholders: Vec<String> = stas
            .iter()
            .map(|s| {
                binds.push(BindVal::Text(s.clone()));
                ph()
            })
            .collect();
        clauses.push(format!(
            "{table_prefix}station IN ({})",
            placeholders.join(", ")
        ));
    }

    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    (where_sql, binds)
}

async fn sqlite_query_spans(
    pool: &SqlitePool,
    query: &SpanQuery,
) -> Result<Vec<SpanRecord>, IndexError> {
    let (where_sql, binds) = build_where_clause(query, "", false);
    let sql = format!(
        "SELECT span_id, section_id, network, station, location, channel, quality,
                sample_rate, start_ns, end_ns, updated_ns
         FROM spans{where_sql}
         ORDER BY network, station, location, channel, start_ns, end_ns, quality, sample_rate"
    );
    let mut q = sqlx::query(&sql);
    for b in binds {
        q = match b {
            BindVal::I64(v) => q.bind(v),
            BindVal::Text(v) => q.bind(v),
        };
    }
    let rows = q.fetch_all(pool).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(SpanRecord {
            span_id: r.try_get("span_id")?,
            section_id: r.try_get("section_id")?,
            network: r.try_get("network")?,
            station: r.try_get("station")?,
            location: r.try_get("location")?,
            channel: r.try_get("channel")?,
            quality: r.try_get("quality")?,
            sample_rate: r.try_get("sample_rate")?,
            start_ns: r.try_get("start_ns")?,
            end_ns: r.try_get("end_ns")?,
            updated_ns: r.try_get("updated_ns")?,
        });
    }
    Ok(out)
}

async fn pg_query_spans(pool: &PgPool, query: &SpanQuery) -> Result<Vec<SpanRecord>, IndexError> {
    let (where_sql, binds) = build_where_clause(query, "", true);
    let sql = format!(
        "SELECT span_id, section_id, network, station, location, channel, quality,
                sample_rate, start_ns, end_ns, updated_ns
         FROM spans{where_sql}
         ORDER BY network, station, location, channel, start_ns, end_ns, quality, sample_rate"
    );
    let mut q = sqlx::query(&sql);
    for b in binds {
        q = match b {
            BindVal::I64(v) => q.bind(v),
            BindVal::Text(v) => q.bind(v),
        };
    }
    let rows = q.fetch_all(pool).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(SpanRecord {
            span_id: r.try_get("span_id")?,
            section_id: r.try_get("section_id")?,
            network: r.try_get("network")?,
            station: r.try_get("station")?,
            location: r.try_get("location")?,
            channel: r.try_get("channel")?,
            quality: r.try_get("quality")?,
            sample_rate: r.try_get("sample_rate")?,
            start_ns: r.try_get("start_ns")?,
            end_ns: r.try_get("end_ns")?,
            updated_ns: r.try_get("updated_ns")?,
        });
    }
    Ok(out)
}

async fn mysql_query_spans(
    pool: &MySqlPool,
    query: &SpanQuery,
) -> Result<Vec<SpanRecord>, IndexError> {
    let (where_sql, binds) = build_where_clause(query, "", false);
    let sql = format!(
        "SELECT span_id, section_id, network, station, location, channel, quality,
                sample_rate, start_ns, end_ns, updated_ns
         FROM spans{where_sql}
         ORDER BY network, station, location, channel, start_ns, end_ns, quality, sample_rate"
    );
    let mut q = sqlx::query(&sql);
    for b in binds {
        q = match b {
            BindVal::I64(v) => q.bind(v),
            BindVal::Text(v) => q.bind(v),
        };
    }
    let rows = q.fetch_all(pool).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(SpanRecord {
            span_id: r.try_get("span_id")?,
            section_id: r.try_get("section_id")?,
            network: r.try_get("network")?,
            station: r.try_get("station")?,
            location: r.try_get("location")?,
            channel: r.try_get("channel")?,
            quality: r.try_get("quality")?,
            sample_rate: r.try_get("sample_rate")?,
            start_ns: r.try_get("start_ns")?,
            end_ns: r.try_get("end_ns")?,
            updated_ns: r.try_get("updated_ns")?,
        });
    }
    Ok(out)
}

async fn sqlite_query_sections(
    pool: &SqlitePool,
    query: &SpanQuery,
) -> Result<Vec<SectionWithFile>, IndexError> {
    let (where_sql, binds) = build_where_clause(query, "s.", false);
    let sql = format!(
        "SELECT af.root_id, af.rel_path,
                s.section_id, s.file_id, s.network, s.station, s.location, s.channel,
                s.quality, s.sample_rate, s.format_version, s.start_ns, s.end_ns,
                s.byte_offset, s.byte_len, s.timeindex_blob, s.updated_ns
         FROM sections s
         INNER JOIN archive_files af ON af.file_id = s.file_id{where_sql}
         ORDER BY s.network, s.station, s.location, s.channel, s.start_ns, s.byte_offset"
    );
    let mut q = sqlx::query(&sql);
    for b in binds {
        q = match b {
            BindVal::I64(v) => q.bind(v),
            BindVal::Text(v) => q.bind(v),
        };
    }
    let rows = q.fetch_all(pool).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(SectionWithFile {
            root_id: r.try_get("root_id")?,
            rel_path: r.try_get("rel_path")?,
            section: SectionRecord {
                section_id: r.try_get("section_id")?,
                file_id: r.try_get("file_id")?,
                network: r.try_get("network")?,
                station: r.try_get("station")?,
                location: r.try_get("location")?,
                channel: r.try_get("channel")?,
                quality: r.try_get("quality")?,
                sample_rate: r.try_get("sample_rate")?,
                format_version: r.try_get("format_version")?,
                start_ns: r.try_get("start_ns")?,
                end_ns: r.try_get("end_ns")?,
                byte_offset: r.try_get("byte_offset")?,
                byte_len: r.try_get("byte_len")?,
                timeindex_blob: r.try_get("timeindex_blob")?,
                updated_ns: r.try_get("updated_ns")?,
            },
        });
    }
    Ok(out)
}

async fn pg_query_sections(
    pool: &PgPool,
    query: &SpanQuery,
) -> Result<Vec<SectionWithFile>, IndexError> {
    let (where_sql, binds) = build_where_clause(query, "s.", true);
    let sql = format!(
        "SELECT af.root_id, af.rel_path,
                s.section_id, s.file_id, s.network, s.station, s.location, s.channel,
                s.quality, s.sample_rate, s.format_version, s.start_ns, s.end_ns,
                s.byte_offset, s.byte_len, s.timeindex_blob, s.updated_ns
         FROM sections s
         INNER JOIN archive_files af ON af.file_id = s.file_id{where_sql}
         ORDER BY s.network, s.station, s.location, s.channel, s.start_ns, s.byte_offset"
    );
    let mut q = sqlx::query(&sql);
    for b in binds {
        q = match b {
            BindVal::I64(v) => q.bind(v),
            BindVal::Text(v) => q.bind(v),
        };
    }
    let rows = q.fetch_all(pool).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(SectionWithFile {
            root_id: r.try_get("root_id")?,
            rel_path: r.try_get("rel_path")?,
            section: SectionRecord {
                section_id: r.try_get("section_id")?,
                file_id: r.try_get("file_id")?,
                network: r.try_get("network")?,
                station: r.try_get("station")?,
                location: r.try_get("location")?,
                channel: r.try_get("channel")?,
                quality: r.try_get("quality")?,
                sample_rate: r.try_get("sample_rate")?,
                format_version: r.try_get("format_version")?,
                start_ns: r.try_get("start_ns")?,
                end_ns: r.try_get("end_ns")?,
                byte_offset: r.try_get("byte_offset")?,
                byte_len: r.try_get("byte_len")?,
                timeindex_blob: r.try_get("timeindex_blob")?,
                updated_ns: r.try_get("updated_ns")?,
            },
        });
    }
    Ok(out)
}

async fn mysql_query_sections(
    pool: &MySqlPool,
    query: &SpanQuery,
) -> Result<Vec<SectionWithFile>, IndexError> {
    let (where_sql, binds) = build_where_clause(query, "s.", false);
    let sql = format!(
        "SELECT af.root_id, af.rel_path,
                s.section_id, s.file_id, s.network, s.station, s.location, s.channel,
                s.quality, s.sample_rate, s.format_version, s.start_ns, s.end_ns,
                s.byte_offset, s.byte_len, s.timeindex_blob, s.updated_ns
         FROM sections s
         INNER JOIN archive_files af ON af.file_id = s.file_id{where_sql}
         ORDER BY s.network, s.station, s.location, s.channel, s.start_ns, s.byte_offset"
    );
    let mut q = sqlx::query(&sql);
    for b in binds {
        q = match b {
            BindVal::I64(v) => q.bind(v),
            BindVal::Text(v) => q.bind(v),
        };
    }
    let rows = q.fetch_all(pool).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(SectionWithFile {
            root_id: r.try_get("root_id")?,
            rel_path: r.try_get("rel_path")?,
            section: SectionRecord {
                section_id: r.try_get("section_id")?,
                file_id: r.try_get("file_id")?,
                network: r.try_get("network")?,
                station: r.try_get("station")?,
                location: r.try_get("location")?,
                channel: r.try_get("channel")?,
                quality: r.try_get("quality")?,
                sample_rate: r.try_get("sample_rate")?,
                format_version: r.try_get("format_version")?,
                start_ns: r.try_get("start_ns")?,
                end_ns: r.try_get("end_ns")?,
                byte_offset: r.try_get("byte_offset")?,
                byte_len: r.try_get("byte_len")?,
                timeindex_blob: r.try_get("timeindex_blob")?,
                updated_ns: r.try_get("updated_ns")?,
            },
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn like_prefix_escapes_metacharacters_with_the_declared_escape_char() {
        // `LIKE ? ESCAPE '|'`: `|`, `%` and `_` are escaped with `|`, not with a backslash
        // (whose meaning depends on the session's NO_BACKSLASH_ESCAPES).
        assert_eq!(like_prefix("a_b/"), "a|_b/%");
        assert_eq!(like_prefix("a%b/"), "a|%b/%");
        assert_eq!(like_prefix("a|b/"), "a||b/%");
        assert_eq!(like_prefix("a\\b/"), "a\\b/%");
    }

    #[test]
    fn database_url_parsing_supports_sqlite_postgres_and_mysql_mariadb() {
        assert_eq!(
            DatabaseTarget::parse("sqlite::memory:", None).unwrap(),
            DatabaseTarget::SqliteMemory
        );
        assert_eq!(
            DatabaseTarget::parse(
                "sqlite://var/data/crust-fdsnws/availability.db",
                Some(Path::new("/srv/crust"))
            )
            .unwrap(),
            DatabaseTarget::SqliteFile(PathBuf::from(
                "/srv/crust/var/data/crust-fdsnws/availability.db"
            ))
        );
        assert_eq!(
            DatabaseTarget::parse("sqlite:///tmp/test.db", Some(Path::new("/srv/crust"))).unwrap(),
            DatabaseTarget::SqliteFile(PathBuf::from("/tmp/test.db"))
        );
        assert_eq!(
            DatabaseTarget::parse("postgres://user:pass@db.local:5432/fdsn", None).unwrap(),
            DatabaseTarget::Postgres("postgres://user:pass@db.local:5432/fdsn".to_string())
        );
        assert_eq!(
            DatabaseTarget::parse("postgresql://db.local/fdsn", None).unwrap(),
            DatabaseTarget::Postgres("postgresql://db.local/fdsn".to_string())
        );
        assert_eq!(
            DatabaseTarget::parse("mysql://user:pass@db.local:3306/fdsn", None).unwrap(),
            DatabaseTarget::Mysql("mysql://user:pass@db.local:3306/fdsn".to_string())
        );
        assert_eq!(
            DatabaseTarget::parse("mariadb://user:pass@db.local:3306/fdsn", None).unwrap(),
            DatabaseTarget::Mysql("mysql://user:pass@db.local:3306/fdsn".to_string())
        );
        assert!(DatabaseTarget::parse("oracle://db.local/fdsn", None).is_err());
        assert!(DatabaseTarget::parse("", None).is_err());
    }

    async fn driver_with_rows(rel_paths: &[&str]) -> SqlAvailabilityIndexDriver {
        let driver = SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap();
        for rel_path in rel_paths {
            let file = NewArchiveFile {
                root_id: 1,
                rel_path: (*rel_path).into(),
                size_bytes: 1,
                mtime_ns: 1,
                inode: 1,
                scanned_ns: 1,
                replaces: ExpectedRow::Absent,
            };
            driver.replace_file_index(file, Vec::new()).await.unwrap();
        }
        driver
    }

    #[tokio::test]
    async fn delete_files_under_removes_only_descendants_of_the_directory() {
        let kept = [
            "a_%", "a_%.x/f", "a_%0", "A_%/f", "ab/f", "a_b/f", "z/a_%/f",
        ];
        let mut all = vec!["a_%/f", "a_%/sub/f", "a_%/\u{10FFFF}"];
        all.extend(kept);
        let driver = driver_with_rows(&all).await;

        assert_eq!(driver.delete_files_under(2, "a_%").await.unwrap(), 0);
        assert_eq!(driver.delete_files_under(1, "a_%").await.unwrap(), 3);

        let mut left: Vec<String> = driver
            .list_files_for_root(1)
            .await
            .unwrap()
            .into_iter()
            .map(|file| file.rel_path)
            .collect();
        left.sort();
        let mut expected = kept.map(String::from);
        expected.sort();
        assert_eq!(left, expected);
    }

    #[tokio::test]
    async fn delete_files_not_in_an_empty_set_removes_only_that_root() {
        let driver = driver_with_rows(&["a", "b/c", "d"]).await;
        for rel_path in ["keep", "keep/dir"] {
            let file = NewArchiveFile {
                root_id: 2,
                rel_path: (*rel_path).into(),
                size_bytes: 1,
                mtime_ns: 1,
                inode: 1,
                scanned_ns: 1,
                replaces: ExpectedRow::Absent,
            };
            driver.replace_file_index(file, Vec::new()).await.unwrap();
        }

        assert_eq!(
            driver
                .delete_files_not_in(1, &HashSet::new())
                .await
                .unwrap(),
            3
        );
        assert!(driver.list_files_for_root(1).await.unwrap().is_empty());
        assert_eq!(driver.list_files_for_root(2).await.unwrap().len(), 2);
    }
}
