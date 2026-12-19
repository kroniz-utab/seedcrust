use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{MySqlPool, PgPool, Row, SqlitePool};

use crate::event::driver::{
    BoxFuture, EventDriver, EventError, EventMagnitudeRecord, EventOrderBy, EventQuery,
    EventRecord, expand_event_types,
};
use crate::request::GeoFilter;
use crate::server::install_rustls_ring_provider;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Sqlite,
    Postgres,
    MySql,
}

#[derive(Debug, Clone)]
enum SqlBackend {
    Sqlite(SqlitePool),
    Postgres(PgPool),
    MySql(MySqlPool),
}

/// Pluggable SQL implementation of [`EventDriver`] supporting SQLite WAL (default),
/// PostgreSQL (`postgres://`/`postgresql://`), and MySQL/MariaDB (`mysql://`/`mariadb://`)
/// via runtime `sqlx` queries.
#[derive(Debug, Clone)]
pub struct SqlEventDriver {
    backend: SqlBackend,
}

/// Resolve a relative `sqlite://...` database URL against `root_dir`, leaving absolute SQLite
/// paths, `:memory:`, PostgreSQL, and MySQL URLs unchanged.
pub fn resolve_database_url(root_dir: &Path, raw_url: &str) -> String {
    let trimmed = raw_url.trim();
    if trimmed == "sqlite::memory:" || trimmed == "sqlite://:memory:" {
        return trimmed.to_string();
    }
    if let Some(rest) = trimmed.strip_prefix("sqlite://") {
        let (path_part, query_part) = match rest.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (rest, None),
        };
        if !path_part.is_empty() && !path_part.starts_with('/') && path_part != ":memory:" {
            let abs = root_dir.join(path_part);
            return match query_part {
                Some(q) => format!("sqlite://{}?{q}", abs.display()),
                None => format!("sqlite://{}", abs.display()),
            };
        }
    }
    trimmed.to_string()
}

impl SqlEventDriver {
    /// Connect to `[events].database_url`, create parent directories for file-backed SQLite,
    /// configure WAL mode, and run idempotent schema migrations.
    pub async fn connect(database_url: &str) -> Result<Self, EventError> {
        install_rustls_ring_provider();
        let trimmed = database_url.trim();
        let lower = trimmed.to_ascii_lowercase();

        let driver = if lower.starts_with("sqlite:") {
            let is_memory = lower == "sqlite::memory:"
                || lower == "sqlite://:memory:"
                || lower.contains("mode=memory");
            if !is_memory {
                ensure_sqlite_parent_dir(trimmed)?;
            }
            let opts = SqliteConnectOptions::from_str(trimmed)
                .map_err(|e| EventError::InvalidUrl(e.to_string()))?
                .create_if_missing(true)
                .journal_mode(if is_memory {
                    SqliteJournalMode::Memory
                } else {
                    SqliteJournalMode::Wal
                })
                .synchronous(SqliteSynchronous::Normal)
                .busy_timeout(Duration::from_secs(5));
            let pool = SqlitePoolOptions::new()
                .max_connections(if is_memory { 1 } else { 8 })
                .connect_with(opts)
                .await
                .map_err(|e| EventError::Database(e.to_string()))?;
            Self {
                backend: SqlBackend::Sqlite(pool),
            }
        } else if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
            let opts = PgConnectOptions::from_str(trimmed)
                .map_err(|e| EventError::InvalidUrl(e.to_string()))?;
            let pool = PgPoolOptions::new()
                .max_connections(8)
                .connect_with(opts)
                .await
                .map_err(|e| EventError::Database(e.to_string()))?;
            Self {
                backend: SqlBackend::Postgres(pool),
            }
        } else if lower.starts_with("mysql://") || lower.starts_with("mariadb://") {
            let normalized = if lower.starts_with("mariadb://") {
                format!("mysql://{}", &trimmed["mariadb://".len()..])
            } else {
                trimmed.to_string()
            };
            let opts = MySqlConnectOptions::from_str(&normalized)
                .map_err(|e| EventError::InvalidUrl(e.to_string()))?;
            let pool = MySqlPoolOptions::new()
                .max_connections(8)
                .connect_with(opts)
                .await
                .map_err(|e| EventError::Database(e.to_string()))?;
            Self {
                backend: SqlBackend::MySql(pool),
            }
        } else {
            return Err(EventError::InvalidUrl(format!(
                "unsupported database URL scheme in '{trimmed}' (expected sqlite://, postgres://, postgresql://, mysql://, or mariadb://)"
            )));
        };

        driver.migrate().await?;
        Ok(driver)
    }

    async fn migrate(&self) -> Result<(), EventError> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                for stmt in SQLITE_MIGRATIONS {
                    sqlx::query(stmt)
                        .execute(pool)
                        .await
                        .map_err(|e| EventError::Database(e.to_string()))?;
                }
            }
            SqlBackend::Postgres(pool) => {
                for stmt in POSTGRES_MIGRATIONS {
                    sqlx::query(stmt)
                        .execute(pool)
                        .await
                        .map_err(|e| EventError::Database(e.to_string()))?;
                }
            }
            SqlBackend::MySql(pool) => {
                for stmt in MYSQL_MIGRATIONS {
                    sqlx::query(stmt)
                        .execute(pool)
                        .await
                        .map_err(|e| EventError::Database(e.to_string()))?;
                }
            }
        }
        Ok(())
    }

    async fn query_events_impl(&self, query: &EventQuery) -> Result<Vec<EventRecord>, EventError> {
        let dialect = match &self.backend {
            SqlBackend::Sqlite(_) => Dialect::Sqlite,
            SqlBackend::Postgres(_) => Dialect::Postgres,
            SqlBackend::MySql(_) => Dialect::MySql,
        };

        let radial_circle = match query.geo {
            Some(GeoFilter::BCircle(c)) => Some(c),
            _ => None,
        };

        // When a radial Haversine filter is active, SQL applies the conservative outer bounding
        // box and deterministic outer ordering, and Rust evaluates exact spherical Haversine
        // distance before slicing offset/limit so ordering and pagination stay exact across
        // SQLite, PostgreSQL, and MySQL without relying on backend trig extensions.
        let sql_pagination = radial_circle.is_none();
        let built = build_select_sql(dialect, query, sql_pagination);

        let mut rows = match &self.backend {
            SqlBackend::Sqlite(pool) => {
                fetch_sqlite_events(pool, &built.sql, &built.binds, query.include_xml).await?
            }
            SqlBackend::Postgres(pool) => {
                fetch_postgres_events(pool, &built.sql, &built.binds, query.include_xml).await?
            }
            SqlBackend::MySql(pool) => {
                fetch_mysql_events(pool, &built.sql, &built.binds, query.include_xml).await?
            }
        };

        if let Some(circle) = radial_circle {
            rows.retain(|ev| circle.contains(ev.latitude, ev.longitude));
            let offset = usize::try_from(query.offset).unwrap_or(usize::MAX);
            if offset >= rows.len() {
                rows.clear();
            } else {
                rows.drain(..offset);
                let effective_cap = effective_fetch_cap(query);
                if let Some(cap) = effective_cap
                    && let Ok(cap_usize) = usize::try_from(cap)
                    && rows.len() > cap_usize
                {
                    rows.truncate(cap_usize);
                }
            }
        }

        Ok(rows)
    }

    async fn list_distinct_column(&self, column: &str) -> Result<Vec<String>, EventError> {
        let sql = format!(
            "SELECT DISTINCT {column} FROM events WHERE {column} IS NOT NULL AND {column} <> '' ORDER BY {column} ASC"
        );
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(&sql)
                    .fetch_all(pool)
                    .await
                    .map_err(|e| EventError::Database(e.to_string()))?;
                Ok(rows
                    .into_iter()
                    .filter_map(|r| r.try_get::<String, _>(0).ok())
                    .collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(&sql)
                    .fetch_all(pool)
                    .await
                    .map_err(|e| EventError::Database(e.to_string()))?;
                Ok(rows
                    .into_iter()
                    .filter_map(|r| r.try_get::<String, _>(0).ok())
                    .collect())
            }
            SqlBackend::MySql(pool) => {
                let rows = sqlx::query(&sql)
                    .fetch_all(pool)
                    .await
                    .map_err(|e| EventError::Database(e.to_string()))?;
                Ok(rows
                    .into_iter()
                    .filter_map(|r| r.try_get::<String, _>(0).ok())
                    .collect())
            }
        }
    }

    async fn upsert_events_impl(&self, events: &[EventRecord]) -> Result<usize, EventError> {
        if events.is_empty() {
            return Ok(0);
        }
        match &self.backend {
            SqlBackend::Sqlite(pool) => upsert_sqlite(pool, events).await,
            SqlBackend::Postgres(pool) => upsert_postgres(pool, events).await,
            SqlBackend::MySql(pool) => upsert_mysql(pool, events).await,
        }
    }
}

impl EventDriver for SqlEventDriver {
    fn query_events<'a>(
        &'a self,
        query: &'a EventQuery,
    ) -> BoxFuture<'a, Result<Vec<EventRecord>, EventError>> {
        Box::pin(self.query_events_impl(query))
    }

    fn list_catalogs<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, EventError>> {
        Box::pin(self.list_distinct_column("catalog"))
    }

    fn list_contributors<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, EventError>> {
        Box::pin(self.list_distinct_column("contributor"))
    }

    fn upsert_events<'a>(
        &'a self,
        events: &'a [EventRecord],
    ) -> BoxFuture<'a, Result<usize, EventError>> {
        Box::pin(self.upsert_events_impl(events))
    }
}

fn ensure_sqlite_parent_dir(url: &str) -> Result<(), EventError> {
    let without_scheme = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:"))
        .unwrap_or(url);
    let path_str = without_scheme
        .split_once('?')
        .map_or(without_scheme, |(p, _)| p);
    if path_str.is_empty() || path_str == ":memory:" {
        return Ok(());
    }
    let path = Path::new(path_str);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
enum SqlBind {
    Text(String),
    Int(i64),
    Float(f64),
}

struct SqlBuilder {
    dialect: Dialect,
    sql: String,
    binds: Vec<SqlBind>,
}

impl SqlBuilder {
    fn new(dialect: Dialect, initial: &str) -> Self {
        Self {
            dialect,
            sql: initial.to_string(),
            binds: Vec::new(),
        }
    }

    fn push_sql(&mut self, fragment: &str) {
        self.sql.push_str(fragment);
    }

    fn push_bind(&mut self, value: SqlBind) -> String {
        self.binds.push(value);
        match self.dialect {
            Dialect::Sqlite | Dialect::MySql => "?".to_string(),
            Dialect::Postgres => format!("${}", self.binds.len()),
        }
    }

    fn push_in_text(&mut self, values: &[String]) {
        self.sql.push('(');
        for (idx, val) in values.iter().enumerate() {
            if idx > 0 {
                self.sql.push_str(", ");
            }
            let ph = self.push_bind(SqlBind::Text(val.clone()));
            self.sql.push_str(&ph);
        }
        self.sql.push(')');
    }
}

fn effective_fetch_cap(query: &EventQuery) -> Option<i64> {
    let max_plus_one = if query.max_results > 0 {
        Some(i64::try_from(query.max_results.saturating_add(1)).unwrap_or(i64::MAX))
    } else {
        None
    };
    match (query.limit, max_plus_one) {
        (Some(lim), Some(max_cap)) => Some(i64::try_from(lim).unwrap_or(i64::MAX).min(max_cap)),
        (Some(lim), None) => Some(i64::try_from(lim).unwrap_or(i64::MAX)),
        (None, Some(max_cap)) => Some(max_cap),
        (None, None) => None,
    }
}

const SELECT_EVENTS_WITH_XML: &str = "SELECT e.public_id, e.preferred_origin_id, e.preferred_magnitude_id, \
     e.preferred_focal_mechanism_id, e.catalog, e.contributor, e.event_type, \
     e.origin_time_ns, e.latitude, e.longitude, e.depth_km, e.magnitude, e.mag_type, \
     e.mag_author, e.author, e.region_name, e.updated_ns, e.origin_count, \
     e.magnitude_count, e.arrival_count, e.quakeml_event_xml \
     FROM events AS e";

const SELECT_EVENTS_WITHOUT_XML: &str = "SELECT e.public_id, e.preferred_origin_id, e.preferred_magnitude_id, \
     e.preferred_focal_mechanism_id, e.catalog, e.contributor, e.event_type, \
     e.origin_time_ns, e.latitude, e.longitude, e.depth_km, e.magnitude, e.mag_type, \
     e.mag_author, e.author, e.region_name, e.updated_ns, e.origin_count, \
     e.magnitude_count, e.arrival_count \
     FROM events AS e";

fn build_select_sql(dialect: Dialect, query: &EventQuery, apply_pagination: bool) -> SqlBuilder {
    let select_clause = if query.include_xml {
        SELECT_EVENTS_WITH_XML
    } else {
        SELECT_EVENTS_WITHOUT_XML
    };
    let mut b = SqlBuilder::new(dialect, select_clause);

    if !query.event_ids.is_empty() {
        b.push_sql(" WHERE e.public_id IN ");
        b.push_in_text(&query.event_ids);
        b.push_sql(" ORDER BY e.origin_time_ns DESC, e.public_id ASC");
        return b;
    }

    let use_mag_join = query.magnitude_type.is_some()
        && matches!(
            query.order_by,
            EventOrderBy::MagnitudeDesc | EventOrderBy::MagnitudeAsc
        );
    if use_mag_join && let Some(ref mag_type) = query.magnitude_type {
        let agg_fn = match query.order_by {
            EventOrderBy::MagnitudeAsc => "MIN",
            _ => "MAX",
        };
        let ph_type = b.push_bind(SqlBind::Text(mag_type.clone()));
        b.push_sql(&format!(
            " INNER JOIN (SELECT m.event_public_id, {agg_fn}(m.mag_value) AS matched_mag \
             FROM event_magnitudes AS m WHERE m.mag_type = {ph_type}"
        ));
        if let Some(min_m) = query.min_magnitude {
            let ph = b.push_bind(SqlBind::Float(min_m));
            b.push_sql(&format!(" AND m.mag_value >= {ph}"));
        }
        if let Some(max_m) = query.max_magnitude {
            let ph = b.push_bind(SqlBind::Float(max_m));
            b.push_sql(&format!(" AND m.mag_value <= {ph}"));
        }
        b.push_sql(" GROUP BY m.event_public_id) AS mm ON mm.event_public_id = e.public_id");
    }

    b.push_sql(" WHERE 1=1");

    if let Some(start_ns) = query.start_time_ns {
        let ph = b.push_bind(SqlBind::Int(start_ns));
        b.push_sql(&format!(" AND e.origin_time_ns >= {ph}"));
    }
    if let Some(end_ns) = query.end_time_ns {
        let ph = b.push_bind(SqlBind::Int(end_ns));
        b.push_sql(&format!(" AND e.origin_time_ns <= {ph}"));
    }

    if let Some(geo) = query.geo {
        let bbox = match geo {
            GeoFilter::BBox(bb) => bb,
            GeoFilter::BCircle(c) => c.outer_bbox(),
        };
        if let Some(min_lat) = bbox.min_lat {
            let ph = b.push_bind(SqlBind::Float(min_lat));
            b.push_sql(&format!(" AND e.latitude >= {ph}"));
        }
        if let Some(max_lat) = bbox.max_lat {
            let ph = b.push_bind(SqlBind::Float(max_lat));
            b.push_sql(&format!(" AND e.latitude <= {ph}"));
        }
        if bbox.crosses_antimeridian() {
            if let (Some(min_lon), Some(max_lon)) = (bbox.min_lon, bbox.max_lon) {
                let ph_min = b.push_bind(SqlBind::Float(min_lon));
                let ph_max = b.push_bind(SqlBind::Float(max_lon));
                b.push_sql(&format!(
                    " AND (e.longitude >= {ph_min} OR e.longitude <= {ph_max})"
                ));
            }
        } else {
            if let Some(min_lon) = bbox.min_lon {
                let ph = b.push_bind(SqlBind::Float(min_lon));
                b.push_sql(&format!(" AND e.longitude >= {ph}"));
            }
            if let Some(max_lon) = bbox.max_lon {
                let ph = b.push_bind(SqlBind::Float(max_lon));
                b.push_sql(&format!(" AND e.longitude <= {ph}"));
            }
        }
    }

    if query.min_depth_km.is_some() || query.max_depth_km.is_some() {
        b.push_sql(" AND e.depth_km IS NOT NULL");
        if let Some(min_d) = query.min_depth_km {
            let ph = b.push_bind(SqlBind::Float(min_d));
            b.push_sql(&format!(" AND e.depth_km >= {ph}"));
        }
        if let Some(max_d) = query.max_depth_km {
            let ph = b.push_bind(SqlBind::Float(max_d));
            b.push_sql(&format!(" AND e.depth_km <= {ph}"));
        }
    }

    if !use_mag_join {
        if let Some(ref mag_type) = query.magnitude_type {
            let ph_type = b.push_bind(SqlBind::Text(mag_type.clone()));
            b.push_sql(&format!(
                " AND EXISTS (SELECT 1 FROM event_magnitudes AS m WHERE m.event_public_id = e.public_id AND m.mag_type = {ph_type}"
            ));
            if let Some(min_m) = query.min_magnitude {
                let ph = b.push_bind(SqlBind::Float(min_m));
                b.push_sql(&format!(" AND m.mag_value >= {ph}"));
            }
            if let Some(max_m) = query.max_magnitude {
                let ph = b.push_bind(SqlBind::Float(max_m));
                b.push_sql(&format!(" AND m.mag_value <= {ph}"));
            }
            b.push_sql(")");
        } else if query.min_magnitude.is_some() || query.max_magnitude.is_some() {
            b.push_sql(" AND e.magnitude IS NOT NULL");
            if let Some(min_m) = query.min_magnitude {
                let ph = b.push_bind(SqlBind::Float(min_m));
                b.push_sql(&format!(" AND e.magnitude >= {ph}"));
            }
            if let Some(max_m) = query.max_magnitude {
                let ph = b.push_bind(SqlBind::Float(max_m));
                b.push_sql(&format!(" AND e.magnitude <= {ph}"));
            }
        }
    }

    if !query.event_types.is_empty() {
        let (include_null, expanded) = expand_event_types(&query.event_types);
        match (include_null, expanded.is_empty()) {
            (true, true) => {
                b.push_sql(" AND (e.event_type IS NULL OR e.event_type = '')");
            }
            (true, false) => {
                b.push_sql(
                    " AND (e.event_type IS NULL OR e.event_type = '' OR LOWER(e.event_type) IN ",
                );
                b.push_in_text(&expanded);
                b.push_sql(")");
            }
            (false, false) => {
                b.push_sql(" AND LOWER(e.event_type) IN ");
                b.push_in_text(&expanded);
            }
            (false, true) => {}
        }
    }

    if !query.catalogs.is_empty() {
        let upper: Vec<String> = query
            .catalogs
            .iter()
            .map(|c| c.to_ascii_uppercase())
            .collect();
        b.push_sql(" AND UPPER(e.catalog) IN ");
        b.push_in_text(&upper);
    }

    if !query.contributors.is_empty() {
        let upper: Vec<String> = query
            .contributors
            .iter()
            .map(|c| c.to_ascii_uppercase())
            .collect();
        b.push_sql(" AND UPPER(e.contributor) IN ");
        b.push_in_text(&upper);
    }

    if let Some(updated_ns) = query.updated_after_ns {
        let ph = b.push_bind(SqlBind::Int(updated_ns));
        b.push_sql(&format!(" AND e.updated_ns > {ph}"));
    }

    // Outer sub-second nanosecond ordering with deterministic null-magnitude placement.
    let sort_mag_col = if use_mag_join {
        "mm.matched_mag"
    } else {
        "e.magnitude"
    };
    let non_null_direct_mag = !use_mag_join
        && query.magnitude_type.is_none()
        && (query.min_magnitude.is_some() || query.max_magnitude.is_some());
    match query.order_by {
        EventOrderBy::TimeDesc => {
            b.push_sql(" ORDER BY e.origin_time_ns DESC, e.public_id ASC");
        }
        EventOrderBy::TimeAsc => {
            b.push_sql(" ORDER BY e.origin_time_ns ASC, e.public_id ASC");
        }
        EventOrderBy::MagnitudeDesc | EventOrderBy::MagnitudeAsc => {
            let dir = match query.order_by {
                EventOrderBy::MagnitudeAsc => "ASC",
                _ => "DESC",
            };
            if non_null_direct_mag {
                b.push_sql(&format!(
                    " ORDER BY e.magnitude {dir}, e.origin_time_ns DESC, e.public_id ASC"
                ));
            } else {
                b.push_sql(&format!(
                    " ORDER BY CASE WHEN {sort_mag_col} IS NULL THEN 1 ELSE 0 END ASC, \
                     {sort_mag_col} {dir}, e.origin_time_ns DESC, e.public_id ASC"
                ));
            }
        }
    }

    if apply_pagination {
        let cap = effective_fetch_cap(query);
        let offset_i64 = i64::try_from(query.offset).unwrap_or(i64::MAX);
        match (cap, offset_i64 > 0, dialect) {
            (Some(lim), true, _) => {
                let ph_lim = b.push_bind(SqlBind::Int(lim));
                let ph_off = b.push_bind(SqlBind::Int(offset_i64));
                b.push_sql(&format!(" LIMIT {ph_lim} OFFSET {ph_off}"));
            }
            (Some(lim), false, _) => {
                let ph_lim = b.push_bind(SqlBind::Int(lim));
                b.push_sql(&format!(" LIMIT {ph_lim}"));
            }
            (None, true, Dialect::Postgres) => {
                let ph_off = b.push_bind(SqlBind::Int(offset_i64));
                b.push_sql(&format!(" OFFSET {ph_off}"));
            }
            (None, true, Dialect::Sqlite | Dialect::MySql) => {
                // Bind signed i64::MAX (never u64::MAX) to avoid SQLite signed integer wrap.
                let ph_lim = b.push_bind(SqlBind::Int(i64::MAX));
                let ph_off = b.push_bind(SqlBind::Int(offset_i64));
                b.push_sql(&format!(" LIMIT {ph_lim} OFFSET {ph_off}"));
            }
            (None, false, _) => {}
        }
    }

    b
}

async fn fetch_sqlite_events(
    pool: &SqlitePool,
    sql: &str,
    binds: &[SqlBind],
    include_xml: bool,
) -> Result<Vec<EventRecord>, EventError> {
    let mut q = sqlx::query(sql);
    for bind in binds {
        q = match bind {
            SqlBind::Text(v) => q.bind(v),
            SqlBind::Int(v) => q.bind(*v),
            SqlBind::Float(v) => q.bind(*v),
        };
    }
    let rows = q
        .fetch_all(pool)
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;
    rows.into_iter()
        .map(|r| row_to_event_sqlite(r, include_xml))
        .collect()
}

async fn fetch_postgres_events(
    pool: &PgPool,
    sql: &str,
    binds: &[SqlBind],
    include_xml: bool,
) -> Result<Vec<EventRecord>, EventError> {
    let mut q = sqlx::query(sql);
    for bind in binds {
        q = match bind {
            SqlBind::Text(v) => q.bind(v),
            SqlBind::Int(v) => q.bind(*v),
            SqlBind::Float(v) => q.bind(*v),
        };
    }
    let rows = q
        .fetch_all(pool)
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;
    rows.into_iter()
        .map(|r| row_to_event_postgres(r, include_xml))
        .collect()
}

async fn fetch_mysql_events(
    pool: &MySqlPool,
    sql: &str,
    binds: &[SqlBind],
    include_xml: bool,
) -> Result<Vec<EventRecord>, EventError> {
    let mut q = sqlx::query(sql);
    for bind in binds {
        q = match bind {
            SqlBind::Text(v) => q.bind(v),
            SqlBind::Int(v) => q.bind(*v),
            SqlBind::Float(v) => q.bind(*v),
        };
    }
    let rows = q
        .fetch_all(pool)
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;
    rows.into_iter()
        .map(|r| row_to_event_mysql(r, include_xml))
        .collect()
}

fn row_to_event_sqlite(
    r: sqlx::sqlite::SqliteRow,
    include_xml: bool,
) -> Result<EventRecord, EventError> {
    let map_err = |e: sqlx::Error| EventError::Database(e.to_string());
    Ok(EventRecord {
        public_id: r.try_get(0).map_err(map_err)?,
        preferred_origin_id: r.try_get(1).map_err(map_err)?,
        preferred_magnitude_id: r.try_get(2).map_err(map_err)?,
        preferred_focal_mechanism_id: r.try_get(3).map_err(map_err)?,
        catalog: r.try_get(4).map_err(map_err)?,
        contributor: r.try_get(5).map_err(map_err)?,
        event_type: r.try_get(6).map_err(map_err)?,
        origin_time_ns: r.try_get(7).map_err(map_err)?,
        latitude: r.try_get(8).map_err(map_err)?,
        longitude: r.try_get(9).map_err(map_err)?,
        depth_km: r.try_get(10).map_err(map_err)?,
        magnitude: r.try_get(11).map_err(map_err)?,
        mag_type: r.try_get(12).map_err(map_err)?,
        mag_author: r.try_get(13).map_err(map_err)?,
        author: r.try_get(14).map_err(map_err)?,
        region_name: r.try_get(15).map_err(map_err)?,
        updated_ns: r.try_get(16).map_err(map_err)?,
        origin_count: r.try_get(17).map_err(map_err)?,
        magnitude_count: r.try_get(18).map_err(map_err)?,
        arrival_count: r.try_get(19).map_err(map_err)?,
        quakeml_event_xml: if include_xml {
            r.try_get(20).map_err(map_err)?
        } else {
            String::new()
        },
        magnitudes: Vec::new(),
    })
}

fn row_to_event_postgres(
    r: sqlx::postgres::PgRow,
    include_xml: bool,
) -> Result<EventRecord, EventError> {
    let map_err = |e: sqlx::Error| EventError::Database(e.to_string());
    Ok(EventRecord {
        public_id: r.try_get(0).map_err(map_err)?,
        preferred_origin_id: r.try_get(1).map_err(map_err)?,
        preferred_magnitude_id: r.try_get(2).map_err(map_err)?,
        preferred_focal_mechanism_id: r.try_get(3).map_err(map_err)?,
        catalog: r.try_get(4).map_err(map_err)?,
        contributor: r.try_get(5).map_err(map_err)?,
        event_type: r.try_get(6).map_err(map_err)?,
        origin_time_ns: r.try_get(7).map_err(map_err)?,
        latitude: r.try_get(8).map_err(map_err)?,
        longitude: r.try_get(9).map_err(map_err)?,
        depth_km: r.try_get(10).map_err(map_err)?,
        magnitude: r.try_get(11).map_err(map_err)?,
        mag_type: r.try_get(12).map_err(map_err)?,
        mag_author: r.try_get(13).map_err(map_err)?,
        author: r.try_get(14).map_err(map_err)?,
        region_name: r.try_get(15).map_err(map_err)?,
        updated_ns: r.try_get(16).map_err(map_err)?,
        origin_count: r.try_get(17).map_err(map_err)?,
        magnitude_count: r.try_get(18).map_err(map_err)?,
        arrival_count: r.try_get(19).map_err(map_err)?,
        quakeml_event_xml: if include_xml {
            r.try_get(20).map_err(map_err)?
        } else {
            String::new()
        },
        magnitudes: Vec::new(),
    })
}

fn row_to_event_mysql(
    r: sqlx::mysql::MySqlRow,
    include_xml: bool,
) -> Result<EventRecord, EventError> {
    let map_err = |e: sqlx::Error| EventError::Database(e.to_string());
    Ok(EventRecord {
        public_id: r.try_get(0).map_err(map_err)?,
        preferred_origin_id: r.try_get(1).map_err(map_err)?,
        preferred_magnitude_id: r.try_get(2).map_err(map_err)?,
        preferred_focal_mechanism_id: r.try_get(3).map_err(map_err)?,
        catalog: r.try_get(4).map_err(map_err)?,
        contributor: r.try_get(5).map_err(map_err)?,
        event_type: r.try_get(6).map_err(map_err)?,
        origin_time_ns: r.try_get(7).map_err(map_err)?,
        latitude: r.try_get(8).map_err(map_err)?,
        longitude: r.try_get(9).map_err(map_err)?,
        depth_km: r.try_get(10).map_err(map_err)?,
        magnitude: r.try_get(11).map_err(map_err)?,
        mag_type: r.try_get(12).map_err(map_err)?,
        mag_author: r.try_get(13).map_err(map_err)?,
        author: r.try_get(14).map_err(map_err)?,
        region_name: r.try_get(15).map_err(map_err)?,
        updated_ns: r.try_get(16).map_err(map_err)?,
        origin_count: r.try_get(17).map_err(map_err)?,
        magnitude_count: r.try_get(18).map_err(map_err)?,
        arrival_count: r.try_get(19).map_err(map_err)?,
        quakeml_event_xml: if include_xml {
            r.try_get(20).map_err(map_err)?
        } else {
            String::new()
        },
        magnitudes: Vec::new(),
    })
}

fn effective_magnitudes(ev: &EventRecord) -> Vec<EventMagnitudeRecord> {
    if !ev.magnitudes.is_empty() {
        return ev.magnitudes.clone();
    }
    if let (Some(val), Some(mtype)) = (ev.magnitude, ev.mag_type.as_ref()) {
        return vec![EventMagnitudeRecord {
            public_id: ev
                .preferred_magnitude_id
                .clone()
                .unwrap_or_else(|| format!("{}/mag/preferred", ev.public_id)),
            origin_id: ev.preferred_origin_id.clone(),
            mag_type: mtype.clone(),
            value: val,
            author: ev.mag_author.clone(),
            is_preferred: true,
        }];
    }
    Vec::new()
}

async fn upsert_sqlite(pool: &SqlitePool, events: &[EventRecord]) -> Result<usize, EventError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;

    for ev in events {
        sqlx::query(SQLITE_UPSERT_EVENT)
            .bind(&ev.public_id)
            .bind(&ev.preferred_origin_id)
            .bind(&ev.preferred_magnitude_id)
            .bind(&ev.preferred_focal_mechanism_id)
            .bind(&ev.catalog)
            .bind(&ev.contributor)
            .bind(&ev.event_type)
            .bind(ev.origin_time_ns)
            .bind(ev.latitude)
            .bind(ev.longitude)
            .bind(ev.depth_km)
            .bind(ev.magnitude)
            .bind(&ev.mag_type)
            .bind(&ev.mag_author)
            .bind(&ev.author)
            .bind(&ev.region_name)
            .bind(ev.updated_ns)
            .bind(ev.origin_count)
            .bind(ev.magnitude_count)
            .bind(ev.arrival_count)
            .bind(&ev.quakeml_event_xml)
            .execute(&mut *tx)
            .await
            .map_err(|e| EventError::Database(e.to_string()))?;

        sqlx::query("DELETE FROM event_magnitudes WHERE event_public_id = ?")
            .bind(&ev.public_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| EventError::Database(e.to_string()))?;

        for mag in effective_magnitudes(ev) {
            sqlx::query(SQLITE_INSERT_MAG)
                .bind(&ev.public_id)
                .bind(&mag.public_id)
                .bind(&mag.origin_id)
                .bind(&mag.mag_type)
                .bind(mag.value)
                .bind(&mag.author)
                .bind(i32::from(mag.is_preferred))
                .execute(&mut *tx)
                .await
                .map_err(|e| EventError::Database(e.to_string()))?;
        }
    }

    tx.commit()
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;
    Ok(events.len())
}

async fn upsert_postgres(pool: &PgPool, events: &[EventRecord]) -> Result<usize, EventError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;

    for ev in events {
        sqlx::query(POSTGRES_UPSERT_EVENT)
            .bind(&ev.public_id)
            .bind(&ev.preferred_origin_id)
            .bind(&ev.preferred_magnitude_id)
            .bind(&ev.preferred_focal_mechanism_id)
            .bind(&ev.catalog)
            .bind(&ev.contributor)
            .bind(&ev.event_type)
            .bind(ev.origin_time_ns)
            .bind(ev.latitude)
            .bind(ev.longitude)
            .bind(ev.depth_km)
            .bind(ev.magnitude)
            .bind(&ev.mag_type)
            .bind(&ev.mag_author)
            .bind(&ev.author)
            .bind(&ev.region_name)
            .bind(ev.updated_ns)
            .bind(ev.origin_count)
            .bind(ev.magnitude_count)
            .bind(ev.arrival_count)
            .bind(&ev.quakeml_event_xml)
            .execute(&mut *tx)
            .await
            .map_err(|e| EventError::Database(e.to_string()))?;

        sqlx::query("DELETE FROM event_magnitudes WHERE event_public_id = $1")
            .bind(&ev.public_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| EventError::Database(e.to_string()))?;

        for mag in effective_magnitudes(ev) {
            sqlx::query(POSTGRES_INSERT_MAG)
                .bind(&ev.public_id)
                .bind(&mag.public_id)
                .bind(&mag.origin_id)
                .bind(&mag.mag_type)
                .bind(mag.value)
                .bind(&mag.author)
                .bind(i32::from(mag.is_preferred))
                .execute(&mut *tx)
                .await
                .map_err(|e| EventError::Database(e.to_string()))?;
        }
    }

    tx.commit()
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;
    Ok(events.len())
}

async fn upsert_mysql(pool: &MySqlPool, events: &[EventRecord]) -> Result<usize, EventError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;

    for ev in events {
        sqlx::query(MYSQL_UPSERT_EVENT)
            .bind(&ev.public_id)
            .bind(&ev.preferred_origin_id)
            .bind(&ev.preferred_magnitude_id)
            .bind(&ev.preferred_focal_mechanism_id)
            .bind(&ev.catalog)
            .bind(&ev.contributor)
            .bind(&ev.event_type)
            .bind(ev.origin_time_ns)
            .bind(ev.latitude)
            .bind(ev.longitude)
            .bind(ev.depth_km)
            .bind(ev.magnitude)
            .bind(&ev.mag_type)
            .bind(&ev.mag_author)
            .bind(&ev.author)
            .bind(&ev.region_name)
            .bind(ev.updated_ns)
            .bind(ev.origin_count)
            .bind(ev.magnitude_count)
            .bind(ev.arrival_count)
            .bind(&ev.quakeml_event_xml)
            .execute(&mut *tx)
            .await
            .map_err(|e| EventError::Database(e.to_string()))?;

        sqlx::query("DELETE FROM event_magnitudes WHERE event_public_id = ?")
            .bind(&ev.public_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| EventError::Database(e.to_string()))?;

        for mag in effective_magnitudes(ev) {
            sqlx::query(MYSQL_INSERT_MAG)
                .bind(&ev.public_id)
                .bind(&mag.public_id)
                .bind(&mag.origin_id)
                .bind(&mag.mag_type)
                .bind(mag.value)
                .bind(&mag.author)
                .bind(i32::from(mag.is_preferred))
                .execute(&mut *tx)
                .await
                .map_err(|e| EventError::Database(e.to_string()))?;
        }
    }

    tx.commit()
        .await
        .map_err(|e| EventError::Database(e.to_string()))?;
    Ok(events.len())
}

const SQLITE_MIGRATIONS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS events (
        public_id TEXT PRIMARY KEY,
        preferred_origin_id TEXT,
        preferred_magnitude_id TEXT,
        preferred_focal_mechanism_id TEXT,
        catalog TEXT NOT NULL DEFAULT '',
        contributor TEXT NOT NULL DEFAULT '',
        event_type TEXT,
        origin_time_ns INTEGER NOT NULL,
        latitude REAL NOT NULL,
        longitude REAL NOT NULL,
        depth_km REAL,
        magnitude REAL,
        mag_type TEXT,
        mag_author TEXT NOT NULL DEFAULT '',
        author TEXT NOT NULL DEFAULT '',
        region_name TEXT NOT NULL DEFAULT '',
        updated_ns INTEGER NOT NULL,
        origin_count INTEGER NOT NULL DEFAULT 0,
        magnitude_count INTEGER NOT NULL DEFAULT 0,
        arrival_count INTEGER NOT NULL DEFAULT 0,
        quakeml_event_xml TEXT NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS event_magnitudes (
        event_public_id TEXT NOT NULL,
        mag_public_id TEXT NOT NULL,
        origin_id TEXT,
        mag_type TEXT NOT NULL,
        mag_value REAL NOT NULL,
        mag_author TEXT NOT NULL DEFAULT '',
        is_preferred INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (event_public_id, mag_public_id)
    )",
    "CREATE INDEX IF NOT EXISTS idx_events_origin_time ON events (origin_time_ns)",
    "CREATE INDEX IF NOT EXISTS idx_events_lat_lon ON events (latitude, longitude)",
    "CREATE INDEX IF NOT EXISTS idx_events_magnitude ON events (magnitude)",
    "CREATE INDEX IF NOT EXISTS idx_events_updated ON events (updated_ns)",
    "CREATE INDEX IF NOT EXISTS idx_events_catalog ON events (catalog)",
    "CREATE INDEX IF NOT EXISTS idx_events_contributor ON events (contributor)",
    "CREATE INDEX IF NOT EXISTS idx_event_mags_type_val ON event_magnitudes (mag_type, mag_value)",
];

const POSTGRES_MIGRATIONS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS events (
        public_id TEXT PRIMARY KEY,
        preferred_origin_id TEXT,
        preferred_magnitude_id TEXT,
        preferred_focal_mechanism_id TEXT,
        catalog TEXT NOT NULL DEFAULT '',
        contributor TEXT NOT NULL DEFAULT '',
        event_type TEXT,
        origin_time_ns BIGINT NOT NULL,
        latitude DOUBLE PRECISION NOT NULL,
        longitude DOUBLE PRECISION NOT NULL,
        depth_km DOUBLE PRECISION,
        magnitude DOUBLE PRECISION,
        mag_type TEXT,
        mag_author TEXT NOT NULL DEFAULT '',
        author TEXT NOT NULL DEFAULT '',
        region_name TEXT NOT NULL DEFAULT '',
        updated_ns BIGINT NOT NULL,
        origin_count INTEGER NOT NULL DEFAULT 0,
        magnitude_count INTEGER NOT NULL DEFAULT 0,
        arrival_count INTEGER NOT NULL DEFAULT 0,
        quakeml_event_xml TEXT NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS event_magnitudes (
        event_public_id TEXT NOT NULL,
        mag_public_id TEXT NOT NULL,
        origin_id TEXT,
        mag_type TEXT NOT NULL,
        mag_value DOUBLE PRECISION NOT NULL,
        mag_author TEXT NOT NULL DEFAULT '',
        is_preferred INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (event_public_id, mag_public_id)
    )",
    "CREATE INDEX IF NOT EXISTS idx_events_origin_time ON events (origin_time_ns)",
    "CREATE INDEX IF NOT EXISTS idx_events_lat_lon ON events (latitude, longitude)",
    "CREATE INDEX IF NOT EXISTS idx_events_magnitude ON events (magnitude)",
    "CREATE INDEX IF NOT EXISTS idx_events_updated ON events (updated_ns)",
    "CREATE INDEX IF NOT EXISTS idx_events_catalog ON events (catalog)",
    "CREATE INDEX IF NOT EXISTS idx_events_contributor ON events (contributor)",
    "CREATE INDEX IF NOT EXISTS idx_event_mags_type_val ON event_magnitudes (mag_type, mag_value)",
];

const MYSQL_MIGRATIONS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS events (
        public_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY,
        preferred_origin_id VARCHAR(255),
        preferred_magnitude_id VARCHAR(255),
        preferred_focal_mechanism_id VARCHAR(255),
        catalog VARCHAR(255) NOT NULL DEFAULT '',
        contributor VARCHAR(255) NOT NULL DEFAULT '',
        event_type VARCHAR(128),
        origin_time_ns BIGINT NOT NULL,
        latitude DOUBLE NOT NULL,
        longitude DOUBLE NOT NULL,
        depth_km DOUBLE,
        magnitude DOUBLE,
        mag_type VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
        mag_author VARCHAR(255) NOT NULL DEFAULT '',
        author VARCHAR(255) NOT NULL DEFAULT '',
        region_name TEXT NOT NULL,
        updated_ns BIGINT NOT NULL,
        origin_count INT NOT NULL DEFAULT 0,
        magnitude_count INT NOT NULL DEFAULT 0,
        arrival_count INT NOT NULL DEFAULT 0,
        quakeml_event_xml LONGTEXT NOT NULL,
        INDEX idx_events_origin_time (origin_time_ns),
        INDEX idx_events_lat_lon (latitude, longitude),
        INDEX idx_events_magnitude (magnitude),
        INDEX idx_events_updated (updated_ns),
        INDEX idx_events_catalog (catalog),
        INDEX idx_events_contributor (contributor)
    )",
    "CREATE TABLE IF NOT EXISTS event_magnitudes (
        event_public_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        mag_public_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        origin_id VARCHAR(255),
        mag_type VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        mag_value DOUBLE NOT NULL,
        mag_author VARCHAR(255) NOT NULL DEFAULT '',
        is_preferred INT NOT NULL DEFAULT 0,
        PRIMARY KEY (event_public_id, mag_public_id),
        INDEX idx_event_mags_type_val (mag_type, mag_value)
    )",
];

const SQLITE_UPSERT_EVENT: &str = "INSERT INTO events (
    public_id, preferred_origin_id, preferred_magnitude_id, preferred_focal_mechanism_id,
    catalog, contributor, event_type, origin_time_ns, latitude, longitude, depth_km,
    magnitude, mag_type, mag_author, author, region_name, updated_ns,
    origin_count, magnitude_count, arrival_count, quakeml_event_xml
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(public_id) DO UPDATE SET
    preferred_origin_id = excluded.preferred_origin_id,
    preferred_magnitude_id = excluded.preferred_magnitude_id,
    preferred_focal_mechanism_id = excluded.preferred_focal_mechanism_id,
    catalog = excluded.catalog,
    contributor = excluded.contributor,
    event_type = excluded.event_type,
    origin_time_ns = excluded.origin_time_ns,
    latitude = excluded.latitude,
    longitude = excluded.longitude,
    depth_km = excluded.depth_km,
    magnitude = excluded.magnitude,
    mag_type = excluded.mag_type,
    mag_author = excluded.mag_author,
    author = excluded.author,
    region_name = excluded.region_name,
    updated_ns = excluded.updated_ns,
    origin_count = excluded.origin_count,
    magnitude_count = excluded.magnitude_count,
    arrival_count = excluded.arrival_count,
    quakeml_event_xml = excluded.quakeml_event_xml";

const SQLITE_INSERT_MAG: &str = "INSERT OR REPLACE INTO event_magnitudes (
    event_public_id, mag_public_id, origin_id, mag_type, mag_value, mag_author, is_preferred
) VALUES (?, ?, ?, ?, ?, ?, ?)";

const POSTGRES_UPSERT_EVENT: &str = "INSERT INTO events (
    public_id, preferred_origin_id, preferred_magnitude_id, preferred_focal_mechanism_id,
    catalog, contributor, event_type, origin_time_ns, latitude, longitude, depth_km,
    magnitude, mag_type, mag_author, author, region_name, updated_ns,
    origin_count, magnitude_count, arrival_count, quakeml_event_xml
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
ON CONFLICT(public_id) DO UPDATE SET
    preferred_origin_id = EXCLUDED.preferred_origin_id,
    preferred_magnitude_id = EXCLUDED.preferred_magnitude_id,
    preferred_focal_mechanism_id = EXCLUDED.preferred_focal_mechanism_id,
    catalog = EXCLUDED.catalog,
    contributor = EXCLUDED.contributor,
    event_type = EXCLUDED.event_type,
    origin_time_ns = EXCLUDED.origin_time_ns,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    depth_km = EXCLUDED.depth_km,
    magnitude = EXCLUDED.magnitude,
    mag_type = EXCLUDED.mag_type,
    mag_author = EXCLUDED.mag_author,
    author = EXCLUDED.author,
    region_name = EXCLUDED.region_name,
    updated_ns = EXCLUDED.updated_ns,
    origin_count = EXCLUDED.origin_count,
    magnitude_count = EXCLUDED.magnitude_count,
    arrival_count = EXCLUDED.arrival_count,
    quakeml_event_xml = EXCLUDED.quakeml_event_xml";

const POSTGRES_INSERT_MAG: &str = "INSERT INTO event_magnitudes (
    event_public_id, mag_public_id, origin_id, mag_type, mag_value, mag_author, is_preferred
) VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT(event_public_id, mag_public_id) DO UPDATE SET
    origin_id = EXCLUDED.origin_id,
    mag_type = EXCLUDED.mag_type,
    mag_value = EXCLUDED.mag_value,
    mag_author = EXCLUDED.mag_author,
    is_preferred = EXCLUDED.is_preferred";

const MYSQL_UPSERT_EVENT: &str = "INSERT INTO events (
    public_id, preferred_origin_id, preferred_magnitude_id, preferred_focal_mechanism_id,
    catalog, contributor, event_type, origin_time_ns, latitude, longitude, depth_km,
    magnitude, mag_type, mag_author, author, region_name, updated_ns,
    origin_count, magnitude_count, arrival_count, quakeml_event_xml
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
    preferred_origin_id = VALUES(preferred_origin_id),
    preferred_magnitude_id = VALUES(preferred_magnitude_id),
    preferred_focal_mechanism_id = VALUES(preferred_focal_mechanism_id),
    catalog = VALUES(catalog),
    contributor = VALUES(contributor),
    event_type = VALUES(event_type),
    origin_time_ns = VALUES(origin_time_ns),
    latitude = VALUES(latitude),
    longitude = VALUES(longitude),
    depth_km = VALUES(depth_km),
    magnitude = VALUES(magnitude),
    mag_type = VALUES(mag_type),
    mag_author = VALUES(mag_author),
    author = VALUES(author),
    region_name = VALUES(region_name),
    updated_ns = VALUES(updated_ns),
    origin_count = VALUES(origin_count),
    magnitude_count = VALUES(magnitude_count),
    arrival_count = VALUES(arrival_count),
    quakeml_event_xml = VALUES(quakeml_event_xml)";

const MYSQL_INSERT_MAG: &str = "INSERT INTO event_magnitudes (
    event_public_id, mag_public_id, origin_id, mag_type, mag_value, mag_author, is_preferred
) VALUES (?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
    origin_id = VALUES(origin_id),
    mag_type = VALUES(mag_type),
    mag_value = VALUES(mag_value),
    mag_author = VALUES(mag_author),
    is_preferred = VALUES(is_preferred)";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pagination_without_limit_uses_i64_max_on_sqlite_and_mysql_and_bare_offset_on_postgres() {
        let q = EventQuery {
            max_results: 0,
            limit: None,
            offset: 5,
            ..EventQuery::default()
        };

        let sqlite = build_select_sql(Dialect::Sqlite, &q, true);
        assert!(sqlite.sql.ends_with(" LIMIT ? OFFSET ?"));
        assert!(matches!(
            sqlite.binds.as_slice(),
            [SqlBind::Int(i64::MAX), SqlBind::Int(5)]
        ));

        let mysql = build_select_sql(Dialect::MySql, &q, true);
        assert!(mysql.sql.ends_with(" LIMIT ? OFFSET ?"));
        assert!(matches!(
            mysql.binds.as_slice(),
            [SqlBind::Int(i64::MAX), SqlBind::Int(5)]
        ));

        let pg = build_select_sql(Dialect::Postgres, &q, true);
        assert!(pg.sql.ends_with(" OFFSET $1"));
        assert!(!pg.sql.contains(" LIMIT "));
        assert!(matches!(pg.binds.as_slice(), [SqlBind::Int(5)]));
    }

    #[test]
    fn mysql_migrations_enforce_utf8mb4_bin_collation_on_case_sensitive_columns() {
        let events_ddl = MYSQL_MIGRATIONS[0];
        let mags_ddl = MYSQL_MIGRATIONS[1];
        assert!(
            events_ddl.contains("public_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        );
        assert!(
            events_ddl.contains("mag_type VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        );
        assert!(
            mags_ddl
                .contains("event_public_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        );
        assert!(
            mags_ddl
                .contains("mag_public_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        );
        assert!(
            mags_ddl.contains("mag_type VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        );
    }

    #[test]
    fn magnitude_orderby_with_magnitudetype_sorts_by_matched_magnitude() {
        let q_desc = EventQuery {
            magnitude_type: Some("Mw".to_string()),
            min_magnitude: Some(5.0),
            max_magnitude: Some(7.0),
            order_by: EventOrderBy::MagnitudeDesc,
            ..EventQuery::default()
        };
        let pg = build_select_sql(Dialect::Postgres, &q_desc, false);
        assert!(
            pg.sql
                .contains("INNER JOIN (SELECT m.event_public_id, MAX(m.mag_value) AS matched_mag")
        );
        assert!(
            pg.sql
                .contains("WHERE m.mag_type = $1 AND m.mag_value >= $2 AND m.mag_value <= $3")
        );
        assert!(pg.sql.contains(
            "CASE WHEN mm.matched_mag IS NULL THEN 1 ELSE 0 END ASC, mm.matched_mag DESC"
        ));

        let q_asc = EventQuery {
            magnitude_type: Some("Mw".to_string()),
            order_by: EventOrderBy::MagnitudeAsc,
            ..EventQuery::default()
        };
        let sqlite = build_select_sql(Dialect::Sqlite, &q_asc, false);
        assert!(
            sqlite
                .sql
                .contains("INNER JOIN (SELECT m.event_public_id, MIN(m.mag_value) AS matched_mag")
        );
        assert!(sqlite.sql.contains(
            "CASE WHEN mm.matched_mag IS NULL THEN 1 ELSE 0 END ASC, mm.matched_mag ASC"
        ));
    }

    #[test]
    fn select_sql_conditionally_projects_quakeml_event_xml_across_dialects() {
        let filtered_with_xml = EventQuery {
            min_magnitude: Some(4.0),
            include_xml: true,
            ..EventQuery::default()
        };
        let filtered_no_xml = EventQuery {
            include_xml: false,
            ..filtered_with_xml.clone()
        };
        let ids_with_xml = EventQuery {
            event_ids: vec!["smi:org.example/event/1".to_string()],
            include_xml: true,
            ..EventQuery::default()
        };
        let ids_no_xml = EventQuery {
            include_xml: false,
            ..ids_with_xml.clone()
        };

        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::MySql] {
            let built_filtered_xml = build_select_sql(dialect, &filtered_with_xml, true);
            assert!(built_filtered_xml.sql.contains("e.quakeml_event_xml"));

            let built_filtered_no_xml = build_select_sql(dialect, &filtered_no_xml, true);
            assert!(!built_filtered_no_xml.sql.contains("quakeml_event_xml"));
            assert!(
                built_filtered_no_xml
                    .sql
                    .contains("e.arrival_count FROM events AS e")
            );

            let built_ids_xml = build_select_sql(dialect, &ids_with_xml, true);
            assert!(built_ids_xml.sql.contains("e.quakeml_event_xml"));

            let built_ids_no_xml = build_select_sql(dialect, &ids_no_xml, true);
            assert!(!built_ids_no_xml.sql.contains("quakeml_event_xml"));
            assert!(
                built_ids_no_xml
                    .sql
                    .contains("e.arrival_count FROM events AS e")
            );
        }
    }

    #[tokio::test]
    async fn query_events_with_include_xml_false_omits_xml_and_preserves_metadata() {
        let driver = SqlEventDriver::connect("sqlite::memory:").await.unwrap();
        let sample = EventRecord {
            public_id: "smi:org.example/event/ev-1".to_string(),
            preferred_origin_id: Some("smi:org.example/origin/o-1".to_string()),
            preferred_magnitude_id: Some("smi:org.example/mag/m-1".to_string()),
            preferred_focal_mechanism_id: Some("smi:org.example/fm/1".to_string()),
            catalog: "JMA".to_string(),
            contributor: "GFZ".to_string(),
            event_type: Some("earthquake".to_string()),
            origin_time_ns: 1_700_000_000_123_456_789,
            latitude: 38.1,
            longitude: 142.5,
            depth_km: Some(35.0),
            magnitude: Some(5.2),
            mag_type: Some("ML".to_string()),
            mag_author: "scmag@gfz".to_string(),
            author: "scevent@gfz".to_string(),
            region_name: "NEAR EAST COAST OF HONSHU".to_string(),
            updated_ns: 1_700_000_010_000_000_000,
            origin_count: 2,
            magnitude_count: 3,
            arrival_count: 14,
            quakeml_event_xml: "<event publicID=\"smi:org.example/event/ev-1\"/>".to_string(),
            magnitudes: Vec::new(),
        };
        driver
            .upsert_events(std::slice::from_ref(&sample))
            .await
            .unwrap();

        let no_xml_rows = driver
            .query_events(&EventQuery {
                include_xml: false,
                ..EventQuery::default()
            })
            .await
            .unwrap();
        assert_eq!(no_xml_rows.len(), 1);
        let got = &no_xml_rows[0];
        assert!(got.quakeml_event_xml.is_empty());
        assert_eq!(got.public_id, sample.public_id);
        assert_eq!(got.preferred_origin_id, sample.preferred_origin_id);
        assert_eq!(got.preferred_magnitude_id, sample.preferred_magnitude_id);
        assert_eq!(
            got.preferred_focal_mechanism_id,
            sample.preferred_focal_mechanism_id
        );
        assert_eq!(got.catalog, sample.catalog);
        assert_eq!(got.contributor, sample.contributor);
        assert_eq!(got.event_type, sample.event_type);
        assert_eq!(got.origin_time_ns, sample.origin_time_ns);
        assert_eq!(got.latitude, sample.latitude);
        assert_eq!(got.longitude, sample.longitude);
        assert_eq!(got.depth_km, sample.depth_km);
        assert_eq!(got.magnitude, sample.magnitude);
        assert_eq!(got.mag_type, sample.mag_type);
        assert_eq!(got.mag_author, sample.mag_author);
        assert_eq!(got.author, sample.author);
        assert_eq!(got.region_name, sample.region_name);
        assert_eq!(got.updated_ns, sample.updated_ns);
        assert_eq!(got.origin_count, sample.origin_count);
        assert_eq!(got.magnitude_count, sample.magnitude_count);
        assert_eq!(got.arrival_count, sample.arrival_count);

        let id_no_xml_rows = driver
            .query_events(&EventQuery {
                event_ids: vec![sample.public_id.clone()],
                include_xml: false,
                ..EventQuery::default()
            })
            .await
            .unwrap();
        assert_eq!(id_no_xml_rows.len(), 1);
        assert!(id_no_xml_rows[0].quakeml_event_xml.is_empty());

        let xml_rows = driver.query_events(&EventQuery::default()).await.unwrap();
        assert_eq!(xml_rows.len(), 1);
        assert_eq!(xml_rows[0].quakeml_event_xml, sample.quakeml_event_xml);
    }

    #[test]
    fn magnitude_orderby_with_bounds_and_no_mag_type_uses_direct_sort_across_dialects() {
        let min_only_desc = EventQuery {
            min_magnitude: Some(4.0),
            order_by: EventOrderBy::MagnitudeDesc,
            ..EventQuery::default()
        };
        let max_only_asc = EventQuery {
            max_magnitude: Some(6.5),
            order_by: EventOrderBy::MagnitudeAsc,
            ..EventQuery::default()
        };

        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::MySql] {
            let built_desc = build_select_sql(dialect, &min_only_desc, true);
            assert!(!built_desc.sql.contains("CASE WHEN"));
            assert!(
                built_desc
                    .sql
                    .contains("ORDER BY e.magnitude DESC, e.origin_time_ns DESC, e.public_id ASC")
            );

            let built_asc = build_select_sql(dialect, &max_only_asc, true);
            assert!(!built_asc.sql.contains("CASE WHEN"));
            assert!(
                built_asc
                    .sql
                    .contains("ORDER BY e.magnitude ASC, e.origin_time_ns DESC, e.public_id ASC")
            );
        }
    }

    #[test]
    fn magnitude_orderby_without_bounds_retains_case_when_nulls_last() {
        for order_by in [EventOrderBy::MagnitudeDesc, EventOrderBy::MagnitudeAsc] {
            let q = EventQuery {
                order_by,
                ..EventQuery::default()
            };
            for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::MySql] {
                let built = build_select_sql(dialect, &q, true);
                assert!(
                    built
                        .sql
                        .contains("ORDER BY CASE WHEN e.magnitude IS NULL THEN 1 ELSE 0 END ASC")
                );
            }
        }
    }

    #[tokio::test]
    async fn sqlite_magnitude_sort_uses_index_and_preserves_nulls_last() {
        let driver = SqlEventDriver::connect("sqlite::memory:").await.unwrap();
        let make_ev = |id: &str, time_ns: i64, mag: Option<f64>| EventRecord {
            public_id: id.to_string(),
            preferred_origin_id: None,
            preferred_magnitude_id: None,
            preferred_focal_mechanism_id: None,
            catalog: String::new(),
            contributor: String::new(),
            event_type: None,
            origin_time_ns: time_ns,
            latitude: 38.0,
            longitude: 142.0,
            depth_km: None,
            magnitude: mag,
            mag_type: mag.map(|_| "Mw".to_string()),
            mag_author: String::new(),
            author: String::new(),
            region_name: String::new(),
            updated_ns: time_ns,
            origin_count: 1,
            magnitude_count: i32::from(mag.is_some()),
            arrival_count: 0,
            quakeml_event_xml: format!("<event publicID=\"{id}\"/>"),
            magnitudes: Vec::new(),
        };

        driver
            .upsert_events(&[
                make_ev("ev-null-old", 100, None),
                make_ev("ev-null-new", 200, None),
                make_ev("ev-3.5", 300, Some(3.5)),
                make_ev("ev-5.0-a", 400, Some(5.0)),
                make_ev("ev-5.0-b", 500, Some(5.0)),
                make_ev("ev-6.2", 250, Some(6.2)),
            ])
            .await
            .unwrap();

        let q_bounded = EventQuery {
            min_magnitude: Some(4.0),
            order_by: EventOrderBy::MagnitudeDesc,
            include_xml: false,
            ..EventQuery::default()
        };
        let built = build_select_sql(Dialect::Sqlite, &q_bounded, true);
        assert!(!built.sql.contains("CASE WHEN"));

        let SqlBackend::Sqlite(ref pool) = driver.backend else {
            panic!("expected sqlite backend");
        };
        let explain_sql = format!("EXPLAIN QUERY PLAN {}", built.sql);
        let mut eqp = sqlx::query(&explain_sql);
        for bind in &built.binds {
            eqp = match bind {
                SqlBind::Text(v) => eqp.bind(v),
                SqlBind::Int(v) => eqp.bind(*v),
                SqlBind::Float(v) => eqp.bind(*v),
            };
        }
        let plan_rows = eqp.fetch_all(pool).await.unwrap();
        let plan_details: Vec<String> = plan_rows
            .into_iter()
            .map(|r| r.try_get::<String, _>(3).unwrap())
            .collect();
        let plan_text = plan_details.join("\n");
        assert!(
            plan_text.contains("idx_events_magnitude"),
            "expected idx_events_magnitude in EXPLAIN QUERY PLAN, got:\n{plan_text}"
        );

        let bounded_rows = driver.query_events(&q_bounded).await.unwrap();
        let bounded_ids: Vec<&str> = bounded_rows.iter().map(|e| e.public_id.as_str()).collect();
        assert_eq!(bounded_ids, vec!["ev-6.2", "ev-5.0-b", "ev-5.0-a"]);

        let unbounded_desc = driver
            .query_events(&EventQuery {
                order_by: EventOrderBy::MagnitudeDesc,
                include_xml: false,
                ..EventQuery::default()
            })
            .await
            .unwrap();
        let unbounded_desc_ids: Vec<&str> = unbounded_desc
            .iter()
            .map(|e| e.public_id.as_str())
            .collect();
        assert_eq!(
            unbounded_desc_ids,
            vec![
                "ev-6.2",
                "ev-5.0-b",
                "ev-5.0-a",
                "ev-3.5",
                "ev-null-new",
                "ev-null-old",
            ]
        );

        let unbounded_asc = driver
            .query_events(&EventQuery {
                order_by: EventOrderBy::MagnitudeAsc,
                include_xml: false,
                ..EventQuery::default()
            })
            .await
            .unwrap();
        let unbounded_asc_ids: Vec<&str> =
            unbounded_asc.iter().map(|e| e.public_id.as_str()).collect();
        assert_eq!(
            unbounded_asc_ids,
            vec![
                "ev-3.5",
                "ev-5.0-b",
                "ev-5.0-a",
                "ev-6.2",
                "ev-null-new",
                "ev-null-old",
            ]
        );
    }
}
