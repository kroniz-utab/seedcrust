//! Shared cross-backend fixture for the availability index integration tests.
//!
//! `SEEDCRUST_TEST_DATABASE_BACKEND` selects the backend: `sqlite` (default), `postgres`,
//! `mysql` or `mariadb`. SQLite fixtures are in-memory databases and need no URL, so every
//! SQLite fixture is already isolated.
//!
//! Every other backend requires `SEEDCRUST_TEST_DATABASE_URL`, the admin URL of a running
//! server, for example `postgres://postgres@127.0.0.1:5432/postgres` or
//! `mysql://root@127.0.0.1:3306/mysql`. Each fixture creates its own uniquely named database
//! below that server and drops it again; the database named in the admin URL is only used to
//! issue `CREATE DATABASE`/`DROP DATABASE` and is never modified.

// Each test binary compiles this module in full but uses only part of it.
#![allow(dead_code)]

use std::fmt;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use crust_fdsnws::config::IndexConfig;
use crust_fdsnws::index::sql::SqlAvailabilityIndexDriver;
use sqlx::mysql::MySqlPoolOptions;
use sqlx::postgres::PgPoolOptions;

/// SQL backend a test fixture runs on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    Sqlite,
    Postgres,
    Mysql,
    Mariadb,
}

impl Backend {
    pub fn name(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
            Self::Mysql => "mysql",
            Self::Mariadb => "mariadb",
        }
    }

    pub fn is_sqlite(self) -> bool {
        matches!(self, Self::Sqlite)
    }
}

fn backend_config() -> &'static (Backend, Option<String>) {
    static CONFIG: OnceLock<(Backend, Option<String>)> = OnceLock::new();
    CONFIG.get_or_init(|| {
        let raw = std::env::var("SEEDCRUST_TEST_DATABASE_BACKEND")
            .unwrap_or_else(|_| "sqlite".to_string());
        let backend = match raw.trim().to_ascii_lowercase().as_str() {
            "sqlite" => Backend::Sqlite,
            "postgres" | "postgresql" => Backend::Postgres,
            "mysql" => Backend::Mysql,
            "mariadb" => Backend::Mariadb,
            other => panic!(
                "unsupported SEEDCRUST_TEST_DATABASE_BACKEND '{other}' \
                 (expected sqlite, postgres, mysql or mariadb)"
            ),
        };
        let url = std::env::var("SEEDCRUST_TEST_DATABASE_URL")
            .ok()
            .map(|url| url.trim().to_string())
            .filter(|url| !url.is_empty());
        if backend.is_sqlite() {
            // SQLite fixtures are in-memory: the URL is not needed and not used.
            return (backend, None);
        }
        let Some(url) = url else {
            panic!(
                "SEEDCRUST_TEST_DATABASE_BACKEND={} requires SEEDCRUST_TEST_DATABASE_URL, \
                 the admin URL of a running {} server (the database in it is never modified)",
                backend.name(),
                backend.name()
            );
        };
        let scheme = url.split_once("://").map_or("", |(scheme, _)| scheme);
        let scheme_matches = match backend {
            Backend::Postgres => matches!(scheme, "postgres" | "postgresql"),
            Backend::Mysql => scheme == "mysql",
            Backend::Mariadb => matches!(scheme, "mysql" | "mariadb"),
            Backend::Sqlite => false,
        };
        if !scheme_matches {
            panic!(
                "SEEDCRUST_TEST_DATABASE_URL scheme '{scheme}://' does not match \
                 SEEDCRUST_TEST_DATABASE_BACKEND={}",
                backend.name()
            );
        }
        (backend, Some(url))
    })
}

/// One disposable availability index database.
///
/// External backends get a fresh database per fixture; SQLite uses an in-memory database.
/// Keep the fixture alive at least as long as the driver connected to it: declare it before
/// the driver, or hold it in a field declared after the driver.
pub struct TestDatabase {
    backend: Backend,
    url: String,
    admin_url: Option<String>,
    name: Option<String>,
}

impl fmt::Debug for TestDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The URLs may embed credentials, so only the backend and the fixture name are shown.
        f.debug_struct("TestDatabase")
            .field("backend", &self.backend)
            .field("name", &self.name)
            .finish()
    }
}

impl TestDatabase {
    /// Create the fixture database, failing loudly when the requested backend is
    /// unreachable or its configuration is incomplete.
    pub async fn new() -> Self {
        let (backend, admin_url) = backend_config();
        if backend.is_sqlite() {
            return Self {
                backend: *backend,
                url: "sqlite::memory:".to_string(),
                admin_url: None,
                name: None,
            };
        }
        let admin_url = admin_url
            .clone()
            .expect("an external backend was checked to have an admin URL");
        let name = unique_database_name();
        create_database(*backend, &admin_url, &name).await;
        Self {
            backend: *backend,
            url: with_database(&admin_url, &name),
            admin_url: Some(admin_url),
            name: Some(name),
        }
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    /// `[index].database_url` pointing at this fixture.
    pub fn index_config(&self) -> IndexConfig {
        IndexConfig {
            database_url: self.url.clone(),
            // Small pools: many fixtures share one server.
            read_pool_size: 2,
            ..IndexConfig::default()
        }
    }

    /// `[index]` settings for a test that spawns the indexer itself: `base` with this
    /// fixture's `database_url`.
    pub fn index_settings(&self, base: IndexConfig) -> IndexConfig {
        IndexConfig {
            database_url: self.url.clone(),
            read_pool_size: base.read_pool_size.max(2),
            ..base
        }
    }

    /// Open a [`SqlAvailabilityIndexDriver`] on this fixture. The fixture must outlive it.
    pub async fn driver(&self) -> SqlAvailabilityIndexDriver {
        SqlAvailabilityIndexDriver::connect(&self.index_config(), None)
            .await
            .unwrap_or_else(|err| panic!("cannot open the {} fixture: {err}", self.backend.name()))
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let (Some(admin_url), Some(name)) = (self.admin_url.take(), self.name.take()) else {
            return;
        };
        let backend = self.backend;
        // Drop runs inside the test runtime, so the cleanup gets its own thread and runtime.
        let cleanup = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            runtime.block_on(drop_database(backend, &admin_url, &name));
        });
        let _ = cleanup.join();
    }
}

fn unique_database_name() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let counter = NEXT.fetch_add(1, Ordering::Relaxed);
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    format!("seedcrust_t{}_{secs}_{counter}", std::process::id())
}

/// Admin URL with its scheme forced to one `sqlx::MySqlPool` accepts.
fn mysql_admin_url(url: &str) -> String {
    match url.split_once("://") {
        Some((scheme, rest)) if scheme.eq_ignore_ascii_case("mariadb") => format!("mysql://{rest}"),
        _ => url.to_string(),
    }
}

/// Replace the database path of `url`, keeping its authority and query string.
fn with_database(url: &str, database: &str) -> String {
    let (scheme, rest) = url
        .split_once("://")
        .expect("a database URL contains a scheme");
    let (authority, tail) = rest.split_once('/').unwrap_or((rest, ""));
    let query = tail.split_once('?').map(|(_, query)| query);
    let mut out = format!("{scheme}://{authority}/{database}");
    if let Some(query) = query {
        out.push('?');
        out.push_str(query);
    }
    out
}

async fn create_database(backend: Backend, admin_url: &str, name: &str) {
    match backend {
        Backend::Postgres => {
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .connect(admin_url)
                .await
                .unwrap_or_else(|err| {
                    panic!(
                        "cannot connect to SEEDCRUST_TEST_DATABASE_URL as a PostgreSQL \
                         admin database: {err}"
                    )
                });
            sqlx::query(&format!("CREATE DATABASE \"{name}\""))
                .execute(&pool)
                .await
                .unwrap_or_else(|err| panic!("cannot create fixture database {name}: {err}"));
            pool.close().await;
        }
        Backend::Mysql | Backend::Mariadb => {
            let url = mysql_admin_url(admin_url);
            let pool = MySqlPoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await
                .unwrap_or_else(|err| {
                    panic!(
                        "cannot connect to SEEDCRUST_TEST_DATABASE_URL as a MySQL/MariaDB \
                         admin database: {err}"
                    )
                });
            sqlx::query(&format!("CREATE DATABASE `{name}`"))
                .execute(&pool)
                .await
                .unwrap_or_else(|err| panic!("cannot create fixture database {name}: {err}"));
            pool.close().await;
        }
        Backend::Sqlite => unreachable!("SQLite fixtures are in-memory"),
    }
}

async fn drop_database(backend: Backend, admin_url: &str, name: &str) {
    // A pool of the test may still hold the database open when the fixture drops, so a failed
    // drop is retried briefly before the database is left behind.
    for attempt in 0..5u64 {
        let dropped = match backend {
            Backend::Postgres => match PgPoolOptions::new()
                .max_connections(1)
                .connect(admin_url)
                .await
            {
                Ok(pool) => {
                    let result =
                        sqlx::query(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
                            .execute(&pool)
                            .await;
                    pool.close().await;
                    result.is_ok()
                }
                Err(_) => return,
            },
            Backend::Mysql | Backend::Mariadb => {
                let url = mysql_admin_url(admin_url);
                match MySqlPoolOptions::new()
                    .max_connections(1)
                    .connect(&url)
                    .await
                {
                    Ok(pool) => {
                        let dropped = if let Ok(mut conn) = pool.acquire().await {
                            // Bound metadata lock waits so a failed drop reaches the retry loop.
                            sqlx::query("SET SESSION lock_wait_timeout = 1")
                                .execute(&mut *conn)
                                .await
                                .is_ok()
                                && sqlx::query(&format!("DROP DATABASE IF EXISTS `{name}`"))
                                    .execute(&mut *conn)
                                    .await
                                    .is_ok()
                        } else {
                            false
                        };
                        pool.close().await;
                        dropped
                    }
                    Err(_) => return,
                }
            }
            Backend::Sqlite => return,
        };
        if dropped {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(50 * (attempt + 1)));
    }
    eprintln!("warning: could not drop fixture database {name}");
}
