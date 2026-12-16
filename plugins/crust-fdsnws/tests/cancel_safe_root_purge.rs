//! A root purge dropped while the server runs its `BEGIN` must not leave a transaction open.
//!
//! `delete_root_rows` drops the empty-set delete when the root directory returns. If that happens
//! after the server executed `BEGIN` but before sqlx got the acknowledgment, sqlx has no
//! transaction guard yet and would hand a connection with an open transaction back to the pool.
//! A TCP proxy holds the server's `BEGIN` acknowledgment so the drop lands in that window every
//! time. PostgreSQL, MySQL and MariaDB only: SQLite's `BEGIN` has no such window.
//! See `tests/support/mod.rs` for the backend selection.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crust_fdsnws::config::ArchiveConfig;
use crust_fdsnws::index::sql::SqlAvailabilityIndexDriver;
use crust_fdsnws::index::*;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use sqlx::{Connection, MySqlConnection, PgConnection};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

mod support;
use support::{Backend, TestDatabase};

fn write_day(root: &Path, sta: &str) {
    let sid = SourceId::from_nslc("IU", sta, "00", "LHZ").unwrap();
    let mut o = PackOptions::new(sid, NsTime::parse_str("2024-01-01T00:00:00Z").unwrap(), 1.0);
    o.encoding = Encoding::Int32;
    o.record_len = 512;
    let samples: Vec<i32> = (0..10).collect();
    let dir = root.join("2024/IU").join(sta);
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("f"),
        pack_v2(&o, SampleSlice::I32(&samples)).unwrap().0.concat(),
    )
    .unwrap();
}

/// Forwards one database server and, once armed, holds back the acknowledgment of the next
/// `BEGIN` it sees until released.
struct BeginLatch {
    port: u16,
    armed: Arc<AtomicBool>,
    held: Arc<Notify>,
    release: Arc<Notify>,
}

impl BeginLatch {
    async fn start(upstream: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let armed = Arc::new(AtomicBool::new(false));
        let held = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        tokio::spawn({
            let (armed, held, release) = (armed.clone(), held.clone(), release.clone());
            async move {
                while let Ok((client, _)) = listener.accept().await {
                    let server = TcpStream::connect(&upstream).await.unwrap();
                    client.set_nodelay(true).unwrap();
                    server.set_nodelay(true).unwrap();
                    let (mut client_rx, mut client_tx) = client.into_split();
                    let (mut server_rx, mut server_tx) = server.into_split();
                    let begin_sent = Arc::new(AtomicBool::new(false));
                    tokio::spawn({
                        let (armed, begin_sent) = (armed.clone(), begin_sent.clone());
                        async move {
                            let mut buf = vec![0u8; 65536];
                            while let Ok(n) = client_rx.read(&mut buf).await {
                                if n == 0 {
                                    break;
                                }
                                // Arm only on the first BEGIN: the successors must go through.
                                if buf[..n].windows(5).any(|w| w == b"BEGIN")
                                    && armed.swap(false, Ordering::SeqCst)
                                {
                                    begin_sent.store(true, Ordering::SeqCst);
                                }
                                if server_tx.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    });
                    tokio::spawn({
                        let (held, release) = (held.clone(), release.clone());
                        async move {
                            let mut buf = vec![0u8; 65536];
                            while let Ok(n) = server_rx.read(&mut buf).await {
                                if n == 0 {
                                    break;
                                }
                                // The server has run BEGIN: this reply is its acknowledgment.
                                if begin_sent.swap(false, Ordering::SeqCst) {
                                    held.notify_one();
                                    release.notified().await;
                                }
                                if client_tx.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    });
                }
            }
        });
        Self {
            port,
            armed,
            held,
            release,
        }
    }

    /// `url` with its host and port replaced by the proxy's and TLS off, so that the proxy can
    /// read the statements.
    fn url(&self, url: &str) -> String {
        let (scheme, rest) = url.split_once("://").unwrap();
        let (authority, tail) = rest.split_once('/').unwrap();
        let user = authority.rsplit_once('@').map_or("", |(user, _)| user);
        let at = if user.is_empty() { "" } else { "@" };
        let tls_off = if scheme == "postgres" || scheme == "postgresql" {
            "sslmode=disable"
        } else {
            "ssl-mode=disabled"
        };
        let sep = if tail.contains('?') { '&' } else { '?' };
        format!(
            "{scheme}://{user}{at}127.0.0.1:{}/{tail}{sep}{tls_off}",
            self.port
        )
    }
}

fn upstream_of(url: &str) -> String {
    let rest = url.split_once("://").unwrap().1;
    let authority = rest.split_once('/').unwrap().0;
    authority
        .rsplit_once('@')
        .map_or(authority, |(_, h)| h)
        .to_owned()
}

/// A query on its own connection, outside the driver's pool.
async fn scalar(backend: Backend, url: &str, sql: &str) -> i64 {
    match backend {
        Backend::Postgres => {
            let mut conn = PgConnection::connect(url).await.unwrap();
            sqlx::query_scalar(sql).fetch_one(&mut conn).await.unwrap()
        }
        _ => {
            let mut conn = MySqlConnection::connect(url).await.unwrap();
            sqlx::query_scalar(sql).fetch_one(&mut conn).await.unwrap()
        }
    }
}

// Multi-threaded: a failing run closes the pool in the background while the fixture drop blocks.
#[tokio::test(flavor = "multi_thread")]
async fn root_purge_dropped_during_begin_leaves_no_open_transaction() {
    let db = TestDatabase::new().await;
    if db.backend().is_sqlite() {
        return;
    }
    let backend = db.backend();
    let mut cfg = db.index_config();
    let direct = cfg.database_url.clone();
    let latch = BeginLatch::start(upstream_of(&direct)).await;
    cfg.database_url = latch.url(&direct);
    let sql = Arc::new(
        SqlAvailabilityIndexDriver::connect(&cfg, None)
            .await
            .unwrap(),
    );
    let driver: Arc<dyn AvailabilityIndexDriver> = sql.clone();

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("arch");
    let away = tmp.path().join("away");
    write_day(&root, "HELD");
    for i in 0..8 {
        write_day(&root, &format!("GN{i}"));
    }
    let rid = ResolvedArchiveRoot::from_configs(
        &[ArchiveConfig {
            name: "a".into(),
            layout: "sds".into(),
            path: root.to_string_lossy().into_owned(),
            template: String::new(),
        }],
        None,
    )[0]
    .clone();
    reconcile_archive_root(&driver, &rid, 3600).await.unwrap();
    assert_eq!(driver.count_spans().await.unwrap(), 9);

    // The root vanishes, so the reconcile starts the empty-set purge; its BEGIN is held.
    latch.armed.store(true, Ordering::SeqCst);
    fs::rename(&root, &away).unwrap();
    let reconcile = tokio::spawn({
        let (driver, rid) = (driver.clone(), rid.clone());
        async move { reconcile_archive_root(&driver, &rid, 3600).await }
    });
    tokio::time::timeout(Duration::from_secs(10), latch.held.notified())
        .await
        .expect("the purge never reached the server's BEGIN");
    // The root returns: the purge is dropped before it has received the acknowledgment.
    fs::rename(&away, &root).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(10), reconcile)
        .await
        .expect("the reconcile kept waiting after the root returned")
        .unwrap()
        .unwrap();
    assert_eq!(report.files_deleted, 0);
    latch.release.notify_one();

    // Observations are collected first and asserted after the pool is dropped, so a failing run
    // does not leave the fixture database locked.
    let open_transactions = async || match backend {
        Backend::Postgres => {
            scalar(
                backend,
                &direct,
                "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND state LIKE 'idle in transaction%'",
            )
            .await
        }
        _ => 0, // MySQL has no view of a bare BEGIN: the successor writes below show it.
    };
    let mut open = open_transactions().await;
    for _ in 0..100 {
        if open == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        open = open_transactions().await;
    }
    let rows_after_abandon = scalar(backend, &direct, "SELECT COUNT(*) FROM archive_files").await;

    let mut successors = Vec::new();
    for i in 0..8 {
        let deleted = tokio::time::timeout(
            Duration::from_secs(3),
            driver.delete_files_under(rid.root_id, &format!("2024/IU/GN{i}")),
        )
        .await;
        let seen = scalar(
            backend,
            &direct,
            &format!("SELECT COUNT(*) FROM archive_files WHERE rel_path LIKE '%GN{i}/%'"),
        )
        .await;
        successors.push((i, format!("{deleted:?}"), seen));
    }
    drop((driver, sql));

    assert_eq!(rows_after_abandon, 9, "the abandoned purge deleted rows");
    assert_eq!(
        open, 0,
        "a connection went back to the pool inside a transaction"
    );
    for (i, deleted, seen) in successors {
        assert_eq!(deleted, "Ok(Ok(1))", "successor write {i} did not complete");
        assert_eq!(
            seen, 0,
            "successor write {i} is not visible to another connection"
        );
    }
}
