//! Cancelling a root purge while a database reply is in flight must leave its pool usable.
//!
//! The proxy holds the reply to either BEGIN or the root-wide DELETE. Returning the root
//! drops the purge before the SQL driver sees that reply. Subsequent writes must complete
//! and be visible from a separate connection.
//!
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

/// Holds the next server reply to the selected statement whenever it is armed.
struct ReplyLatch {
    port: u16,
    armed: Arc<AtomicBool>,
    held: Arc<Notify>,
    release: Arc<Notify>,
    forwarded: Arc<Notify>,
}

impl ReplyLatch {
    async fn start(upstream: String, statement: &'static [u8]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let armed = Arc::new(AtomicBool::new(false));
        let held = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let forwarded = Arc::new(Notify::new());
        tokio::spawn({
            let (armed, held, release, forwarded) = (
                armed.clone(),
                held.clone(),
                release.clone(),
                forwarded.clone(),
            );
            async move {
                while let Ok((client, _)) = listener.accept().await {
                    let server = TcpStream::connect(&upstream).await.unwrap();
                    client.set_nodelay(true).unwrap();
                    server.set_nodelay(true).unwrap();
                    let (mut client_rx, mut client_tx) = client.into_split();
                    let (mut server_rx, mut server_tx) = server.into_split();
                    let statement_sent = Arc::new(AtomicBool::new(false));
                    tokio::spawn({
                        let (armed, statement_sent) = (armed.clone(), statement_sent.clone());
                        async move {
                            let mut buf = vec![0u8; 65536];
                            while let Ok(n) = client_rx.read(&mut buf).await {
                                if n == 0 {
                                    break;
                                }
                                if buf[..n].windows(statement.len()).any(|w| w == statement)
                                    && armed.swap(false, Ordering::SeqCst)
                                {
                                    statement_sent.store(true, Ordering::SeqCst);
                                }
                                if server_tx.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    });
                    tokio::spawn({
                        let (held, release, forwarded) =
                            (held.clone(), release.clone(), forwarded.clone());
                        async move {
                            let mut buf = vec![0u8; 65536];
                            while let Ok(n) = server_rx.read(&mut buf).await {
                                if n == 0 {
                                    break;
                                }
                                let was_held = statement_sent.swap(false, Ordering::SeqCst);
                                if was_held {
                                    held.notify_one();
                                    release.notified().await;
                                }
                                if client_tx.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                                if was_held {
                                    forwarded.notify_one();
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
            forwarded,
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
    assert_root_purge_cancellation(b"BEGIN", 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_cancellation_during_delete_keeps_pool_connections_available() {
    // Two cancellations exercise both slots of the fixture's pool. One leaked slot
    // could otherwise be hidden by a healthy connection.
    assert_root_purge_cancellation(b"DELETE FROM archive_files WHERE root_id = ", 2).await;
}

async fn assert_root_purge_cancellation(statement: &'static [u8], rounds: usize) {
    let db = TestDatabase::new().await;
    if db.backend().is_sqlite() {
        return;
    }
    let backend = db.backend();
    let mut cfg = db.index_config();
    let direct = cfg.database_url.clone();
    let latch = ReplyLatch::start(upstream_of(&direct), statement).await;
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

    for _ in 0..rounds {
        latch.armed.store(true, Ordering::SeqCst);
        fs::rename(&root, &away).unwrap();
        let reconcile = tokio::spawn({
            let (driver, rid) = (driver.clone(), rid.clone());
            async move { reconcile_archive_root(&driver, &rid, 3600).await }
        });
        tokio::time::timeout(Duration::from_secs(10), latch.held.notified())
            .await
            .expect("the purge never reached the selected SQL statement");
        // The root returns before the driver receives the server's reply.
        fs::rename(&away, &root).unwrap();
        let report = tokio::time::timeout(Duration::from_secs(10), reconcile)
            .await
            .expect("the reconcile kept waiting after the root returned")
            .unwrap()
            .unwrap();
        assert_eq!(report.files_deleted, 0);
        latch.release.notify_one();
        tokio::time::timeout(Duration::from_secs(3), latch.forwarded.notified())
            .await
            .expect("the proxy did not forward the server's reply");
    }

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
