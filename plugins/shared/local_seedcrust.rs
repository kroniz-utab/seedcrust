//! `source = "auto"` on a node that runs its own `seedcrust`. Shared by `crustarc` and
//! `crust-watcher`, which include this file with `#[path]`.
//!
//! `RecordStream` picks `shm://` or SeedLink once, when it connects, and `crustcompd` starts the
//! consumers before `seedcrust`. So the choice is made here, once `seedcrust` can be judged.

use std::fs;
use std::future::Future;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crust_config::CrustRoot;
use crust_ipc::{Handshake, TOPIC_CONTROL_REQ, connect_uds_with_timeout};
use crust_plugin_sdk::{ControlRequest, ControlResponse, log_structured};
use crust_recordstream::{SeedLinkEndpoint, StreamEndpoint};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::Instant;

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

static WAITING: AtomicUsize = AtomicUsize::new(0);

/// For the `Health` reply: why this Plugin is degraded while it waits.
pub fn waiting_reason() -> Option<String> {
    (WAITING.load(Ordering::Relaxed) > 0).then(|| "waiting for the local seedcrust".to_string())
}

/// Counts a wait for [`waiting_reason`], also when the waiting future is dropped.
struct Waiting;

impl Waiting {
    fn new() -> Self {
        WAITING.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        WAITING.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub retry: Duration,
    /// How long an accepting port may be without an answering `seedcrust` before SeedLink is used.
    pub grace: Duration,
    pub warn_every: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            retry: Duration::from_millis(500),
            grace: Duration::from_secs(10),
            warn_every: Duration::from_secs(60),
        }
    }
}

/// The `seedcrust` of this CrustComP root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalSeedcrust {
    control_socket: PathBuf,
}

impl LocalSeedcrust {
    /// `Some` when `seedcrust` is installed in `root` and enabled, so `crustcompd` starts it.
    pub fn find(root: &CrustRoot) -> Option<Self> {
        if !root.plugins_dir().join("seedcrust/plugin.toml").is_file() {
            return None;
        }
        let enabled = fs::read_to_string(root.etc_dir().join("enabled.toml"))
            .ok()?
            .parse::<toml::Table>()
            .ok()?;
        enabled
            .get("plugins")?
            .as_array()?
            .iter()
            .any(|p| p.as_str() == Some("seedcrust"))
            .then(|| Self {
                control_socket: root.var_run_dir().join("seedcrust.sock"),
            })
    }

    /// The pid of the running `seedcrust`, when it answers on its control socket. The pid is the
    /// kernel's peer credential of that socket, not what the reply claims, and the peer must be
    /// our own user or root.
    async fn producer(&self) -> Option<u32> {
        let socket = self.control_socket.clone();
        tokio::task::spawn_blocking(move || {
            let hello = Handshake::new("local-source");
            let (mut conn, _) = connect_uds_with_timeout(&socket, &hello, PROBE_TIMEOUT).ok()?;
            conn.send_json(TOPIC_CONTROL_REQ, &ControlRequest::Health)
                .ok()?;
            let (_, _, reply): (u16, u8, ControlResponse) = conn.recv_json().ok()?;
            let stream = conn.get_ref().try_clone().ok()?;
            stream.set_nonblocking(true).ok()?;
            let peer = UnixStream::from_std(stream).ok()?.peer_cred().ok()?;
            let ours = fs::metadata("/proc/self").ok()?.uid();
            (reply.ok && (peer.uid() == ours || peer.uid() == 0))
                .then_some(peer.pid()?)
                .and_then(|pid| u32::try_from(pid).ok())
        })
        .await
        .ok()
        .flatten()
    }

    /// Whether the running `seedcrust` writes the file now at `ring`.
    async fn writes(&self, ring: &Path) -> bool {
        self.producer()
            .await
            .is_some_and(|pid| maps_ring(pid, ring))
    }
}

/// Whether process `pid` has the file now at `ring` (device and inode) mapped writable and
/// shared: it is then the ring that process writes. A leftover, after `shm.path` or `shm.enabled`
/// changed, is not. `false` when that cannot be read, so an unproven ring is never used.
fn maps_ring(pid: u32, ring: &Path) -> bool {
    // Not followed: the SDK refuses to open a ring through a symlink, so SeedLink must stay possible.
    let (Ok(path), Ok(meta)) = (ring.canonicalize(), fs::symlink_metadata(ring)) else {
        return false;
    };
    let Ok(maps) = fs::read_to_string(format!("/proc/{pid}/maps")) else {
        return false;
    };
    // `st_dev` split as Linux does, in the format of the maps file.
    let dev = meta.dev();
    let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff);
    let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
    let device = format!("{major:02x}:{minor:02x}");
    let inode = meta.ino().to_string();
    maps.lines().any(|line| {
        let mut fields = line.splitn(6, ' ');
        let (Some(_address), Some(perms), Some(_offset), Some(dev), Some(ino), Some(file)) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return false;
        };
        let perms = perms.as_bytes();
        perms.get(1) == Some(&b'w')
            && perms.get(3) == Some(&b's')
            && dev == device
            && ino == inode
            && Path::new(file.trim_start()) == path
    })
}

fn is_loopback(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

async fn accepts(server: &SeedLinkEndpoint) -> bool {
    let connect = TcpStream::connect(server.socket_addr_str());
    matches!(
        tokio::time::timeout(PROBE_TIMEOUT, connect).await,
        Ok(Ok(_))
    )
}

/// The endpoint to connect to. Only an `auto` endpoint with a loopback server, on a node with
/// its own `seedcrust`, is waited for or changed; everything else is returned at once.
///
/// It becomes `shm://` (with SeedLink backfill) once the ring of a running `seedcrust` is there, so
/// that opening it cannot fall back to SeedLink on its own, and becomes plain SeedLink
/// when the server accepts but no such ring will appear (`shm://` off, or another server while
/// `seedcrust` is down). `on_wait` gets the message of each warning.
pub async fn resolve(
    plugin: &str,
    endpoint: StreamEndpoint,
    local: Option<&LocalSeedcrust>,
    timing: Timing,
    mut on_wait: impl FnMut(&str),
) -> StreamEndpoint {
    let (Some(local), StreamEndpoint::Auto { shm_path, remote }) = (local, &endpoint) else {
        return endpoint;
    };
    if !is_loopback(&remote.host) {
        return endpoint;
    }
    let mut waiting = None;
    let mut accepting_since = None;
    let mut warn_at = Instant::now();
    loop {
        let pid = local.producer().await;
        let answers = pid.is_some();
        let ring = pid.is_some_and(|pid| maps_ring(pid, shm_path));
        if ring {
            log_structured(
                "INFO",
                plugin,
                &format!(
                    "using the shm:// ring {} of the local seedcrust",
                    shm_path.display()
                ),
            );
            return StreamEndpoint::Shm {
                path: shm_path.clone(),
                backfill: Some(Box::new(remote.clone())),
            };
        }
        if accepts(remote).await {
            let since = *accepting_since.get_or_insert_with(Instant::now);
            if (answers && !ring) || since.elapsed() >= timing.grace {
                log_structured(
                    "INFO",
                    plugin,
                    &format!(
                        "no shm:// ring of the local seedcrust; using SeedLink {}",
                        remote.socket_addr_str()
                    ),
                );
                return StreamEndpoint::SeedLink(remote.clone());
            }
        } else {
            accepting_since = None;
        }
        waiting.get_or_insert_with(Waiting::new);
        if Instant::now() >= warn_at {
            let msg = format!(
                "waiting for the local seedcrust (ring {}, SeedLink {})",
                shm_path.display(),
                remote.socket_addr_str()
            );
            log_structured("WARN", plugin, &msg);
            on_wait(&msg);
            warn_at = Instant::now() + timing.warn_every;
        }
        tokio::time::sleep(timing.retry).await;
    }
}

/// [`resolve`], then `open` what it returned. A ring is checked again after it was opened: when
/// the running `seedcrust` no longer writes that file, what was opened is dropped, before any
/// record is read from it, and the wait starts again.
pub async fn open<R, F: Future<Output = R>>(
    plugin: &str,
    endpoint: StreamEndpoint,
    local: Option<&LocalSeedcrust>,
    timing: Timing,
    mut on_wait: impl FnMut(&str),
    mut open: impl FnMut(StreamEndpoint) -> F,
) -> R {
    loop {
        let resolved = resolve(plugin, endpoint.clone(), local, timing, &mut on_wait).await;
        let ring = match (&endpoint, &resolved, local) {
            (StreamEndpoint::Auto { .. }, StreamEndpoint::Shm { path, .. }, Some(local)) => {
                Some((local, path.clone()))
            }
            _ => None,
        };
        let opened = open(resolved).await;
        match ring {
            Some((local, path)) if !local.writes(&path).await => {
                log_structured(
                    "INFO",
                    plugin,
                    &format!("shm:// ring {} changed while it was opened", path.display()),
                );
                drop(opened);
                tokio::time::sleep(timing.retry).await;
            }
            _ => return opened,
        }
    }
}

#[cfg(test)]
#[allow(clippy::result_large_err)] // the SDK error type, only in the test server thread
mod tests {
    use super::*;
    use crust_ipc::TOPIC_CONTROL_RESP;
    use crust_ipc::{ShmRingReader, ShmRingWriter, accept_uds, bind_uds_listener};
    use crust_plugin_sdk::{InventoryStats, PluginContext, PluginRuntime};
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    const FAST: Timing = Timing {
        retry: Duration::from_millis(20),
        grace: Duration::from_secs(1),
        warn_every: Duration::from_secs(60),
    };

    fn root_with(enabled: &str) -> (TempDir, CrustRoot) {
        let dir = tempfile::Builder::new()
            .prefix("sc-ls-")
            .tempdir_in("/tmp")
            .expect("tempdir");
        let root = CrustRoot::from_path(dir.path()).expect("root");
        crust_config::init_root(&root).expect("init");
        let plugin = root.plugins_dir().join("seedcrust");
        fs::create_dir_all(&plugin).expect("plugin dir");
        fs::write(plugin.join("plugin.toml"), "name = \"seedcrust\"\n").expect("manifest");
        fs::write(root.etc_dir().join("enabled.toml"), enabled).expect("enabled");
        (dir, root)
    }

    fn auto(ring: PathBuf, host: &str, port: u16) -> StreamEndpoint {
        StreamEndpoint::Auto {
            shm_path: ring,
            remote: SeedLinkEndpoint::plaintext(host, port),
        }
    }

    /// A control runtime like the one `seedcrust` binds after it has created its ring.
    fn start_control(root: &CrustRoot) -> impl Drop {
        let ctx = PluginContext::load_with_root(root.clone(), "seedcrust").expect("context");
        let mut runtime = PluginRuntime::new(ctx).expect("runtime");
        runtime.bind().expect("bind");
        let handle = runtime.shutdown_handle();
        let thread = std::thread::spawn(move || runtime.run());
        struct Stop<F: FnMut()>(F);
        impl<F: FnMut()> Drop for Stop<F> {
            fn drop(&mut self) {
                (self.0)()
            }
        }
        let mut thread = Some(thread);
        Stop(move || {
            handle.request_shutdown();
            if let Some(t) = thread.take() {
                let _ = t.join();
            }
        })
    }

    fn create_ring(path: &Path) -> ShmRingWriter {
        ShmRingWriter::create(path, 4, 512).expect("ring")
    }

    async fn now(endpoint: StreamEndpoint, local: Option<&LocalSeedcrust>) -> StreamEndpoint {
        let resolve = resolve("test", endpoint, local, FAST, |_| {});
        tokio::time::timeout(Duration::from_millis(500), resolve)
            .await
            .expect("no wait")
    }

    async fn uses_ring(local: &LocalSeedcrust, ring: &Path, port: u16) -> bool {
        let endpoint = auto(ring.to_path_buf(), "127.0.0.1", port);
        matches!(
            now(endpoint, Some(local)).await,
            StreamEndpoint::Shm { path, .. } if path == ring
        )
    }

    async fn waits(endpoint: StreamEndpoint, local: &LocalSeedcrust) {
        let resolve = resolve("test", endpoint, Some(local), FAST, |_| {});
        assert!(
            tokio::time::timeout(Duration::from_millis(300), resolve)
                .await
                .is_err()
        );
    }

    #[test]
    fn paired_only_when_installed_and_enabled() {
        let (_dir, root) = root_with("plugins = [\"crustarc\"]\n");
        assert_eq!(LocalSeedcrust::find(&root), None);
        fs::write(
            root.etc_dir().join("enabled.toml"),
            "plugins = [\"seedcrust\"]\n",
        )
        .expect("enable");
        assert!(LocalSeedcrust::find(&root).is_some());
        fs::remove_file(root.plugins_dir().join("seedcrust/plugin.toml")).expect("uninstall");
        assert_eq!(LocalSeedcrust::find(&root), None);
    }

    #[tokio::test]
    async fn without_a_paired_local_server_nothing_waits_or_changes() {
        let (dir, root) = root_with("plugins = [\"seedcrust\"]\n");
        let local = LocalSeedcrust::find(&root).expect("paired");
        let foreign = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = foreign.local_addr().expect("addr").port();
        // A tunnel or another server on loopback, and no seedcrust in the root: at once.
        for port in [port, 1] {
            let endpoint = auto(dir.path().join("none.shm"), "127.0.0.1", port);
            assert_eq!(now(endpoint.clone(), None).await, endpoint);
        }
        // Another host, or an explicit SeedLink address, is never waited for.
        let remote = auto(dir.path().join("none.shm"), "192.0.2.1", 1);
        assert_eq!(now(remote.clone(), Some(&local)).await, remote);
        let explicit = StreamEndpoint::SeedLink(SeedLinkEndpoint::plaintext("127.0.0.1", 1));
        assert_eq!(now(explicit.clone(), Some(&local)).await, explicit);
    }

    #[tokio::test]
    async fn a_port_open_before_the_ring_and_a_leftover_ring_are_not_taken() {
        let (dir, root) = root_with("plugins = [\"seedcrust\"]\n");
        let local = LocalSeedcrust::find(&root).expect("paired");
        let server = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = server.local_addr().expect("addr").port();
        let ring = dir.path().join("ring.shm");

        // Port open, no ring yet: wait, then take the ring once seedcrust is up.
        waits(auto(ring.clone(), "127.0.0.1", port), &local).await;
        // A ring left by a stopped seedcrust: nobody answers, so it is not used.
        drop(create_ring(&ring));
        waits(auto(ring.clone(), "127.0.0.1", 1), &local).await;
        let _control = start_control(&root);
        // seedcrust runs but does not map this file (`shm.path` changed, or `shm://` switched
        // off): the old ring is not read.
        assert!(matches!(
            now(auto(ring.clone(), "127.0.0.1", port), Some(&local)).await,
            StreamEndpoint::SeedLink(_)
        ));
        // It writes this one. (The control server and the writer are this test process.)
        let writer = create_ring(&ring);
        assert!(uses_ring(&local, &ring, port).await);
        // The ring is used even if the SeedLink port in the config is wrong.
        assert!(uses_ring(&local, &ring, 1).await);
        // seedcrust runs and has no ring at all: SeedLink, without the grace period.
        drop(writer);
        fs::remove_file(&ring).expect("remove ring");
        assert!(matches!(
            now(auto(ring, "127.0.0.1", port), Some(&local)).await,
            StreamEndpoint::SeedLink(_)
        ));
    }

    #[tokio::test]
    async fn an_accepting_port_without_seedcrust_is_used_after_the_grace_period() {
        let (dir, root) = root_with("plugins = [\"seedcrust\"]\n");
        let local = LocalSeedcrust::find(&root).expect("paired");
        let server = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = server.local_addr().expect("addr").port();
        fs::write(dir.path().join("ring.shm"), b"old").expect("ring");
        let endpoint = auto(dir.path().join("ring.shm"), "127.0.0.1", port);
        let started = Instant::now();
        let got = resolve("test", endpoint, Some(&local), FAST, |_| {}).await;
        assert!(started.elapsed() >= FAST.grace);
        assert!(matches!(got, StreamEndpoint::SeedLink(_)));
    }

    /// A control socket whose replies claim to be pid 1.
    fn start_lying_control(root: &CrustRoot) {
        let listener = bind_uds_listener(&root.var_run_dir().join("seedcrust.sock")).expect("bind");
        listener.set_nonblocking(false).expect("blocking");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (mut conn, _) =
                    accept_uds(stream.expect("stream"), &Handshake::new("liar")).expect("accept");
                let _: (u16, u8, ControlRequest) = conn.recv_json().expect("request");
                let reply = serde_json::json!({
                    "ok": true, "plugin": "seedcrust", "status": "healthy", "pid": 1,
                    "uptime_secs": 0, "inventory": InventoryStats::default(),
                    "assigned_stations": [], "fencing_generation": 0, "scope_rules": [],
                    "message": null,
                });
                conn.send_json(TOPIC_CONTROL_RESP, &reply).expect("reply");
            }
        });
    }

    #[tokio::test]
    async fn the_peer_pid_counts_and_only_a_writable_mapping() {
        let (dir, root) = root_with("plugins = [\"seedcrust\"]\n");
        let local = LocalSeedcrust::find(&root).expect("paired");
        start_lying_control(&root);
        assert_eq!(local.producer().await, Some(std::process::id()));

        let ring = dir.path().join("ring.shm");
        let writer = create_ring(&ring);
        assert!(local.writes(&ring).await);
        // The same file mapped only for reading, as a consumer has it, proves nothing.
        drop(writer);
        let _reader = ShmRingReader::open(&ring).expect("reader");
        assert!(!local.writes(&ring).await);
    }

    #[tokio::test]
    async fn a_symlink_to_the_live_ring_falls_back_to_seedlink() {
        let (dir, root) = root_with("plugins = [\"seedcrust\"]\n");
        let local = LocalSeedcrust::find(&root).expect("paired");
        let ring = dir.path().join("live.shm");
        let _writer = create_ring(&ring);
        let link = dir.path().join("link.shm");
        std::os::unix::fs::symlink(&ring, &link).expect("symlink");
        let _control = start_control(&root);
        let port = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let number = port.local_addr().expect("addr").port();
        assert!(uses_ring(&local, &ring, number).await);
        assert!(ShmRingReader::open(&link).is_err());
        let endpoint = now(auto(link, "127.0.0.1", number), Some(&local)).await;
        assert!(matches!(endpoint, StreamEndpoint::SeedLink(_)));
    }

    #[tokio::test]
    async fn a_ring_replaced_between_check_and_open_is_not_used() {
        let (dir, root) = root_with("plugins = [\"seedcrust\"]\n");
        let local = LocalSeedcrust::find(&root).expect("paired");
        let _control = start_control(&root);
        let server = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = server.local_addr().expect("addr").port();
        let ring = dir.path().join("ring.shm");
        let mut writer = Some(create_ring(&ring));
        let endpoint = auto(ring.clone(), "127.0.0.1", port);
        let mut opened = Vec::new();
        let used = open(
            "test",
            endpoint,
            Some(&local),
            FAST,
            |_| {},
            |resolved| {
                opened.push(resolved.clone());
                // Right after the check: an old file takes the place of the ring.
                if let Some(writer) = writer.take() {
                    drop(create_ring(&ring));
                    drop(writer);
                }
                std::future::ready(resolved)
            },
        )
        .await;
        assert_eq!(opened.len(), 2);
        assert!(matches!(opened[0], StreamEndpoint::Shm { .. }));
        assert!(matches!(used, StreamEndpoint::SeedLink(_)));
    }
}
