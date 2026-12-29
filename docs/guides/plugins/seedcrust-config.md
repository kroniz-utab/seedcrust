# `seedcrust` Configuration Reference (`etc/plugins/seedcrust.toml`)

User configuration overrides for `seedcrust` live at `$CRUSTCOMP_ROOT/etc/plugins/seedcrust.toml` (Layer 3 of CrustComP's 6-layer TOML config resolution, layered over `plugins/seedcrust/defaults.toml` and `etc/global.toml`, and optionally overridden at startup via `--set KEY=VALUE`).

Fields below are verified from `plugins/seedcrust/src/config.rs`, `plugins/seedcrust/src/server.rs` and `plugins/seedcrust/defaults.toml`.

---

## `tags` and `[logging]`

`tags` (default `[]`) are free station tags for the layered configuration. `logging.level` (default `"info"`) is read at startup; a valid `RUST_LOG` overrides it.

## `[server]` - SeedLink listeners and session limits

| Key | Type | `defaults.toml` | Rust `Default` | Reload Live? | Description |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `server.bind_addr` | `string` | `"0.0.0.0"` | `"0.0.0.0"` | No (Restart) | Address the plaintext SeedLink TCP listener binds to. |
| `server.port` | `integer` (`u16`) | `18000` | `18000` | No (Restart) | Port of the plaintext SeedLink TCP listener (`0` = ephemeral). |
| `server.tls_enabled` | `bool` | `false` | `false` | No (Restart) | Enables the TLS SeedLink listener. Requires `tls_cert_path` and `tls_key_path`. |
| `server.tls_bind_addr` | `string` | `"0.0.0.0"` | `"0.0.0.0"` | No (Restart) | Address the TLS SeedLink listener binds to. |
| `server.tls_port` | `integer` (`u16`) | `18500` | `18500` | No (Restart) | Port of the TLS SeedLink listener (`0` = ephemeral). |
| `server.tls_cert_path` | `string` | `""` | `""` | No (Restart) | PEM certificate chain for the TLS listener. Required when `tls_enabled = true`. |
| `server.tls_key_path` | `string` | `""` | `""` | No (Restart) | PEM private key matching `tls_cert_path`. Required when `tls_enabled = true`. |
| `server.software` | `string` | `""` | `"SeedLink v4.0 (seedcrust/<version>)"` | No (Restart) | Software banner. Empty or whitespace derives it from the package version. |
| `server.organization` | `string` | `"SeedCrust"` | `"SeedCrust"` | No (Restart) | Organization advertised in `HELLO` and `INFO` responses. |
| `server.require_auth` | `bool` | `false` | `false` | Yes | Requires authentication before a client may select stations. |
| `server.allow_plaintext_auth` | `bool` | `false` | `false` | Yes | Accepts `AUTH USERPASS` and `AUTH JWT` from remote clients without TLS, so passwords and tokens travel in clear text. When `false`, such a login gets `ERROR AUTH login requires TLS`, counts as a failed attempt, and `HELLO` does not advertise `AUTH:*`. TLS and loopback clients can always log in. |
| `server.max_auth_failures` | `integer` (`u32`) | `3` | `3` | Yes | Disconnects a client after this many consecutive failed `AUTH` attempts (`0` = never). |
| `server.auth_failure_delay_ms` | `integer` (`u64`) | `1000` | `1000` | Yes | Delay before each failed `AUTH` reply (`0` = none). |
| `server.max_auth_line_bytes` | `integer` (`usize`) | `8192` | `8192` | Yes | Longest SeedLink v4 `AUTH` line accepted (255 to 65536). |
| `server.single_station` | `string` | `""` | `""` | No (Restart) | Restricts the server to one station (`NET_STA`) when non-empty. |
| `server.max_connections` | `integer` (`usize`) | `1024` | `1024` | No (Restart) | Concurrent connection cap, applied **per listener** (TCP and TLS each get their own budget; `0` is clamped to `1`). |
| `server.connections_per_ip` | `integer` (`usize`) | `20` | `20` | Yes | Max concurrent connections per remote IP across all listeners. `0` = off. Loopback is exempt. Connections over the cap are closed immediately (plain FIN) and logged (at most one WARN per 10 s per listener). The count is shared between the TCP and TLS listeners and is decremented when the connection ends, however it ends. |
| `server.io_timeout_secs` | `integer` (`u64`) | `30` | `30` | Yes | Idle and stalled-writer timeout for a session, and TLS handshake timeout (`0` is clamped to `1`). |
| `server.max_station_slots` | `integer` (`usize`) | `10000` | `10000` | No (Restart) | Max `STATION` slots per client session (`0` = unlimited). |

Peer addresses are canonicalized before the per-IP check, so an IPv4 client seen through a dual-stack (`[::]`) listener as `::ffff:a.b.c.d` counts as `a.b.c.d`, and IPv4-mapped loopback is exempt like `127.0.0.0/8` and `::1`.

---

## `[auth]`

See the `crust-auth` crate for `users`, `restricted_stations` and the JWT keys (`jwt_hs256_secret`, `jwt_eddsa_public_key_pem`, `jwt_rs256_public_key_pem`, `jwt_issuer`, `jwt_audience`). A JWT without an `exp` claim is rejected.

---

## `[ringbuffer]` and `[shm]`

| Key | Type | `defaults.toml` | Description |
| :--- | :--- | :---: | :--- |
| `ringbuffer.path` | `string` | `""` | **Directory** holding the ring's segment files. Empty resolves to `$CRUSTCOMP_ROOT/var/data/seedcrust/ring/`. Startup fails if it is a file. |
| `ringbuffer.size_bytes` | `integer` (`usize`) | `268435456` | Total budget across segments, in bytes. |
| `ringbuffer.segment_bytes` | `integer` (`usize`) | `0` | Size of one segment file. `0` = `size_bytes / 64` within 64–256 MiB (so at most 64 segments up to a 16 GiB ring, then one per 256 MiB), or `size_bytes / 4` when that is smaller. An explicit value must be at least 16 KiB, at most 1 GiB, and at most `size_bytes / 2`. A record that does not fit in a segment is rejected. |
| `ringbuffer.flush_interval_ms` | `integer` (`u64`) | `1000` | How often Linux is asked to start writing new records back (`sync_file_range`, non-blocking; minimum 100). |
| `shm.enabled` | `bool` | `true` | Publishes waveforms to the `shm://` egress. |
| `shm.path` | `string` | `""` | `shm://` path or logical name; empty resolves under the configured shm dir. |
| `shm.slot_count` | `integer` (`u32`) | `4096` | Number of egress slots. |
| `shm.slot_data_capacity` | `integer` (`u32`) | `4352` | Bytes per egress slot. |

### Where the ring lives

`ringbuffer.path` chooses the disk. To keep the ring off a disk that is busy with archive writes, point it at a directory on another one:

```toml
[ringbuffer]
path = "/mnt/ring-disk/seedcrust"
size_bytes = 17179869184   # 16 GiB
```

The directory is created if missing and belongs to one `seedcrust` process. It holds `<first_seq>.seg` segments, a `.idx` summary per full segment, `meta` and `lock`. Do not put other files named `*.seg` there, and stop `seedcrust` before moving or emptying it.

### Sizing

A 512 B record takes 552 B in a segment, so the buffered time is about `size_bytes / (records_per_second * 552)`:

| `size_bytes` | Segments | Depth at 1,100 records/s | SeedLink v3 resume |
| :--- | :--- | :--- | :--- |
| 256 MiB (default) | 4 × 64 MiB | 7 min | full depth |
| 4 GiB | 64 × 64 MiB | 1.9 h | full depth |
| 16 GiB | 64 × 256 MiB | 7.9 h | reliable up to the last ~4.2 h |

The oldest segment is deleted whole, so the depth varies by one segment (`segment_bytes`). Sidecars add less than 1% on top of `size_bytes`.

**SeedLink v3 clients and deep rings.** A v3 sequence number has 24 bits and wraps after 2^24 records (about 4.2 h at 1,100 records/s, 8.6 GiB of 512 B records). A v3 client that was stalled for longer than that when it reconnects is resumed at the newest record carrying its number, without error, and misses everything in between. `seedcrust` logs `ring_loss` with `kind=v3_resume_ambiguous` when it resolves a v3 resume on a ring holding more than 2^24 records. A v4 client (and `crustarc`, which resumes by 64-bit sequence) always gets the full depth.

**Memory and restart.** The index takes one 56 B summary per stream per segment: with 3,900 streams, about 14 MiB at 64 segments and 56 MiB at 256, however many records are stored. A restart reads one sidecar per sealed segment and scans only the open segment, at most 256 MiB.

**Damaged or lost records.** Slots that fail their checksum, or a tail lost in a power cut, are skipped. A backfill that crosses them continues and `seedcrust` logs `ring_loss` with `kind=store_gap` and the number of Sequences missing; it does not fail the session.

### Upgrading from `ring.bin`

Versions before the segmented ring stored one `ring.bin` file. It is no longer read, and nothing is imported: the new ring starts empty with a new epoch, so consumers reset their sequence watermarks. `seedcrust` logs one warning while `var/data/seedcrust/ring.bin` exists; delete the file when convenient. If `ringbuffer.path` was set to a ring file, change it to a directory, or startup fails.

---

## `crustarc` and `crust-watcher` on the same node

With `source = "auto"` (`crustarc`) or `endpoint = "auto"` (a `crust-watcher` target), a loopback `seedlink_url`, and `seedcrust` installed and enabled in the same CrustComP root, both wait for that `seedcrust` and read its `shm://` ring. Start order does not matter. They fall back to SeedLink when the port accepts connections and no ring mapped by a running `seedcrust` is found: at once if `seedcrust` runs with `shm.enabled = false`, after 10 seconds if it does not answer. While they wait, `crustcomp status` shows `degraded`. A ring file that the running `seedcrust` does not have mapped for writing (`shm.path` changed, `shm://` switched off) is not read; neither is one when `/proc/<pid>/maps` cannot be read.

**A tunnel, a port forward or another SeedLink server on loopback:** write the address explicitly (`source = "slink://127.0.0.1:18000"`, or the same as a target `endpoint`). An explicit address is always taken literally.

**Records already archived.** A consumer without saved state reads the local ring from its oldest record. Adding `crustarc` later, or losing its State File, can therefore write records that are already in the archive. To avoid most of this, set `initial_overlap_secs = 0` in `etc/plugins/crustarc.toml` (CLI `-Fi:0`): records that overlap the end of an existing file by a second or more are skipped. It also skips older data that would fill a gap in such a file.

## `[drivers]`

`channel_capacity` (default `4096`) plus the driver arrays `chain`, `mseedscan`, `mseedfifo` and `legacy_pipe`. Each entry's fields are documented in `plugins/seedcrust/src/config.rs`.

### Driver health

Every driver has a `quiet_warn_secs` field: how many seconds without a record before the driver counts as quiet (`0` turns the check off). It defaults to `600` for `chain` and to `0` for `mseedscan`, `mseedfifo` and `legacy_pipe`, which can legitimately sit idle.

A driver that is not running (its task ended), or is quiet, logs one `WARN` when the problem starts and one `INFO` when it ends. While any driver has a problem the plugin reports `degraded` with the reason in `crustcomp status`. A SeedLink v4 `INFO CONNECTIONS` or `INFO ALL` request from a loopback client also returns a `drivers` array (`name`, `running`, `last_record`, `reconnects`, `last_error`, `problem`); other clients do not get the key.

Two entries with the same `name` get a suffix (`chain`, `chain#2`, ...) so that each has its own status. A `chain` driver logs a repeated connect or stream error at most once per 10 minutes, and credentials are removed from the logged and reported errors.

### The `chain` driver

`keepalive_secs` (default `0` = off) makes the driver probe a quiet upstream with an `INFO ID` request every that many seconds, so that a link without records is not dropped after `io_timeout_secs` (default `30`) and reconnected over and over. The upstream must answer the probe. A value above `io_timeout_secs` is lowered to it, because the client never probes otherwise; no existing config becomes invalid.

State File warnings (each names the driver and the path, and is logged at `WARN`):

- At every start with an empty `state_file`: the resume position is lost on a restart.
- When the State File cannot be read, and once when it has malformed lines (the count and the first one). A missing file is normal and not reported.
- When a save fails. A repeated failure is logged at most once per 10 minutes, and an `INFO` follows when a later save works.
- At every start or reload when two enabled `chain` entries use the same `state_file`: they overwrite each other's position. The config is still accepted.

### Reloading driver changes

Before a reload changes anything, every enabled driver entry is checked (a `chain` entry's endpoint and options, the path of an `mseedfifo` entry). If one is invalid, the reload fails with an error that names the driver, and auth and all running drivers stay as they were.

A driver that passes the check but fails to start during a reload (for example when its FIFO cannot be created) does not stop the later ones. It is listed as `not running` in the driver health, the next reload tries it again, and the first start error is returned and logged. At plugin startup a start error still stops the plugin.
