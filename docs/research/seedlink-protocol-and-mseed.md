# SeedLink Protocol, `SeisComP/seedlink`, `libmseed`, and `$rust-anything` Research

This document captures primary-source findings for Phase 1 (**SeedCrust**): the SeedLink v3.1 and FDSN SeedLink v4.0 wire protocols, `SeisComP/seedlink` and `slmon` internals, the bundled `libmseed 3.1.11` C library, `$rust-anything` static analysis results, and Rust ecosystem crates.

---

## 1. SeedLink Protocol Specification (v3.1 vs. FDSN v4.0)

Primary sources: FDSN SeedLink v4 specification (`docs.fdsn.org`), SeisComP SeedLink documentation, and EarthScope `libslink` / `ringserver` protocol implementation (`slutils.c`, `SLHEADSIZE_V3`, `SLHEADSIZE_V4`).

### 1.1 Transport & Session State Machine
- **Transport:** TCP/IP stream.
  - Default unencrypted port: **`18000`** (supports both SeedLink v3 and SeedLink v4 via negotiation).
  - Default TLS-encrypted port (v4): **`18500`**.
- **Two-Phase Session Lifecycle:**
  1. **Handshaking Phase:** Client sends ASCII command lines terminated by `\r\n` (or `\n`). Server responds with ASCII `OK\r\n` or `ERROR\r\n` (or capability/info payloads). Client configures protocol version, authentication, station/stream selectors, and start mode (`DATA`, `TIME`, `FETCH`).
  2. **Data Transfer Phase:** Triggered by `END` (real-time streaming; legacy single-station mode also allows direct `DATA`/`TIME`/`FETCH` without `STATION`) or `ENDFETCH` (v4 bounded backfill). Once streaming starts, the server pushes binary SeedLink packets down the socket. During data transfer, only inline `INFO <level>` queries and `BYE` are accepted.

### 1.2 Command Set Comparison

| Command | v3.1 | v4.0 | Behavior |
| :--- | :--- | :--- | :--- |
| `HELLO` | Yes | Yes | Returns 2-line server identification (software/version + network/organization), plus capability tokens in v4 (e.g., `SLPROTO:4.0`). |
| `SLPROTO <ver>` | No | Yes | Explicitly selects protocol version (e.g., `SLPROTO 4.0`, `SLPROTO 3.1`). |
| `USERAGENT <str>` | No | Yes | Identifies client software/version for server diagnostics (`INFO CONNECTIONS`). |
| `AUTH <user> <pass>` / token | Extension | Yes | Authenticates client for restricted streams or stations. |
| `CAT` | Yes | Deprecated | Plain-text station listing (superseded by `INFO STATIONS`). |
| `STATION <sta> [<net>]` | Yes | Yes | Enters station context for multi-station negotiation (`SELECT`, `DATA`, `TIME`, `FETCH`). Supports FDSN wildcards (`*`, `?`) in v4. |
| `SELECT <pattern>` | Yes | Yes | Filters streams within current station (v3: `[LL]CCC[.T]` like `00BHZ.D` or `!pattern` negation; v4: FDSN SourceID / `L_C_S` patterns). |
| `DATA [seq [time]]` | Yes | Yes | Begins real-time streaming from ringbuffer sequence `seq` (v3: 24-bit hex; v4: 64-bit decimal) or live edge if omitted/0. |
| `TIME <start> [end]` | Yes | Yes | Begins streaming from UTC timestamp (`YYYY,MM,DD,HH,MM,SS` or ISO-8601 in v4), optionally bounded by end time. |
| `FETCH [seq [time]]` | Yes | Yes | Requests buffered historical packets and closes/stops at end of current buffer (`END` / `ENDFETCH`). |
| `BATCH` | Yes | Deprecated | Suppresses per-command `OK` replies during handshake batching. |
| `END` | Yes | Yes | Transitions multi-station handshake into continuous streaming mode. |
| `ENDFETCH` | No | Yes | Transitions into finite fetch mode (terminates cleanly when requested buffer/time range completes). |
| `INFO <level>` | Yes | Yes | Queries server metadata (`ID`, `CAPABILITIES`/`CAP`, `FORMATS`, `STATIONS`, `STREAMS`, `GAPS`, `CONNECTIONS`, `ALL`). Returns XML in v3, JSON in v4. |
| `BYE` | Yes | Yes | Gracefully terminates the session. |

### 1.3 Wire Packet Framing

#### SeedLink v3 Framing (Fixed 520 Bytes)
| Offset | Size | Field | Value / Encoding |
| :--- | :--- | :--- | :--- |
| `0..2` | 2 B | Signature | ASCII `"SL"` (or `"SLINFO"` for 8-byte INFO header) |
| `2..8` | 6 B | Sequence / Info Flag | 6 uppercase ASCII hex digits (`000000`–`FFFFFF`, wrapping 24-bit sequence); for INFO packets: bytes `0..6` = `"SLINFO"`, byte `6` = `' '` (last packet) or `'*'` (more packets follow), byte `7` = `' '` or terminator |
| `8..520` | 512 B | Payload | Fixed 512-byte **miniSEED v2** record (or XML chunk for `SLINFO`) |

#### SeedLink v4 Framing (17-Byte Fixed Header + Variable StationID + Variable Payload)
Per FDSN SeedLink v4 specification and EarthScope `libslink` (`SLHEADSIZE_V4 = 17`, `SIGNATURE_V4 = "SE"`):

| Offset | Size | Field | Type & Endianness | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0..2` | 2 B | Signature | `CHAR[2]` | ASCII `"SE"` |
| `2` | 1 B | Data Format | `CHAR` (`u8`) | Payload format code (e.g., `'2'` = miniSEED v2, `'3'` = miniSEED v3, `'J'` = JSON) |
| `3` | 1 B | Subformat | `CHAR` (`u8`) | Format sub-variant (for `'J'`: `'I'` = INFO reply, `'E'` = error reply) |
| `4..8` | 4 B | Payload Length | `u32` **little-endian** | Byte length of payload immediately following Station ID |
| `8..16` | 8 B | Sequence Number | `u64` **little-endian** | 64-bit monotonic sequence number (eliminates 24-bit wraparound) |
| `16` | 1 B | Station ID Length | `u8` | Length $N$ in bytes of the Station ID string |
| `17..17+N` | $N$ B | Station ID | UTF-8 / ASCII `CHAR[N]` | FDSN/network station identifier (e.g., `XFDSN:GE_UGM` or `GE_UGM`) |
| `17+N..` | $L$ B | Payload | `u8[L]` | Variable-length miniSEED v2, miniSEED v3, or JSON payload |

---

## 2. `SeisComP/seedlink` and `SeisComP/extras` (`slmon`) Architecture

*(Note: `SeisComP/seedlink` and `SeisComP/extras` are not yet cloned in `seiscomp/src/base/`; architectural details below come from `SeisComP/seedlink`, `SeisComP/extras`, and SeisComP docs.)*

### 2.1 `SeisComP/seedlink` Directory Structure
- **`apps/seedlink/` (`seedlink.cc`, C++):**
  - Single core server managing TCP listener (`18000`), client session state machines, circular ringbuffer (`BufferStore` with RAM cache + disk segment backing under `filebase`), and child acquisition plugin supervision.
  - **`StreamProcessor`:** Converts raw integer sample blocks (via `streams.xml` and FIR coefficient files `filters.fir`) through decimation stages into 512-byte Steim-1/Steim-2 miniSEED records before feeding the ringbuffer.
- **`libs/libslink/` (C):** Client protocol library implementing SeedLink handshake, packet framing, and state recovery.
- **`apps/slarchive/` (C):** Reference SeedLink client that streams records from `seedlink` and writes daily files into SDS (`<SDSdir>/<YEAR>/<NET>/<STA>/<CHAN>.D/...`), BUD, or custom directory layouts, tracking sequence numbers in state files for gap-free restarts.
- **`plugins/` (External Process Plugins):**
  - Spawned as child processes by `seedlink` (configured via `seedlink.ini`).
  - Communicate over a dedicated pipe **file descriptor `63`** (`PLUGIN_FD`, duplicated via `dup2` before `exec`).
  - C/C++ plugin API (`plugin.h`, `PLUGIN_INTERFACE_VERSION = 3`):
    - `send_raw3(...)` — pushes raw timestamped integer samples (`struct ptime`) into `StreamProcessor`.
    - `send_mseed(...)` — injects pre-formatted 512-byte miniSEED records directly into the ringbuffer.
    - `send_log3(...)` — injects station log text wrapped as `LOG` miniSEED packets.
  - Built-in acquisition plugins include `chain_plugin` (upstream SeedLink cascade), `mseedscan_plugin` (recursive filesystem scanner), `mseedfifo_plugin` (named FIFO ingestion), `ewexport_plugin` (Earthworm `export_ack`), `scream_plugin` (Guralp), `lib330` (Quanterra Q330), and `reftek_libs`.
- **SeisComP v7 Modernization (`seedlink4`):** Adds SeedLink 4.0 and miniSEED 3 support alongside `sl3plug`, `chain4_plugin`, and `slarchive4`.

### 2.2 `slmon` (`SeisComP/extras`)
- Implemented primarily in Python (`slmon.py`) configured via `slmon.cfg` / station bindings.
- Connects periodically to a SeedLink server over TCP, issues `INFO STREAMS` (and `INFO STATIONS`), parses the XML response, computes packet latency (`now - last_data`), detects gaps/offline channels, and emits static HTML dashboards.

---

## 3. Local `libmseed 3.1.11` Analysis & `$rust-anything` Assessment

### 3.1 Bundled `libmseed` Inventory
Located at `seiscomp/src/system/libs/3rd-party/libmseed/` (`README.md:1-32`, `libmseed.h:1-34`):
- **Version:** `3.1.11` (Release `2025.303`, Copyright EarthScope Data Services, **Apache-2.0 License**).
- **Capabilities:** Full miniSEED **v2 and v3** read/write (`unpack.c`, `pack.c`), Steim-1/2 and integer/float/text encoding (`packdata.c`, `unpackdata.c`), CRC-32C hardware/table checksums (`crc32c.c`), leap-second-aware nanosecond time (`gmtime64.c`, `genutils.c`), FDSN Source Identifiers (`lookup.c`, `parseutils.c`), extra headers JSON via `yyjson.c` (`extraheaders.c`), trace lists (`tracelist.c`), selections (`selection.c`), and file/URL I/O (`fileutils.c`, `msio.c`).

### 3.2 `rust-anything 3.3.0 analyze --whole-app` Results on `seiscomp`
Running `rust-anything 3.3.0 analyze /home/utabdev/seis-project/seiscomp --whole-app` revealed crucial scope and tooling boundaries:
- **Supported languages in `rust-anything 3.3.0`:** `ts, python, c, go, ruby, java, kotlin, php, csharp`. Note: **C++ is not directly parsed/bridged by `rust-anything`.**
- **`--lang c` analysis:** Found 17 packages, 49 source files (42,786 lines), 0 test files, 37 units (`12 ready`, `22 caution`, `0 blocked`, `3 keep`):
  - `src/system/apps/utils/` (all small C lock/watchdog tools: `crr_watchdog.c` readiness 95, `lockutil.c` 77, `timeout.c` 75, `trylock.c` 86, `waitlock.c` 79, `run_with_lock.c` 65).
  - `src/system/libs/3rd-party/libmseed/`:
    - `lookup.c` (229 lines, readiness 77), `gmtime64.c` (153 lines, readiness 63), `crc32c.c` (389 lines, readiness 58), `msrutils.c` (359 lines, readiness 50), `packdata.c` (589 lines, readiness 35), `logging.c` (558 lines, readiness 30), `msio.c` (653 lines, readiness 26), `unpackdata.c` (809 lines, `keep`, readiness 21 — platform/endian/bit checks), `selection.c` (817 lines, 20), `extraheaders.c` (1,134 lines, 6), `tracelist.c` (2,413 lines, 0), `fileutils.c` (967 lines, 13), `genutils.c` (1,840 lines, 0), `pack.c` (2,042 lines, 0), `unpack.c` (1,456 lines, 0), `parseutils.c` (1,278 lines, 9), `yyjson.c` (9,998 lines — replace with `serde_json`).
- **`--lang python` analysis:** Found 2 packages, 15 source files (4,359 lines), 9 units:
  - `kernel.py` (319 lines, readiness 67), `shell.py` (481 lines, readiness 58), `seiscomp-control.py` (1,362 lines in unit, **blocked** due to dynamic `importlib.import_module` at line 155).

### 3.3 Hybrid `$rust-anything` Porting Strategy
1. **Direct C-ABI Unit Bridging & Characterization (`rust-anything` loop: `bridge -> record -> port -> build -> diff -> bench -> gate`):**
   - Use `rust-anything` directly on **C** reference code: local `libmseed 3.1.11` (Steim-1/2 pack/unpack, CRC-32C, miniSEED v2/v3 header parsing, SourceID matching, high-res timestamps) and, once `SeisComP/seedlink` is cloned for reference, `libslink` and `slarchive` C logic.
   - Replace `yyjson.c` with `serde_json` rather than porting 10k lines of C JSON code.
2. **Whole-App Tracking & Differential Black-Box Testing (`rust-anything/whole-app.md`):**
   - Maintain `rust/MAP.md`, `rust/DECISIONS.md`, and `rust/GLOSSARY.md` across all sessions.
   - Because SeisComP's `seedlink.cc` is C++ (outside `rust-anything`'s AST bridge) and CrustComP intentionally replaces SeisComP's heavyweight IPC/CLI with a cleaner modular Rust design, verify SeedCrust's wire protocol behavior via **black-box differential TCP/TLS replay tests** against reference `seedlink`, `slinktool`, and `slarchive` / `ObsPy` clients (`rust/app-cases/`).
   - For `slmon.py` (`SeisComP/extras`), we can inspect it once cloned and test `crust-watcher` outputs differentially against `slmon`.

---

## 4. Rust Seismology Ecosystem Crate Evaluation

Verified against `crates.io` and `docs.rs`:

| Crate | Version | License | Scope & Strengths | Risks / Assessment |
| :--- | :--- | :--- | :--- | :--- |
| **`miniseed-rs`** | `0.2.2` | Apache-2.0 | Pure Rust, `#![forbid(unsafe_code)]`, zero C deps, miniSEED v2 & v3 auto-detect, Steim-1/2 encode/decode, INT16/32, FLOAT32/64, CRC-32C, FDSN SourceID | Early `0.2.x` crate; verify edge cases (big/little-endian v2 blockettes, 1000/1001 timing quality, leap seconds, extra headers) against `libmseed 3.1.11` using `rust-anything` cases. |
| **`seedlink-rs-protocol`** | `0.4.0` | Apache-2.0 | Pure Rust, zero unsafe, SeedLink v3 (520B) & v4 (17B header + variable payload) frame/command parser & serializer (14 command types) | Early `0.4.x` crate; evaluate or fork/vendor protocol codec into `crust-slink-proto` so we control v3 `SLINFO` chunking, `BATCH`, legacy quirks, and zero-copy framing. |
| **`stationxml-rs`** | `0.2.4` | Apache-2.0 | Pure Rust, FDSN StationXML 1.2 & SeisComP SC3ML (v0.6–0.13) bidirectional conversion, full pole-zero/FIR response model | Strong candidate for Phase 4 (`crust-inv`) rather than duplicating SC3ML XML parser work from scratch. |
| **`mseedio`** | `0.x` | Open Source | `no_std` miniSEED v3 focus | Narrower v2 support than `miniseed-rs`. |
| **`libmseed` (Rust)** / **`mseed` (FFI)** | Various | Apache-2.0 / MIT | Pure Rust port or C FFI wrapper around EarthScope `libmseed` | FFI `mseed` reintroduces C compilation & unsafe pointers (only useful for differential test oracle, never production binary if pure Rust is chosen). |

### Recommendation for Phase 1 Crates
- **Do not link C `libmseed` via FFI in production** — keep CrustComP binaries 100% pure Rust (small static musl/glibc binaries, memory-safe packet parsing on untrusted network inputs).
- **Use local C `libmseed 3.1.11` as our `rust-anything` ground-truth test oracle**: write or adapt pure-Rust `crust-mseed` (optionally starting from `miniseed-rs` patterns/crate if evaluated clean) and prove 100% parity against `libmseed 3.1.11` on real-world and adversarial miniSEED v2/v3 waveforms via `rust-anything diff` and `fuzz`.
- Similarly, build/own `crust-slink-proto` as a `no_std`-friendly, zero-copy `bytes`-backed codec verified against `libslink` / `slinktool` / `ObsPy` / SeisComP `seedlink`.
