# `rust-anything` Analysis Inventory & Reference Checkouts

> Correction, 2026-12-28: where this note says "clean-room", read it as the intent at the time. Upstream source was read during development. See [PROVENANCE.md](../../PROVENANCE.md).

Measured inventory for Wayfinder ticket [#3](https://github.com/kroniz-utab/seedcrust/issues/3) (Map [#1](https://github.com/kroniz-utab/seedcrust/issues/1)). All numbers below were collected directly from the external read-only reference checkouts and local read-only `libmseed 3.1.11` using `rust-anything 3.3.0` (`rust-anything/analyze@1`).

---

## 1. Reference Checkouts

`/reference/` is gitignored in `/home/utabdev/seis-project/seedcrust/.gitignore`. `/home/utabdev/seis-project/seiscomp` is strictly read-only and verified unmodified (`git status --short` clean).

| Local Path | Upstream URL | Branch | Commit SHA | Commit Date & Subject | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `reference/seedlink` | `https://github.com/SeisComP/seedlink.git` | `main` (shallow `--depth 1`) | `18ae5c58723c4b1a8032dc254d26dfb8724f85ba` (`18ae5c5`) | `2026-11-13` — `[slarchive, purge_datafiles] Skip purging stations for keep < 0` | Contains `apps/seedlink/` (C++), `apps/3rd-party/slarchive/` (`1.8-sc3`, C), `apps/3rd-party/slinktool/` (`4.1b-sc3`, C), `libs/3rd-party/libslink/` (`2.7`, C), `libs/plugin/` (C/C++), `libs/slutils/` (C++), and `plugins/` (22 plugins + `lib330` + `reftek_libs`). |
| `reference/libslink` | `https://github.com/EarthScope/libslink.git` | `main` | `edd0a786b8d8068cc1eb4f0e96c312ae42a1d559` (`edd0a78`) | `2026-11-14` — `Update version to 4.4.0` | EarthScope `libslink 4.4.0` (release `2026.318`), full SeedLink v3.1 & FDSN v4.0 client library with vendored `mbedtls/` and 19 C/Python test files under `tests/`. |
| `reference/extras` | `https://github.com/SeisComP/extras.git` | `main` | `37e6c1d5c4436f4c9133094e7581533ebf90a545` (`37e6c1d`) | `2026-10-01` — `[mseedlite] Fix error in non-STEIM encodings` | Python-only repo (`nettab/`, `slmon/`, `utils/`). Contains `slmon/apps/slmon/{myconfig.py,slclient.py,slmon.py,slmon2.py,config/slmon.py}` and `utils/libs/python/seiscomp/mseedlite.py`. |
| `/home/utabdev/seis-project/seiscomp/src/system/libs/3rd-party/libmseed` | Local read-only checkout (`SeisComP/seiscomp`) | `v7` | `63547067bcaf369b4c17842656acd6882a10698b` (`6354706`) | `2026-11-19` — `Bump version to 7.5.0` | EarthScope `libmseed 3.1.11` (release `2025.303`, Apache-2.0) including bundled `yyjson.c`/`yyjson.h`. Strictly read-only. |

### `reference/seedlink` Directory Layout
- `apps/seedlink/` — Core C++ SeedLink server (`iosystem.cc`, `monitor.cc`, `mseed.cc`, `seedlink.cc`, `sproc.cc`, `steim1.cc`, `steim2.cc`, headers).
- `apps/3rd-party/slarchive/` — C archiving client (`src/{archive.c,dsarchive.c,slarchive.c,uthash.h}`). Note: located under `apps/3rd-party/slarchive`, not `apps/slarchive`.
- `apps/3rd-party/slinktool/` — C diagnostic/query client (`src/{archive.c,dsarchive.c,slinktool.c,slinkxml.c}`).
- `apps/utils/` — C++ helper (`load_timetable.cc`).
- `libs/3rd-party/libslink/` — Bundled `libslink 2.7` (`2019.283`, v3-only C client library).
- `libs/plugin/` — SeedLink `fd 63` plugin pipe protocol (`plugin.c`, `plugin.h`, plus C++ `plugin_channel.cc` and headers).
- `libs/slutils/` — C++ configuration/time/stream utilities (`conf_xml.cc`, `confbase.cc`, `qtime.cc`, `utils.cc`, headers).
- `plugins/` — 22 acquisition plugins (`chain_plugin`, `mseedscan_plugin`, `mseedfifo_plugin`, `caps_plugin`, `echopro_plugin`, `ewexport_plugin`, `ewexport_pasv_plugin`, `fs_plugin`, `gdrt_plugin`, `minilogger_plugin`, `naqsplugin`, `optodas_plugin`, `q330plugin`, `reftek_plugin`, `scream_plugin`, `scream2_plugin`, `serial_plugin`, `sockplugin`, `wave24_plugin`, `win_plugin`) plus `lib330/` and `reftek_libs/`.

---

## 2. `rust-anything` Tooling & Summary Matrix

- **Tool version:** `rust-anything 3.3.0` (JSON schema: `rust-anything/analyze@1`)
- **Supported `--lang` values:** `ts`, `python`, `c`, `go`, `ruby`, `java`, `kotlin`, `php`, `csharp` (**C++ is not supported**).
- **Command used:** `rust-anything analyze <target> --lang <c|python> --whole-app --json`

| Target | Lang | Shape | Pkgs | Src Files | Test Files | LOC | Units | Ready | Caution | Blocked | Keep | Parse Errs |
| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `reference/seedlink` (full repo) | `c` | `server` | 45 | 232 | 0 | 72,798 | 184 | 36 | 137 | 0 | 11 | 99 |
| `reference/seedlink/apps/3rd-party/slarchive` | `c` | `cli` | 2 | 4 | 0 | 2,619 | 4 | 0 | 4 | 0 | 0 | 3 |
| `reference/seedlink/apps/3rd-party/slinktool` | `c` | `cli` | 2 | 4 | 0 | 1,636 | 4 | 0 | 4 | 0 | 0 | 0 |
| `reference/seedlink/libs/3rd-party/libslink` (v2.7) | `c` | `cli` | 2 | 14 | 0 | 5,588 | 14 | 2 | 11 | 0 | 1 | 3 |
| `reference/seedlink/libs/plugin` | `c` | `library` | 1 | 4 | 0 | 479 | 4 | 0 | 4 | 0 | 0 | 3 |
| `reference/seedlink/plugins/mseedscan_plugin` | `c` | `cli` | 1 | 4 | 0 | 1,946 | 4 | 1 | 3 | 0 | 0 | 0 |
| `reference/seedlink/plugins/mseedfifo_plugin` | `c` | `cli` | 1 | 1 | 0 | 262 | 1 | 0 | 1 | 0 | 0 | 1 |
| `reference/libslink` (v4.4.0, total w/ `mbedtls/`) | `c` | `cli` | 5 | 195 | 19 | 159,949 | 159 | 46 | 97 | 0 | 16 | 85 |
| `reference/libslink` (core 12 units excl. `mbedtls/`) | `c` | — | — | 12 | 19 | 8,633 | 12 | 1 | 11 | 0 | 0 | 3 |
| `reference/extras` (full repo) | `python` | `cli` | 1 | 22 | 2 | 10,274 | 8 | 1 | 7 | 0 | 0 | 0 |
| `reference/extras` (full repo) | `c` | `library` | 16 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `reference/extras/slmon` | `python` | `cli` | 1 | 5 | 0 | 4,075 | 2 | 0 | 2 | 0 | 0 | 0 |
| `reference/extras/slmon/apps/slmon` (file-level) | `python` | `cli` | 1 | 5 | 0 | 4,075 | 5 | 2 | 3 | 0 | 0 | 0 |
| `seiscomp/.../libmseed` (v3.1.11, read-only) | `c` | `library` | 1 | 19 | 0 | 27,666 | 19 | 2 | 16 | 0 | 1 | 4 |

**Key cross-cutting finding:** Zero units across all targets received a hard `blocked` verdict, because `rust-anything` classifies C units with non-bridgeable struct/context signatures as `caution` (with `bridgeable: 0` and note: *"No export can cross the C ABI bridge (contexts, function pointers, structs by value, pointers it cannot pair with a length): bridge a wrapper with plain arguments, an API change"*) and classifies platform/endian/assembly-sensitive units as `keep`.

---

## 3. Target-by-Target Detailed Findings

### 3.1 `reference/seedlink` (Root `--lang c`)

- **Totals:** 45 packages, 232 source files, 0 test files, 72,798 LOC, 184 units (`36 ready`, `137 caution`, `0 blocked`, `11 keep`), 99 parse errors (largely caused by C++ `.h` headers parsed under `--lang c`).
- **Detected entry points (15):** `apps/3rd-party/slarchive/src/slarchive.c`, `apps/3rd-party/slinktool/src/slinktool.c`, `libs/3rd-party/libslink/example/slclient.c`, and 12 C acquisition plugins (`echopro`, `ewexport`, `ewexport_pasv` [server], `minilogger`, `mseedfifo`, `mseedscan`, `naqs`, `reftek_libs/util/timer`, `scream`, `scream2`, `sockplugin`, `win_plugin`).
- **Subsystem breakdown (seedlink-relevant and hardware plugins):**

| Subsystem | Units | LOC | Ready | Caution | Keep | Exports | Bridgeable | Parse-Err Units |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `apps/3rd-party/slarchive` | 4 | 2,619 | 0 | 4 | 0 | 4 | 1 | 3 |
| `apps/3rd-party/slinktool` | 4 | 1,636 | 0 | 4 | 0 | 18 | 1 | 0 |
| `apps/seedlink` (C++ headers only) | 15 | 1,705 | 2 | 11 | 2 | 0 | 0 | 13 |
| `libs/3rd-party/libslink` (v2.7) | 14 | 5,588 | 2 | 11 | 1 | 64 | 5 | 3 |
| `libs/plugin` | 4 | 479 | 0 | 4 | 0 | 9 | 4 | 3 |
| `libs/slutils` (+ `flex/`) (C++ headers) | 13 | 1,904 | 1 | 12 | 0 | 0 | 0 | 12 |
| `plugins/chain_plugin` (C helpers only) | 2 | 347 | 2 | 0 | 0 | 6 | 1 | 0 |
| `plugins/mseedscan_plugin` | 4 | 1,946 | 1 | 3 | 0 | 28 | 3 | 0 |
| `plugins/mseedfifo_plugin` | 1 | 262 | 0 | 1 | 0 | 0 | 0 | 1 |
| Out-of-scope hardware/vendor plugins (`caps`, `echopro`, `ewexport*`, `fs`, `gdrt`, `lib330`, `minilogger`, `naqs`, `reftek_libs`, `scream*`, `serial`, `sock`, `wave24`, `win`) | 123 | 56,312 | 28 | 87 | 8 | 519 | 180 | 64 |

- **`keep` units (11):** `apps/seedlink/monitor.h`, `apps/seedlink/sproc.h`, `libs/3rd-party/libslink/slplatform.c`, `plugins/caps_plugin/app.h`, `plugins/caps_plugin/libs/gempa/caps/`, `plugins/ewexport_pasv_plugin/ewexport_pasv_plugin.c`, `plugins/ewexport_plugin/ewexport_plugin.c`, `plugins/fs_plugin/fs_plugin.h`, `plugins/lib330/` (23,349 LOC), `plugins/reftek_libs/archive/purge.c`, `plugins/serial_plugin/serial_plugin.h`. All flagged for target-dependent platform/memory-layout/inline-asm checks.
- **External dependencies (91 unique headers):**
  - `fit=good` (13): POSIX headers (`<sys/types.h>`, `<unistd.h>`, `<sys/socket.h>`, `<netdb.h>`, `<sys/stat.h>`, `<fcntl.h>`, `<netinet/in.h>`, `<arpa/inet.h>`, `<dirent.h>`, `<pthread.h>`, `<sys/select.h>`, `<getopt.h>`, `<sys/wait.h>`) mapping to `std::fs`/`std::net`/`std::process`/`libc`/`clap`/`socket2`.
  - `fit=partial` (10): `<regex.h>` (`regex`, `fancy-regex`), `<syslog.h>` (`syslog`, `tracing`), `<libxml/{parser,xmlerror}.h>` (`quick-xml`), `<openssl/{asn1,ecdsa,err,evp,pem,x509}.h>` (`rustls`, `ring`).
  - `fit=unknown` (68): C++ STL/Boost/SeisComP headers leaked from `.h` files (`<string>`, `<iostream>`, `<boost/asio.hpp>`, `<seiscomp/...>`), internal `<libslink.h>`, `<plugin.h>`, `<libmseed.h>`, and OS-specific headers (`<sys/time.h>`, `<sys/resource.h>`, `<glob.h>`, `<termios.h>`, `<endian.h>`).

#### 3.1.1 Targeted Sub-Run: `reference/seedlink/apps/3rd-party/slarchive` (`1.8-sc3`)
- **Summary:** 2 packages, 4 source files, 0 test files, 2,619 LOC, 4 units (`0 ready`, `4 caution`, `0 blocked`, `0 keep`, 3 parse errors). Entry point: `src/slarchive.c` (`cli`). `start_here`: `['src/dsarchive.c']`.
- **Units:**

| Unit ID | Status | Score | Wave | LOC | Exports | Bridgeable | Primary Risks / Notes |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `src/uthash.h` | `caution` | 37 | 0 | 841 | 0 | 0 | Macro hash table (`reflection:75`, `integer-semantics:20`); 1 parse error. Replace with `std::collections::HashMap` / `indexmap`. |
| `src/dsarchive.c` | `caution` | 0 | 1 | 820 | 3 | 1 | `pointers:76`, `string-offsets:49`, `null-references:34`; 1 parse error; 3 unmapped deps (`<glob.h>`, `<sys/resource.h>`, `<libslink.h>`). Core SDS/BUD/custom layout writer & `RLIMIT_NOFILE` FD-cache eviction. |
| `src/archive.c` | `caution` | 71 | 2 | 60 | 1 | 0 | `string-offsets:5`, `pointers:2`; `bridgeable: 0` (passes `DataStreamGroup` struct pointer). |
| `src/slarchive.c` | `caution` | 1 | 3 | 898 | 0 | 0 | `pointers:123`, `string-offsets:36`, `null-references:53`; 1 parse error; CLI entry point + statefile loop + signal handling. |

- **Dependencies (13):** `fit=good`: `<dirent.h>`, `<fcntl.h>`, `<sys/stat.h>`, `<sys/types.h>` (`std::fs`, `std::process`, `libc`); `fit=partial`: 6 `<openssl/*.h>` headers (`rustls`, `ring` — used for optional ECDSA signature verification); `fit=unknown`: `<libslink.h>` (3 units — replaced by `crust-slink-proto`), `<glob.h>` (`glob`), `<sys/resource.h>` (`libc::getrlimit` / `rlimit`).

#### 3.1.2 Targeted Sub-Run: `reference/seedlink/apps/3rd-party/slinktool` (`4.1b-sc3`)
- **Summary:** 2 packages, 4 source files, 0 test files, 1,636 LOC, 4 units (`0 ready`, `4 caution`, `0 blocked`, `0 keep`, 0 parse errors). Entry point: `src/slinktool.c` (`cli`).
- **Units:** `src/dsarchive.c` (`caution`, score 13, wave 0, 432 LOC, `1/4` bridgeable), `src/slinkxml.c` (`caution`, score 34, wave 0, 275 LOC, `0/10` bridgeable — XML INFO formatter using `<libxml/parser.h>` -> `quick-xml`), `src/archive.c` (`caution`, score 53, wave 1, 132 LOC, `0/4` bridgeable), `src/slinktool.c` (`caution`, score 8, wave 2, 797 LOC, `0/0` bridgeable).

#### 3.1.3 Targeted Sub-Run: `reference/seedlink/libs/3rd-party/libslink` (`2.7`, v3-only)
- **Summary:** 2 packages, 14 source files, 0 test files, 5,588 LOC, 14 units (`2 ready`, `11 caution`, `0 blocked`, `1 keep`, 3 parse errors). `start_here`: `['strutils.c', 'genutils.c']`.
- **Notable units:**
  - `ready`: `genutils.c` (score 75, 148 LOC, `3/5` bridgeable), `strutils.c` (score 58, 117 LOC, `1/2` bridgeable).
  - `keep`: `slplatform.c` (score 23, 281 LOC — OS/endian/socket portability layer).
  - `caution` (all `bridgeable: 0` due to `SLCD*` context structs): `globmatch.c` (score 72, 153 LOC), `statefile.c` (score 71, 138 LOC), `gswap.c` (score 64, 117 LOC), `config.c` (score 58, 219 LOC), `libslink.h` (score 45, 328 LOC, import cycle w/ `slplatform.c`), `logging.c` (score 40, 334 LOC), `unpack.c` (score 40, 504 LOC), `example/slclient.c` (score 39, 291 LOC), `slutils.c` (score 9, 1,092 LOC), `msrecord.c` (score 7, 686 LOC), `network.c` (score 2, 1,180 LOC).

#### 3.1.4 Targeted Sub-Runs: In-Scope `seedlink` Plugin/Driver C Code
- **`libs/plugin/`** (1 pkg, 4 files, 479 LOC, 4 units, all `caution`, 3 parse errors on C++ headers):
  - `plugin.c` (`caution`, score 39, wave 0, 237 LOC, `4/9` exports directly bridgeable) — implements the `fd 63` `PLUGIN_FD` 60-byte LP64 wire framing (`send_raw3`, `send_mseed`, `send_log3`, `send_flush3`, etc.).
  - `plugin_channel.h` (67 LOC), `plugin_exceptions.h` (62 LOC), `plugin_module.h` (113 LOC) — C++ headers producing 1 parse error each under `--lang c`.
- **`plugins/mseedscan_plugin/`** (1 pkg, 4 files, 1,946 LOC, 4 units: `1 ready`, `3 caution`, 0 parse errors):
  - `seedutil.c` (`ready`, score 71, wave 0, 104 LOC, `3/3` bridgeable — miniSEED header/record helper).
  - `stack.c` (`caution`, score 67, wave 0, 100 LOC, `0/6` bridgeable — replace with `Vec`).
  - `rbtree.c` (`caution`, score 50, wave 1, 684 LOC, `0/19` bridgeable — replace with `BTreeMap`).
  - `mseedscan.c` (`caution`, score 0, wave 2, 1,058 LOC, CLI entry point; deps `<plugin.h>` [`unknown`], `<regex.h>` [`partial` -> `regex`/`fancy-regex`], POSIX fs headers [`good`]).
- **`plugins/mseedfifo_plugin/`** (1 pkg, 1 file, 262 LOC, 1 unit: `caution`, score 53, 1 parse error):
  - `mseedfifo_plugin.c` (CLI entry point; deps `<syslog.h>` [`partial`], `<getopt.h>` [`good` -> `clap`], POSIX fs headers [`good`]).

---

### 3.2 `reference/libslink` (EarthScope `libslink 4.4.0`, `--lang c`)

- **Totals (including vendored `mbedtls/`):** 5 packages, 195 source files, 19 test files, 159,949 LOC, 159 units (`46 ready`, `97 caution`, `0 blocked`, `16 keep`, 85 parse errors).
- **Split between core `libslink` vs. vendored `mbedtls/`:**
  - **Core `libslink` (12 units):** 8,633 LOC (`1 ready`, `11 caution`, `0 blocked`, `0 keep`, 3 parse errors on headers). Backed by **19 upstream test files** (C unit tests + Python v3/v4/TLS protocol spec tests in `tests/`).
  - **Vendored `mbedtls/` (147 units):** 151,316 LOC (`45 ready`, `86 caution`, `0 blocked`, `16 keep`, 82 parse errors). **Do not port `mbedtls/`** — replace entirely with pure-Rust TLS (`rustls` + `tokio-rustls` + `webpki-roots` / `rustls-native-certs`). The 16 `keep` units are all inside `mbedtls/` (`aesce.c`, `aesni.c`, `alignment.h`, `aria.c`, `bignum.c`, `bignum_core.c`, `cipher_wrap.c`, `constant_time.c`, `constant_time_impl.h`, `include/psa/`, `padlock.c`, `platform_util.c`, `sha256.c`, `sha512.c`, `ssl_misc.h`, `ssl_msg.c`) due to target-specific hardware crypto/constant-time asm.
- **Core `libslink 4.4.0` Units:**

| Unit ID | Status | Score | Wave | LOC | Exports | Bridgeable | Direct Tests | Primary Risks / Notes |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `globmatch.c` | `ready` | 59 | 0 | 211 | 1 | 1 | 2 | Leaf unit (`sl_globmatch`), directly bridgeable + upstream tests (`test_globmatch.c`). |
| `genutils.c` | `caution` | 28 | 2 | 556 | 12 | 5 | 0 | `pointers:41`, `null-references:21`, `integer-semantics:12`; 5/12 exports directly bridgeable (time/string helpers). |
| `network.c` | `caution` | 0 | 1 | 2,657 | 11 | 1 | 1 | `pointers:251`, `integer-semantics:97`, `string-offsets:75`; TCP/TLS I/O + v3/v4 handshake state machine; imports `mbedtls/*`. |
| `slutils.c` | `caution` | 0 | 2 | 2,306 | 26 | 0 | 0 | `pointers:241`, `null-references:104`, `string-offsets:45`; core SeedLink v3 & v4 packet collection, framing (`SE` 17B / `SL` 8B), `SLCD` context API (`bridgeable: 0` without plain-arg wrapper). |
| `config.c` | `caution` | 50 | 2 | 229 | 2 | 0 | 0 | Stream list config parser (`SLCD` context -> `bridgeable: 0`). |
| `payload.c` | `caution` | 50 | 2 | 263 | 2 | 0 | 0 | miniSEED v2/v3 payload metadata inspection (`bridgeable: 0`). |
| `statefile.c` | `caution` | 40 | 2 | 393 | 2 | 0 | 0 | `#V2` and legacy statefile read/write (`SLCD` context -> `bridgeable: 0`). |
| `logging.c` | `caution` | 39 | 1 | 393 | 8 | 0 | 0 | Logging callbacks (`bridgeable: 0`; replace with `tracing`). |
| `example/slclient.c` | `caution` | 24 | 0 | 426 | 0 | 0 | 0 | Reference CLI entry point (`cli`). |
| `libslink.h` | `caution` | 4 | 0 | 479 | 0 | 0 | 14 | Public API header; 1 parse error; pulls platform/socket headers. |
| `mseedformat.h` | `caution` | 52 | 1 | 686 | 0 | 0 | 0 | miniSEED header macro definitions (`reflection:212`); 1 parse error. |
| `slinternal.h` | `caution` | 92 | 1 | 34 | 0 | 0 | 1 | Internal header; 1 parse error. |

- **External dependencies (56 total):**
  - `fit=good` (10): POSIX socket/file/poll headers (`<unistd.h>`, `<sys/types.h>`, `<fcntl.h>`, `<sys/socket.h>`, `<sys/stat.h>`, `<arpa/inet.h>`, `<netdb.h>`, `<netinet/in.h>`, `<dirent.h>`, `<poll.h>`) -> `std::net`/`socket2`/`std::fs`/`mio`/`tokio`.
  - `fit=unknown` (46): predominantly `mbedtls/*`, `psa/*`, Windows (`<windows.h>`, `<winsock2.h>`, `<ws2tcpip.h>`), and ARM NEON headers from vendored `mbedtls/`. For core `libslink` on Linux `x86_64`, the only non-POSIX system headers are `<sys/time.h>`, `<sys/ioctl.h>`, `<sys/utsname.h>`, `<pwd.h>`, and `mbedtls/*` (replaced by `rustls`).

---

### 3.3 `reference/extras` (`--lang python` and `--lang c`) & `slmon`

- **`--lang c` on `reference/extras`:** 0 source files, 0 LOC, 0 units (pure Python repository).
- **`--lang python` on `reference/extras` (root):** 1 package, 22 source files, 2 test files, 10,274 LOC, 8 units (`1 ready`, `7 caution`, `0 blocked`, `0 keep`, 0 parse errors):
  - `utils/apps/` (`ready`, score 79, 289 LOC, `msrtsimul.py`)
  - `utils/libs/python/seiscomp/` (`caution`, score 36, 561 LOC, `logs.py` + `mseedlite.py`)
  - `slmon/apps/slmon/` (`caution`, score 0, 3,934 LOC, 4 files) and `slmon/apps/slmon/config/` (`caution`, score 81, 141 LOC, 1 file)
  - Out-of-scope `nettab/` (4 units, 5,349 LOC total, all `caution`).
- **Targeted sub-run on `reference/extras/slmon` (`--lang python`):** collapses `apps/slmon/` into 2 coarse units (`apps/slmon/` score 0, 3,934 LOC; `apps/slmon/config/` score 73, 141 LOC).
- **Targeted sub-run on `reference/extras/slmon/apps/slmon` (`--lang python`, file-level granularity):**
  - **Summary:** 1 package, 5 source files, 0 test files, 4,075 LOC, 5 units (`2 ready`, `3 caution`, `0 blocked`, `0 keep`, 0 parse errors). Entry points: `myconfig.py` (`cli`), `slmon2.py` (`cli`). `start_here`: `['myconfig.py', 'slclient.py', 'slmon.py', 'slmon2.py']`.

| Unit ID | Status | Score | Wave | LOC | Exports | Primary Risks / Notes |
| :--- | :---: | ---: | ---: | ---: | ---: | :--- |
| `myconfig.py` | `ready` | 66 | 0 | 145 | 6 | `dynamic-typing:13`, `division-semantics:7`, `exceptions:6`, `class-inheritance:3`, `string-offsets:2`. INI/station config helper (`configparser`). |
| `slclient.py` | `ready` | 59 | 0 | 133 | 4 | `string-offsets:7`, `dynamic-typing:5`, `division-semantics:4`, `dynamic-regex:2`. Lightweight Python SeedLink `INFO` client. |
| `slmon.py` | `caution` | 40 | 0 | 398 | 16 | `division-semantics:41`, `string-offsets:21`, `dynamic-typing:19`, `exceptions:8`. Legacy static-HTML SeedLink monitor. |
| `slmon2.py` | `caution` | 0 | 0 | 3,258 | 23 | `string-offsets:24`, `dynamic-typing:24`, `division-semantics:16`, `unordered-iteration:1`, `integer-semantics:1`, `concurrency:1`, `clock-and-random`. Modern latency/rollup monitor (`crust-watcher` JSON API semantics reference). |
| `config/` (`config/slmon.py`) | `caution` | 73 | 0 | 141 | 1 | SeisComP binding/config generator (`seiscomp` import); flagged as non-data-only export shape. |

- **External dependencies (2, both `fit=unknown`):**
  - `seiscomp` (used by 4 units) — SeisComP Python bindings (replaced by CrustComP plugin contract + `crust-slink-proto`).
  - `configparser` (used by 1 unit) — Python stdlib INI parser (replaced by `toml` / `configparser` crate or `crustcomp import` migration adapter).

---

### 3.4 Local `libmseed 3.1.11` (`/home/utabdev/seis-project/seiscomp/src/system/libs/3rd-party/libmseed`, Read-Only)

- **Summary:** 1 package, 19 source files, 0 test files, 27,666 LOC (17,668 LOC excluding `yyjson.c`), 19 units (`2 ready`, `16 caution`, `0 blocked`, `1 keep`, 4 parse errors). Shape: `library`.
- **`start_here`:** `['lookup.c', 'crc32c.c', 'packdata.c', 'msio.c', 'fileutils.c', 'parseutils.c', 'genutils.c', 'unpack.c', 'yyjson.c']` (note: exclude `yyjson.c`, replace with `serde_json`).

| Unit ID | Status | Score | Wave | LOC | Exports | Bridgeable | Primary Risks / Notes |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `lookup.c` | `ready` | 77 | 1 | 229 | 4 | 1 | `pointers:12`; encoding/sample-size lookup tables. |
| `crc32c.c` | `ready` | 58 | 1 | 389 | 1 | 1 | `pointers:47`, `integer-semantics:18`; CRC-32C checksum (directly bridgeable oracle for miniSEED v3). |
| `gmtime64.c` | `caution` | 63 | 1 | 153 | 1 | 0 | `integer-semantics:20`, `division-semantics:6`; `bridgeable: 0` (`struct tm*`). |
| `mseedformat.h` | `caution` | 52 | 1 | 636 | 0 | 0 | `reflection:209`; 1 parse error (header macros). |
| `msrutils.c` | `caution` | 50 | 1 | 359 | 9 | 0 | `MS3Record*` struct API (`bridgeable: 0`). |
| `packdata.c` | `caution` | 35 | 1 | 589 | 7 | 7 | `integer-semantics:64`, `pointers:50`; **all 7/7 exports directly bridgeable** (Steim-1, Steim-2, INT16/32, FLOAT32/64, TEXT encoders!). |
| `logging.c` | `caution` | 30 | 1 | 558 | 10 | 0 | Callback/varargs logger (`bridgeable: 0`; replace with `tracing`). |
| `msio.c` | `caution` | 26 | 1 | 653 | 8 | 4 | `pointers:63`, `null-references:23`; `4/8` bridgeable; optional `<curl/curl.h>` (`fit=good` -> `reqwest`/`ureq`). |
| `unpackdata.c` | `keep` | 21 | 1 | 809 | 0 | 0 | `pointers:68`, `platform-specific:6`, `integer-semantics:23`; marked `keep` for endian/bit-layout checks. Bridge via small plain-arg C oracle wrapper for Steim-1/2/IEEE decode differential testing. |
| `selection.c` | `caution` | 20 | 1 | 817 | 7 | 0 | `MS3Selections*` context (`bridgeable: 0`). |
| `fileutils.c` | `caution` | 13 | 2 | 967 | 16 | 6 | `pointers:130`, `null-references:47`; `6/16` bridgeable. |
| `parseutils.c` | `caution` | 9 | 3 | 1,278 | 4 | 3 | `pointers:318`, `integer-semantics:35`; `3/4` bridgeable (v2/v3 record detection & header parsing). |
| `extraheaders.c` | `caution` | 6 | 1 | 1,134 | 13 | 0 | `pointers:309`; wraps `yyjson` (`bridgeable: 0`; replace with `serde_json`). |
| `genutils.c` | `caution` | 0 | 2 | 1,840 | 27 | 19 | `pointers:213`, `string-offsets:28`; **19/27 exports directly bridgeable** (nstime/ISO/SID conversions, leap-second math, byte-order/string helpers). |
| `unpack.c` | `caution` | 0 | 2 | 1,456 | 9 | 4 | `pointers:253`, `integer-semantics:64`; `4/9` bridgeable (miniSEED v2/v3 unpackers). |
| `pack.c` | `caution` | 0 | 2 | 2,042 | 7 | 0 | `pointers:446`, `integer-semantics:98`; `MS3Record*` struct API (`bridgeable: 0` without wrapper). |
| `tracelist.c` | `caution` | 0 | 1 | 2,413 | 20 | 0 | `MS3TraceList*` context (`bridgeable: 0`). |
| `libmseed.h` | `caution` | 0 | 0 | 1,346 | 0 | 0 | Public header; 1 parse error. |
| `yyjson.c` | `caution` | 0 | 0 | 9,998 | 47 | 1 | Bundled JSON library; 1 parse error. **Do not port** — replace with `serde_json`. |

- **External dependencies (12):**
  - `fit=good` (4): `<sys/types.h>`, `<fcntl.h>`, `<sys/stat.h>` (`std::fs`/`std::process`/`libc`), `<curl/curl.h>` (`reqwest`/`ureq`, not needed for pure codec `crust-mseed`).
  - `fit=unknown` (8): endian/platform headers (`<endian.h>`, `<machine/endian.h>`, `<sys/endian.h>`, `<intrin.h>`, `<memory.h>`, `<sys/time.h>`, `<sys/timeb.h>`, `<windows.h>` — all replaced by Rust `std` primitives and `to_be_bytes`/`from_le_bytes`).

---

## 4. C++ Components Outside `rust-anything` AST Bridging

`rust-anything 3.3.0` does not parse or bridge C++. Across the three external checkouts, `reference/libslink` and `reference/extras` contain **0 C++ files**, while `reference/seedlink` contains **64 C++ source files totaling 34,088 lines**:

| Directory | C++ Files | Lines | Scope in SeedCrust v0.1 | Verification Strategy |
| :--- | ---: | ---: | :--- | :--- |
| `apps/seedlink/` | 7 | 8,659 | **Core in-scope (`seedcrust` server):** `iosystem.cc` (2,891), `monitor.cc` (2,212), `seedlink.cc` (2,153), `sproc.cc` (801, FIR out of scope v0.1), `steim2.cc` (254), `steim1.cc` (208), `mseed.cc` (140) | Clean-room pure Rust rewrite; verify wire behavior via black-box differential TCP/TLS replay against `libslink` tests & `slinktool`/`slarchive` clients. |
| `plugins/chain_plugin/` | 1 | 3,045 | **In-scope (`chain` Driver):** `chain_plugin.cc` (3,045) | Clean-room Rust `chain` driver over `crust-slink-proto`; black-box differential cascade tests. |
| `libs/slutils/` | 4 | 740 | **Reference only:** `conf_xml.cc` (310), `utils.cc` (193), `qtime.cc` (167), `confbase.cc` (70) | Replaced by CrustComP TOML config, `chrono`/`jiff`/nstime, and Rust std. |
| `libs/plugin/` | 1 | 149 | **Reference only:** `plugin_channel.cc` (149); C wire protocol is in `plugin.c` (237 LOC, `4/9` bridgeable) | `plugin.c` provides the exact 60B LP64 `fd 63` framing oracle. |
| `apps/utils/` | 1 | 329 | Out of scope (`load_timetable.cc`) | N/A |
| Hardware/vendor plugins (`serial_plugin` 9,035; `caps_plugin` 5,277; `fs_plugin` 2,402; `wave24_plugin` 2,156; `q330plugin` 967; `reftek_plugin` 790; `gdrt_plugin` 539) | 50 | 21,166 | **Explicitly out of scope for v0.1** (per Map #1) | N/A |

---

## 5. Available Local Oracle & Compiler Tooling

Checked on the development host (`Linux x86_64`):

| Tool / Library | Status | Path / Version | Implication for Differential Oracles & `rust-anything` |
| :--- | :---: | :--- | :--- |
| `gcc` / `cc` / `g++` | Installed | `/usr/bin/gcc` — `gcc (Ubuntu 15.2.0-16ubuntu1) 15.2.0` | Ready to compile C bridges (`rust-anything record`/`diff`) and standalone C test harnesses (`libmseed`, `libslink`, `slarchive`, `slinktool`). |
| `make` | Installed | `/usr/bin/make` | Ready for Makefile-based reference builds (`reference/libslink`, `reference/seedlink/libs/3rd-party/libslink`). |
| `rustc` / `cargo` | Installed | `/home/utabdev/.cargo/bin/rustc` — `rustc 1.100.0 (0ef1bc386 2026-11-09)` | Ready for Rust 2024 edition workspaces and `rust-anything` crates. |
| `python3` | Installed | `/usr/bin/python3` — `Python 3.14.4` | Ready to run `reference/libslink/tests/runtests.py` (protocol v3/v4/TLS mock suite) and Python `rust-anything` recording on `slmon` (`slclient.py`, `myconfig.py`). |
| `rust-anything` | Installed | `rust-anything 3.3.0` | Ready for `bridge`, `record`, `diff`, `bench`, `gate`, `app` commands. |
| `clang` | Not installed | — | Not required while `gcc` is present (`CC=gcc`). |
| `cmake` / `pkg-config` | Not installed | — | Required only if building full SeisComP C++ `seedlink` from CMake; not needed for `Makefile`-based `libslink` or direct `gcc` compilation of `libmseed` / `slarchive`. |
| `slinktool` / `slarchive` / `seedlink` / `seiscomp` / `ringserver` | Not installed | — | No pre-installed SeisComP binaries on host. `reference/libslink/tests/` provides an automated Python mock server + C harness (`slharness.c`, `test_spec_v3.py`, `test_spec_v4.py`, `test_tls.py`) buildable with `gcc` + `make`; `slinktool` and `slarchive` C sources can also be compiled with `gcc` once `libxml2-dev`/`libssl-dev` (or `-DNO_OPENSSL`) flags are provided if binary replay oracles are needed. |
| `obspy` / `libssl-dev` / `libxml2-dev` | Not installed | — | Optional future CI/dev additions if live ObsPy or OpenSSL/libxml2-linked `slarchive`/`slinktool` differential replay is added. |

---

## 6. Actionable Implications for Downstream Porting

1. **Direct `rust-anything` C-ABI oracle targets (highest leverage):**
   - `libmseed 3.1.11` (read-only): `crc32c.c` (`1/1`), `lookup.c` (`1/4`), `packdata.c` (`7/7` — Steim-1/2 & primitive encoders!), `genutils.c` (`19/27` — nstime/ISO/SID math), `unpack.c` (`4/9`), `parseutils.c` (`3/4`), plus thin plain-arg C oracle wrappers (stored inside `seedcrust`, never inside `seiscomp`) for `unpackdata.c` and `pack.c`. Skip `yyjson.c` (`serde_json`).
   - EarthScope `libslink 4.4.0`: `globmatch.c` (`1/1`), `genutils.c` (`5/12`), `network.c` (`1/11`), plus its 19-file `tests/` suite (`test_spec_v3.py`, `test_spec_v4.py`, `test_tls.py`, `test_statefile.c`, `test_payload.c`) as a black-box protocol compliance harness. Skip vendored `mbedtls/` (147 units / 151k LOC -> `rustls`).
   - `reference/seedlink/libs/plugin/plugin.c` (`4/9` bridgeable) and `plugins/mseedscan_plugin/seedutil.c` (`3/3` bridgeable).
2. **Targets requiring plain-arg C wrappers or black-box replay (because `bridgeable == 0` or C++):**
   - `apps/seedlink/*.cc` (8,659 LOC C++) and `plugins/chain_plugin/chain_plugin.cc` (3,045 LOC C++) -> black-box TCP/TLS & `fd 63` replay tests.
   - `slarchive` (`dsarchive.c`, `slarchive.c`, `archive.c`) -> filesystem/statefile/FD-eviction black-box differential tests; replace `uthash.h` with `HashMap`/`indexmap`.
   - `slmon` (`slclient.py`, `myconfig.py`, `slmon2.py`) -> direct Python unit recording on `slclient.py`/`myconfig.py` and fixture-driven `INFO STREAMS` XML/JSON differential tests for `slmon2.py` latency/rollup logic in `crust-watcher`.
