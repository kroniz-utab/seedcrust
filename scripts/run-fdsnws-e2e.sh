#!/usr/bin/env bash
set -euo pipefail

# Run the Rust FDSNWS Supervisor E2E suite and, when optional .venv / ObsPy / fdsnws_fetch
# tools are installed, execute live Python client parity checks against crust-fdsnws.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

resolve_crustcomp_bin() {
  if [[ -n "${CRUSTCOMP_BIN:-}" && -x "$CRUSTCOMP_BIN" ]]; then
    printf '%s\n' "$CRUSTCOMP_BIN"
    return 0
  fi
  if command -v crustcomp >/dev/null 2>&1; then
    command -v crustcomp
    return 0
  fi
  if [[ -x "$HOME/.local/bin/crustcomp" ]]; then
    printf '%s\n' "$HOME/.local/bin/crustcomp"
    return 0
  fi
  return 1
}

echo "=== Building SeedCrust plugin binaries for Supervisor E2E ==="
cargo build -p seedcrust -p crustarc -p crust-watcher -p crust-fdsnws

echo "=== Running Rust FDSNWS Supervisor E2E suite ==="
cargo test -p seedcrust-e2e --test fdsnws_supervisor_e2e -- --nocapture

# Detect optional Python environment (.venv or system PATH) for ObsPy / fdsnws_fetch parity.
PYTHON_BIN="python3"
if [[ -x "$ROOT_DIR/.venv/bin/python" ]]; then
  PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
  export PATH="$ROOT_DIR/.venv/bin:$PATH"
fi

HAS_OBSPY=0
if "$PYTHON_BIN" -c "import obspy; from obspy.clients.fdsn import Client; from obspy.clients.fdsn.wadl_parser import WADLParser" >/dev/null 2>&1; then
  HAS_OBSPY=1
fi

HAS_FDSNWS_FETCH=0
if command -v fdsnws_fetch >/dev/null 2>&1; then
  HAS_FDSNWS_FETCH=1
fi

if [[ "$HAS_OBSPY" -eq 0 && "$HAS_FDSNWS_FETCH" -eq 0 ]]; then
  echo "[skip] Optional Python E2E parity skipped: neither .venv/obspy nor fdsnws_fetch is installed."
  exit 0
fi

if ! CRUSTCOMP_BIN="$(resolve_crustcomp_bin)"; then
  echo "[skip] crustcomp binary not found in PATH or ~/.local/bin; skipping Python client parity."
  exit 0
fi

FDSNWS_BIN="$ROOT_DIR/target/debug/crust-fdsnws"
if [[ ! -x "$FDSNWS_BIN" ]]; then
  FDSNWS_BIN="$ROOT_DIR/target/release/crust-fdsnws"
fi
if [[ ! -x "$FDSNWS_BIN" ]]; then
  echo "ERROR: missing compiled crust-fdsnws binary at $FDSNWS_BIN" >&2
  exit 1
fi

TMP_ROOT=""
NODE_ROOT=""
STUB_PID=""
CLEANUP_DONE=0
cleanup() {
  if [[ "$CLEANUP_DONE" -eq 1 ]]; then
    return
  fi
  CLEANUP_DONE=1
  if [[ -n "$STUB_PID" ]]; then
    kill "$STUB_PID" >/dev/null 2>&1 || true
    wait "$STUB_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$NODE_ROOT" && -d "$NODE_ROOT" ]]; then
    "$CRUSTCOMP_BIN" --root "$NODE_ROOT" stop >/dev/null 2>&1 || true
  fi
  if [[ -n "$TMP_ROOT" && -d "$TMP_ROOT" ]]; then
    rm -rf "$TMP_ROOT"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

TMP_ROOT="$(mktemp -d /tmp/sc-py-e2e-XXXXXX)"
MKT_DIR="$TMP_ROOT/mkt"
mkdir -p "$MKT_DIR/dist"

# Build an isolated temporary webservices marketplace without mutating tracked marketplace.toml.
"$PYTHON_BIN" - "$ROOT_DIR/plugins/crust-fdsnws/plugin.toml" "$FDSNWS_BIN" "$CRUSTCOMP_BIN" "$MKT_DIR" <<'PY'
import hashlib, json, os, subprocess, sys, tomllib

manifest_path, bin_path, crustcomp_bin, mkt_dir = sys.argv[1:5]
with open(manifest_path, "rb") as f:
    m = tomllib.load(f)

archive_rel = f"dist/crust-fdsnws-{m['version']}.tar.zst"
archive_abs = os.path.join(mkt_dir, archive_rel)
subprocess.run(
    [
        crustcomp_bin,
        "plugin",
        "pack",
        os.path.dirname(manifest_path),
        "--bin",
        bin_path,
        "--out",
        archive_abs,
        "--license",
        os.path.join(os.path.dirname(manifest_path), "../../LICENSE"),
        "--notice",
        os.path.join(os.path.dirname(manifest_path), "../../NOTICE"),
    ],
    check=True,
)
with open(archive_abs, "rb") as af:
    sha = hashlib.sha256(af.read()).hexdigest()

q = json.dumps
lines = [
    "[marketplace]",
    'name = "seedcrust"',
    'description = "Temporary E2E webservices marketplace"',
    "",
    "[[plugins]]",
    f"name = {q(m['name'])}",
    f"version = {q(m['version'])}",
    f"description = {q(m.get('description', ''))}",
    f"archive = {q(archive_rel)}",
    f"sha256 = {q(sha)}",
    f"crustcomp_api = {q(m['crustcomp_api'])}",
    f"ipc_proto = {q(m['ipc_proto'])}",
    f"os = {q(m['os'])}",
    f"arch = {q(m['arch'])}",
    f"dependencies = [{', '.join(q(d) for d in m.get('dependencies', []))}]",
    "",
    "[bundles]",
    'webservices = ["crust-fdsnws"]',
    "",
]
with open(os.path.join(mkt_dir, "marketplace.toml"), "w", encoding="utf-8") as mf:
    mf.write("\n".join(lines))
PY

NODE_ROOT="$TMP_ROOT/root"
"$CRUSTCOMP_BIN" --root "$NODE_ROOT" init >/dev/null
mkdir -p "$NODE_ROOT/etc/inventory" "$NODE_ROOT/var/data/archive/2024/IU/ANMO/BHZ.D" "$NODE_ROOT/var/data/crust-fdsnws/quakeml"

cat > "$NODE_ROOT/etc/inventory/stations.xml" <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.0">
  <Network code="IU">
    <Station code="ANMO">
      <Latitude>34.9459</Latitude>
      <Longitude>-106.4572</Longitude>
      <Elevation>1850.0</Elevation>
      <Site><Name>Albuquerque, New Mexico, USA</Name></Site>
      <Channel code="BHZ" locationCode="00">
        <Latitude>34.9459</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1850.0</Elevation>
        <SampleRate>100.0</SampleRate>
      </Channel>
    </Station>
  </Network>
</FDSNStationXML>
XML

# Seed a deterministic 512-byte big-endian Int32 miniSEED v2 record at 2024-06-15T12:00:00Z (doy 167).
"$PYTHON_BIN" - "$NODE_ROOT/var/data/archive/2024/IU/ANMO/BHZ.D/IU.ANMO.00.BHZ.D.2024.167" <<'PY'
import struct, sys

out_path = sys.argv[1]
nsamples = 100
rec = bytearray(512)
# FSDH: seq=000001, quality='D', reserved=' ', sta='ANMO ', loc='00', cha='BHZ', net='IU'
rec[0:20] = b"000001D ANMO 00BHZIU"
# Start time 2024-167 12:00:00.0000 (fract=0), nsamples=100, sr_factor=100, sr_mult=1
struct.pack_into(">HHBBBBHHhh", rec, 20, 2024, 167, 12, 0, 0, 0, 0, nsamples, 100, 1)
# Activity, IO, Quality flags = 0; num_blockettes = 1; time_corr = 0; data_offset = 64; first_blk = 48
struct.pack_into(">BBBBiHH", rec, 36, 0, 0, 0, 1, 0, 64, 48)
# Blockette 1000: type=1000, next=0, encoding=3 (Int32), byte_order=1 (BE), rec_len_exp=9 (512B), res=0
struct.pack_into(">HHBBBB", rec, 48, 1000, 0, 3, 1, 9, 0)
for i in range(nsamples):
    struct.pack_into(">i", rec, 64 + i * 4, 1000 + i)
with open(out_path, "wb") as f:
    f.write(rec)
PY

# Seed a QuakeML 1.2 event catalog file.
cat > "$NODE_ROOT/var/data/crust-fdsnws/quakeml/e2e_event.xml" <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2">
  <eventParameters publicID="smi:org.seedcrust/EventParameters">
    <event publicID="smi:org.seedcrust/ev2024e2e">
      <description><text>Albuquerque E2E Test Event</text><type>region name</type></description>
      <creationInfo><agencyID>SeedCrust</agencyID><creationTime>2024-06-15T12:05:00Z</creationTime></creationInfo>
      <origin publicID="smi:org.seedcrust/origin/ev2024e2e">
        <time><value>2024-06-15T12:00:10Z</value></time>
        <longitude><value>-106.4572</value></longitude>
        <latitude><value>34.9459</value></latitude>
        <depth><value>10000</value></depth>
      </origin>
      <magnitude publicID="smi:org.seedcrust/magnitude/ev2024e2e">
        <mag><value>4.5</value></mag>
        <type>Mw</type>
      </magnitude>
      <preferredOriginID>smi:org.seedcrust/origin/ev2024e2e</preferredOriginID>
      <preferredMagnitudeID>smi:org.seedcrust/magnitude/ev2024e2e</preferredMagnitudeID>
      <type>earthquake</type>
    </event>
  </eventParameters>
</q:quakeml>
XML

"$CRUSTCOMP_BIN" --root "$NODE_ROOT" inventory sync >/dev/null
"$CRUSTCOMP_BIN" --root "$NODE_ROOT" marketplace add seedcrust "$MKT_DIR" >/dev/null
"$CRUSTCOMP_BIN" --root "$NODE_ROOT" plugin install --bundle webservices@seedcrust >/dev/null

PORT="$("$PYTHON_BIN" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
cat > "$NODE_ROOT/etc/plugins/crust-fdsnws.toml" <<TOML
[http]
enabled = true
bind = "127.0.0.1:${PORT}"

[realtime]
enabled = false

[index]
sweep_interval_secs = 1
watch_enabled = true

[events]
sweep_interval_secs = 1
watch_enabled = true
TOML

"$CRUSTCOMP_BIN" --root "$NODE_ROOT" enable crust-fdsnws >/dev/null
"$CRUSTCOMP_BIN" --root "$NODE_ROOT" start >/dev/null

BASE_URL="http://127.0.0.1:${PORT}"
"$PYTHON_BIN" - "$BASE_URL" <<'PY'
import sys, time, urllib.request
base = sys.argv[1]
for _ in range(100):
    try:
        with (
            urllib.request.urlopen(f"{base}/healthz", timeout=1) as r1,
            urllib.request.urlopen(f"{base}/fdsnws/availability/1/extent", timeout=1) as r2,
            urllib.request.urlopen(f"{base}/fdsnws/event/1/query?format=text", timeout=1) as r3,
        ):
            if r1.status == 200 and r2.status == 200 and r3.status == 200:
                if b"ANMO" in r2.read() and b"ev2024e2e" in r3.read():
                    break
    except Exception:
        pass
    time.sleep(0.1)
else:
    raise SystemExit("crust-fdsnws failed to finish startup readiness (health/index/event)")
PY

if [[ "$HAS_OBSPY" -eq 1 ]]; then
  echo "=== Running ObsPy WADLParser + Client parity ==="
  "$PYTHON_BIN" - "$BASE_URL" <<'PY'
import sys, urllib.request
from obspy import UTCDateTime
from obspy.clients.fdsn import Client
from obspy.clients.fdsn.wadl_parser import WADLParser

base = sys.argv[1]
# ObsPy has no availability client: its WADLParser raises NotImplementedError for that WADL.
for svc in ("dataselect", "station", "event"):
    with urllib.request.urlopen(f"{base}/fdsnws/{svc}/1/application.wadl", timeout=5) as r:
        WADLParser(r.read())

client = Client(base_url=base, timeout=5)
inv = client.get_stations(network="IU", station="ANMO", level="channel")
assert len(inv) == 1 and inv[0].code == "IU"
st = client.get_waveforms(
    network="IU",
    station="ANMO",
    location="00",
    channel="BHZ",
    starttime=UTCDateTime("2024-06-15T12:00:00Z"),
    endtime=UTCDateTime("2024-06-15T12:00:05Z"),
)
assert len(st) >= 1 and st[0].stats.station == "ANMO" and st[0].stats.npts == 100 and st[0].stats.sampling_rate == 100.0
cat = client.get_events(minmagnitude=4.0)
assert len(cat) >= 1
print("[ok] ObsPy WADLParser, get_stations, get_waveforms, and get_events verified.")
PY
fi

if [[ "$HAS_FDSNWS_FETCH" -eq 1 ]]; then
  echo "=== Running fdsnws_fetch station & dataselect parity ==="
  ROUTING_PORT="$("$PYTHON_BIN" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
  "$PYTHON_BIN" - "$ROUTING_PORT" "$BASE_URL" > "$TMP_ROOT/routing.log" 2>&1 <<'PY' &
import http.server, sys, urllib.parse

routing_port = int(sys.argv[1])
target_base = sys.argv[2].rstrip("/")

class RoutingHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def _reply(self, code, body):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path.endswith("/version"):
            return self._reply(200, "1.1.0\n")
        qs = urllib.parse.parse_qs(parsed.query)
        svc = qs.get("service", ["dataselect"])[0]
        net = qs.get("network", qs.get("net", ["IU"]))[0]
        sta = qs.get("station", qs.get("sta", ["ANMO"]))[0]
        loc = qs.get("location", qs.get("loc", ["00"]))[0]
        cha = qs.get("channel", qs.get("cha", ["BHZ"]))[0]
        start = qs.get("starttime", qs.get("start", ["2024-06-15T12:00:00Z"]))[0]
        end = qs.get("endtime", qs.get("end", ["2024-06-15T12:01:00Z"]))[0]
        body = f"{target_base}/fdsnws/{svc}/1/query\n{net} {sta} {loc} {cha} {start} {end}\n\n"
        self._reply(200, body)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8", errors="replace")
        svc = "dataselect"
        streams = []
        for line in raw.splitlines():
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            if "=" in s:
                k, v = s.split("=", 1)
                if k.strip() == "service":
                    svc = v.strip()
            else:
                streams.append(s)
        if not streams:
            streams = ["IU ANMO 00 BHZ 2024-06-15T12:00:00Z 2024-06-15T12:01:00Z"]
        body = f"{target_base}/fdsnws/{svc}/1/query\n" + "\n".join(streams) + "\n\n"
        self._reply(200, body)

http.server.HTTPServer(("127.0.0.1", routing_port), RoutingHandler).serve_forever()
PY
  STUB_PID=$!

  "$PYTHON_BIN" - "$ROUTING_PORT" <<'PY'
import sys, time, urllib.request
port = sys.argv[1]
for _ in range(30):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/eidaws/routing/1/version", timeout=1) as r:
            if r.status == 200:
                break
    except Exception:
        time.sleep(0.1)
else:
    raise SystemExit("routing stub failed to start")
PY

  ROUTING_URL="http://127.0.0.1:${ROUTING_PORT}/eidaws/routing/1/query"
  fdsnws_fetch -u "$ROUTING_URL" -y station -N IU -S ANMO -L 00 -C BHZ \
    -s 2024-06-15T12:00:00Z -e 2024-06-15T12:01:00Z -o "$TMP_ROOT/fetch_station.xml"
  grep -q "FDSNStationXML" "$TMP_ROOT/fetch_station.xml"
  grep -q "ANMO" "$TMP_ROOT/fetch_station.xml"

  fdsnws_fetch -u "$ROUTING_URL" -y dataselect -N IU -S ANMO -L 00 -C BHZ \
    -s 2024-06-15T12:00:00Z -e 2024-06-15T12:01:00Z -o "$TMP_ROOT/fetch_wave.mseed"
  test -s "$TMP_ROOT/fetch_wave.mseed"
  grep -qa "ANMO" "$TMP_ROOT/fetch_wave.mseed"
  echo "[ok] fdsnws_fetch station and dataselect verified."
fi

echo "FDSNWS E2E script completed successfully."
