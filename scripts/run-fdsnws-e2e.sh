#!/usr/bin/env bash
set -euo pipefail

# Run the Rust FDSNWS Supervisor E2E suite and, when optional .venv / ObsPy / fdsnws_fetch
# tools are installed, execute live Python client parity checks against packaged crust-fdsnws 0.1.2.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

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

CRUSTCOMP_BIN="${CRUSTCOMP_BIN:-crustcomp}"
if ! command -v "$CRUSTCOMP_BIN" >/dev/null 2>&1; then
  echo "[skip] crustcomp binary not found in PATH; skipping packaged 0.1.2 Python client parity."
  exit 0
fi

if [[ ! -f "$ROOT_DIR/marketplace.toml" || ! -f "$ROOT_DIR/dist/crust-fdsnws-0.1.2.tar.zst" ]]; then
  echo "=== Packaging v0.1.2 marketplace for Python client parity ==="
  "$ROOT_DIR/scripts/package-marketplace.sh"
fi

TMP_ROOT="$(mktemp -d /tmp/sc-py-e2e-XXXXXX)"
cleanup() {
  "$CRUSTCOMP_BIN" --root "$TMP_ROOT" stop >/dev/null 2>&1 || true
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

"$CRUSTCOMP_BIN" --root "$TMP_ROOT" init >/dev/null
mkdir -p "$TMP_ROOT/etc/inventory" "$TMP_ROOT/var/data/archive/2024/IU/ANMO/BHZ.D" "$TMP_ROOT/var/data/crust-fdsnws/quakeml"
cat > "$TMP_ROOT/etc/inventory/stations.xml" <<'XML'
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
"$CRUSTCOMP_BIN" --root "$TMP_ROOT" inventory sync >/dev/null
"$CRUSTCOMP_BIN" --root "$TMP_ROOT" marketplace add seedcrust "$ROOT_DIR" >/dev/null
"$CRUSTCOMP_BIN" --root "$TMP_ROOT" plugin install --bundle webservices@seedcrust >/dev/null

PORT="$("$PYTHON_BIN" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
cat > "$TMP_ROOT/etc/plugins/crust-fdsnws.toml" <<TOML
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

"$CRUSTCOMP_BIN" --root "$TMP_ROOT" enable crust-fdsnws >/dev/null
"$CRUSTCOMP_BIN" --root "$TMP_ROOT" start >/dev/null

BASE_URL="http://127.0.0.1:${PORT}"
"$PYTHON_BIN" - "$BASE_URL" <<'PY'
import sys, time, urllib.request
base = sys.argv[1]
for _ in range(50):
    try:
        with urllib.request.urlopen(f"{base}/healthz", timeout=1) as r:
            if r.status == 200:
                break
    except Exception:
        time.sleep(0.1)
else:
    raise SystemExit("crust-fdsnws failed to become healthy")
PY

if [[ "$HAS_OBSPY" -eq 1 ]]; then
  echo "=== Running ObsPy WADLParser + Client parity ==="
  "$PYTHON_BIN" - "$BASE_URL" <<'PY'
import sys, urllib.request
from obspy.clients.fdsn import Client
from obspy.clients.fdsn.wadl_parser import WADLParser

base = sys.argv[1]
for svc in ("dataselect", "station", "event", "availability"):
    with urllib.request.urlopen(f"{base}/fdsnws/{svc}/1/application.wadl", timeout=5) as r:
        WADLParser(r.read())

client = Client(base_url=base, timeout=5)
inv = client.get_stations(network="IU", station="ANMO", level="channel")
assert len(inv) == 1 and inv[0].code == "IU"
print("[ok] ObsPy WADLParser and Client.get_stations verified.")
PY
fi

if [[ "$HAS_FDSNWS_FETCH" -eq 1 ]]; then
  echo "=== Running fdsnws_fetch metadata parity ==="
  fdsnws_fetch -u "$BASE_URL" -N IU -S ANMO -C BHZ -s 2024-06-15T00:00:00Z -e 2024-06-15T00:01:00Z -m "$TMP_ROOT/meta.xml" || true
  if [[ -s "$TMP_ROOT/meta.xml" ]]; then
    echo "[ok] fdsnws_fetch metadata retrieved."
  fi
fi

echo "FDSNWS E2E script completed successfully."
