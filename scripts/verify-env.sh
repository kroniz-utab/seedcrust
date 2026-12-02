#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

missing_required=0

check_req() {
  local label="$1"
  shift
  if out="$("$@" 2>&1)"; then
    printf '[ok]   %-18s %s\n' "$label" "$(printf '%s\n' "$out" | head -n 1)"
  else
    printf '[FAIL] %-18s not available (%s)\n' "$label" "$*"
    missing_required=1
  fi
}

check_opt() {
  local label="$1"
  shift
  if out="$("$@" 2>&1)"; then
    printf '[ok]   %-18s %s\n' "$label" "$(printf '%s\n' "$out" | head -n 1)"
  else
    printf '[warn] %-18s optional tool not found (%s)\n' "$label" "$*"
  fi
}

echo "=== SeedCrust & crust-fdsnws Environment Pre-flight ==="
check_req "rustc" rustc --version
check_req "cargo" cargo --version
check_req "clippy" cargo clippy --version
check_req "crustcomp" crustcomp --version
check_req "rust-anything" rust-anything --version
check_req "curl" curl --version
check_req "python3" python3 --version

if [[ -d "../crustcomp/crates/crust-plugin-sdk" ]]; then
  printf '[ok]   %-18s %s\n' "crustcomp-sdk" "../crustcomp/crates/crust-plugin-sdk"
else
  printf '[FAIL] %-18s missing ../crustcomp/crates/crust-plugin-sdk\n' "crustcomp-sdk"
  missing_required=1
fi

if [[ -d "reference/seiscomp-main/apps/fdsnws" ]]; then
  printf '[ok]   %-18s %s\n' "seiscomp-ref" "reference/seiscomp-main@v7 ($(git -C reference/seiscomp-main rev-parse --short HEAD 2>/dev/null || echo unknown))"
else
  printf '[warn] %-18s reference/seiscomp-main/apps/fdsnws not cloned\n' "seiscomp-ref"
fi

echo "=== Optional Client E2E / Validation Tools ==="
check_opt "obspy" python3 -c "import obspy; print(obspy.__version__)"
check_opt "fdsnws_fetch" fdsnws_fetch --help
check_opt "xmllint" xmllint --version
check_opt "sqlite3" sqlite3 --version

if [[ "$missing_required" -ne 0 ]]; then
  echo "Environment check FAILED: install missing required dependencies above." >&2
  exit 1
fi
echo "Environment check PASSED."
