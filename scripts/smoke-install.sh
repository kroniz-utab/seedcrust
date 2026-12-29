#!/usr/bin/env bash
# Install from a Marketplace as a user does, into a throwaway root, start the four Plugins and
# require them healthy. Uses the default ports (18000, 8080, 18080).
# Usage: CRUSTCOMP_BIN=<crustcomp> smoke-install.sh <marketplace folder or URL> <version>
set -euo pipefail
market="${1:?usage: smoke-install.sh <marketplace> <version>}"
version="${2:?usage: smoke-install.sh <marketplace> <version>}"
crustcomp="${CRUSTCOMP_BIN:-crustcomp}"
tmp="$(mktemp -d /tmp/sc-smoke.XXXXXX)" # short: Unix socket paths are limited
export CRUSTCOMP_ROOT="$tmp/root" CRUSTCOMP_SHM_DIR="$tmp/shm"
trap '"$crustcomp" stop >/dev/null 2>&1 || true; rm -rf "$tmp"' EXIT

"$crustcomp" init
"$crustcomp" marketplace add seedcrust "$market"
"$crustcomp" plugin install --bundle acquisition@seedcrust
"$crustcomp" plugin install crust-fdsnws@seedcrust
"$crustcomp" plugin list
for plugin in seedcrust crustarc crust-watcher crust-fdsnws; do
    test -x "$CRUSTCOMP_ROOT/plugins/$plugin/$plugin"
    [[ "$("$CRUSTCOMP_ROOT/plugins/$plugin/$plugin" --version)" =~ ^$plugin(\ version:)?\ ${version//./\\.}$ ]]
done
"$crustcomp" enable seedcrust crustarc crust-watcher crust-fdsnws
"$crustcomp" start

# Healthy and never restarted, three seconds in a row.
good=0
for _ in $(seq 60); do
    sleep 1
    if "$crustcomp" status --json | python3 -I -c '
import json, sys
plugins = json.load(sys.stdin)["plugins"]
ok = [p for p in plugins if p["state"] == "running" and p["healthy"] and p["restart_count"] == 0]
sys.exit(len(ok) != 4)'; then
        good=$((good + 1))
    else
        good=0
    fi
    if [ "$good" -ge 3 ]; then
        "$crustcomp" status
        exit 0
    fi
done
"$crustcomp" status || true
tail -n 30 "$CRUSTCOMP_ROOT"/var/log/*.log || true
exit 1
