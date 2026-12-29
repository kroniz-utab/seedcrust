#!/usr/bin/env bash
# CI: install the released CrustComP that packs the Plugins into <dir>/bin.
set -euo pipefail
dir="${1:?usage: install-crustcomp.sh <dir>}"
version=v0.1.0
curl -fsSL "https://raw.githubusercontent.com/kroniz-utab/crustcomp/$version/install.sh" |
    bash -s -- --version "$version" --root "$dir/root" --bin-dir "$dir/bin" --no-modify-path --no-init
"$dir/bin/crustcomp" --version
