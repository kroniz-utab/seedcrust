#!/usr/bin/env bash
# Print the GitHub release message for a version from CHANGELOG.md. See docs/releasing.md.
# Usage: scripts/release-notes.sh [version]   (default: the workspace version in Cargo.toml)
# Exit: 1 when CHANGELOG.md has no entry, or an empty one, for that version.
set -euo pipefail
cd "$(dirname "$0")/.."
version="${1:-$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)}"

# The entry runs from its "## [version]" heading to the next "## " heading.
entry="$(awk -v head="## [${version}]" '
    /^## / { on = (index($0, head) == 1); next }
    on { print }
' CHANGELOG.md)"
if ! grep -q '^- ' <<<"${entry}"; then
    echo "release-notes: CHANGELOG.md has no entry for ${version}; add a '## [${version}]' section" >&2
    exit 1
fi
printf '%s\n' "${entry}"
