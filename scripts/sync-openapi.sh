#!/usr/bin/env sh
# Refresh tests/openapi.json, the pinned copy of Siesta's API contract, from github.com/siesta-tool/siesta.
# Usage: scripts/sync-openapi.sh [git ref]   (default: main; a release tag pins a released API)
set -eu
ref="${1:-main}"
dir="$(cd "$(dirname "$0")/.." && pwd)"
curl --fail --silent --show-error --location \
  "https://raw.githubusercontent.com/siesta-tool/siesta/${ref}/openapi.json" -o "$dir/tests/openapi.json.tmp"
python3 -c "import json, sys; print('Siesta API', json.load(open(sys.argv[1]))['info']['version'])" "$dir/tests/openapi.json.tmp"
mv "$dir/tests/openapi.json.tmp" "$dir/tests/openapi.json"
