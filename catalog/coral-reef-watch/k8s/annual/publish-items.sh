#!/usr/bin/env bash
# HAND-ROLLED: cng-datasets writes no STAC. Publishes the yearly COGs of annual products as STAC
# items with an items.parquet mirror (#1026), so a new year becomes a new item.
#
#   publish-items.sh <bucket> <tier prefix> <product> [<product> ...]
#
# cog-assets.py rebuilds the one-asset-per-year collection from the bucket listing into a local
# folder, and scripts/series_items.py turns that into items. Only the result is uploaded: items,
# mirror and README first, then the collection. A collection that would not change is left alone.
# DRY_RUN=1 uploads nothing; the files stay in OUT_DIR.
set -euo pipefail
BUCKET=$1 PREFIX=$2; shift 2
# scripts/ of this repo at a pinned commit; bump deliberately, since the CronJob runs unattended.
SCRIPTS_SRC=${SCRIPTS_SRC:-https://raw.githubusercontent.com/SchmidtDSE/geo-workflows/b2e4800f38d281d6c96e17627ef6cbd54ebeb801/scripts}
HERE=$(cd "$(dirname "$0")" && pwd)
COG_ASSETS=${COG_ASSETS:-$HERE/cog-assets.py}
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
OUT=${OUT_DIR:-$TMP/out}
mkdir -p "$TMP/flat" "$OUT"

for s in series_items.py stac-publish-guard.py; do
  curl -fsSL --retry 5 --retry-all-errors "$SCRIPTS_SRC/$s" -o "$TMP/$s"
done
python3 -m pip install --quiet --target "$TMP/lib" stac-geoparquet==0.9.1

DRY_RUN=1 OUT_DIR="$TMP/flat" python3 "$COG_ASSETS" "$BUCKET" "$PREFIX" annual "$@"

for p in "$@"; do
  c="$BUCKET/$PREFIX/$p"
  [ -f "$TMP/flat/$p.json" ] || continue  # no collection, no COG, or still one asset per year and unchanged
  rclone cat "nrp:$c/collection.json" > "$TMP/live.json"
  rclone cat "nrp:$c/README.md" > "$TMP/README.md"
  PYTHONPATH="$TMP/lib" python3 "$TMP/series_items.py" "$TMP/flat/$p.json" --out "$OUT" --readme "$TMP/README.md"
  python3 "$TMP/stac-publish-guard.py" "$OUT/$c/collection.json" "$TMP/live.json"
  if python3 - "$OUT/$c/collection.json" "$TMP/live.json" <<'PY'
import json, sys
new, live = (json.load(open(f)) for f in sys.argv[1:3])
new.pop("updated", None), live.pop("updated", None)
sys.exit(new != live)
PY
  then echo "$p: items unchanged"; continue; fi
  if [ "${DRY_RUN:-0}" = 1 ]; then echo "$p: dry run, wrote $OUT/$c"; continue; fi
  rclone copy "$OUT/$c" "nrp:$c" --exclude /collection.json --retries 10
  rclone copyto "$OUT/$c/collection.json" "nrp:$c/collection.json" --retries 10
  echo "$p: items published"
done
