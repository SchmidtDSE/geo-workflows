#!/bin/bash
# Weekly FracTracker sync, step 1 (#931): download the sheets in $SHEETS (dc, mo, or both),
# vet them, and stage whichever changed. A sheet left out counts as unchanged and is not fetched.
#
# Writes its decision to the termination message, read by sync.sh:
#   dc=<0|1> ndc=<rows> mo=<0|1> nmo=<rows> snap=<snapshot id>
#
# A changed layer is staged twice: to raw/fractracker/snapshots/<snap>/<layer>/ (kept), and over
# the fixed raw paths the generated convert jobs read. raw/fractracker/CURRENT and
# raw/fractracker/moratoriums/CURRENT name the snapshot behind what is published, and are what a
# new download is compared with. This step writes PENDING beside them; publish.sh promotes it to
# CURRENT only once the rebuilt layer is published, so a run that fails partway is redone by the
# next one. gen_stac.py cites PENDING when present, else CURRENT.
set -euo pipefail
case ",${SHEETS:?}," in ,dc,|,mo,|,dc,mo,) ;; *) echo "SHEETS=$SHEETS: use dc, mo or dc,mo"; exit 1 ;; esac
on() { [[ ",$SHEETS," == *",$1,"* ]]; }
R=nrp:public-datacenters/raw/fractracker
RC="--retries 10 --low-level-retries 20 --retries-sleep 20s --s3-no-check-bucket"
C="curl -fsSL --retry 8 --retry-all-errors --retry-delay 30 --max-time 600"
DC_SHEET=https://docs.google.com/spreadsheets/d/1JJ6kcVo-NjlAYtznwHOki2DVl4WWV6lhy-eXhFCdKKU
MO_SHEET=https://docs.google.com/spreadsheets/d/1OLJ-EkkxLfX6l4dTBHsIdtn_zRSyOraS02vd3LMfbEI
DICT_SHEET=https://docs.google.com/spreadsheets/d/1KVab4niu8X_GGne3WyyH_CdTP9Bt4uJSe6iK0fu9C48
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
SNAP=$(date -u +%Y-%m-%dT%H%MZ)
pip install --quiet openpyxl
mkdir -p /work/dc /work/mo/derived /work/prev && cd /work

manifest() {  # manifest <dir> <files...>: sha256, size, name relative to dir
  local d=$1; shift
  (cd "$d" && for f in "$@"; do echo "$(sha256sum "$f" | cut -d' ' -f1)  $(stat -c %s "$f")  $f"; done)
}
rows() { python3 -I -c "import csv,sys; print(sum(1 for _ in csv.DictReader(open(sys.argv[1], encoding='utf-8'))))" "$1"; }

# ---- download
if on dc; then
  $C -o dc/data-centers.csv "$DC_SHEET/export?format=csv&gid=386766486"
  $C -o dc/data-centers-workbook.xlsx "$DC_SHEET/export?format=xlsx"
  $C -o dc/data-dictionary.xlsx "$DICT_SHEET/export?format=xlsx"
fi
if on mo; then
  $C -o mo/moratoriums-workbook.xlsx "$MO_SHEET/export?format=xlsx"
  python3 -I /scripts/sheet_to_csv.py mo/moratoriums-workbook.xlsx "Live Data" mo/moratoriums.csv
fi
echo "accessed $NOW"

# ---- vet against the published snapshot: same columns, known codes, no sharp drop in rows
PDC=0 PMO=0 NDC=0 NMO=0 vet=()
if on dc; then
  rclone copyto $R/data-centers.csv prev/dc.csv $RC
  PDC=$(rows prev/dc.csv) NDC=$(rows dc/data-centers.csv)
  vet+=(--dc dc/data-centers.csv --min-dc $((PDC * 9 / 10)))
fi
if on mo; then
  rclone copyto $R/moratoriums/moratoriums.csv prev/mo.csv $RC
  PMO=$(rows prev/mo.csv) NMO=$(rows mo/moratoriums.csv)
  vet+=(--mo mo/moratoriums.csv --min-mo $((PMO * 9 / 10)))
fi
python3 -I /sync/gen_stac.py check "${vet[@]}"
published() {  # published <CURRENT path> <file> <fallback copy>: sha256 of the published snapshot's file
  local cur snap
  if cur=$(rclone cat "$1" 2>/dev/null) && [ -n "$cur" ]; then
    snap=$(echo "$cur" | sed -n 's/^snapshot=//p')
    rclone cat "nrp:public-datacenters/$snap/MANIFEST.sha256" | awk -v f="$2" '$3 == f {print $1}'
  else  # before the first sync: the initial staging at the fixed path
    sha256sum "$3" | cut -d' ' -f1
  fi
}
DC=0; MO=0
on dc && DC=1
on mo && MO=1
[ $DC = 1 ] && [ "$(sha256sum dc/data-centers.csv | cut -d' ' -f1)" = "$(published $R/CURRENT data-centers.csv prev/dc.csv)" ] && DC=0
[ $MO = 1 ] && [ "$(sha256sum mo/moratoriums.csv | cut -d' ' -f1)" = "$(published $R/moratoriums/CURRENT moratoriums.csv prev/mo.csv)" ] && MO=0
echo "sheets: $SHEETS; data centers: $NDC rows (was $PDC), changed=$DC; moratoriums: $NMO rows (was $PMO), changed=$MO"
msg="dc=$DC ndc=$NDC mo=$MO nmo=$NMO snap=$SNAP"
if [ $DC = 0 ] && [ $MO = 0 ]; then
  echo "$msg" > /dev/termination-log; echo "no change"; exit 0
fi
if [ -n "${DRY_RUN:-}" ]; then echo "DRY_RUN: $msg; nothing staged"; exit 0; fi

# ---- first sync only: archive the initial 2026-11-15 staging before the fixed paths are overwritten
if [ -z "$(rclone lsf $R/snapshots/ 2>/dev/null)" ]; then
  echo "archiving the initial staging"
  for f in data-centers.csv data-centers-workbook.xlsx data-dictionary.xlsx MANIFEST.sha256; do
    rclone copyto $R/$f $R/snapshots/2026-11-15T2257Z/data-centers/$f $RC
  done
  rclone copyto $R/moratoriums/MANIFEST.sha256 prev/mo-manifest $RC
  for f in moratoriums.csv moratoriums-workbook.xlsx derived/matched.csv derived/moratoriums-boundaries.parquet; do
    rclone copyto $R/moratoriums/$f $R/snapshots/2026-11-15T2325Z/moratoriums/$f $RC
  done
  grep -E '  (moratoriums\.csv|moratoriums-workbook\.xlsx|derived/.*)$' prev/mo-manifest > prev/mo-snap-manifest
  rclone copyto prev/mo-snap-manifest $R/snapshots/2026-11-15T2325Z/moratoriums/MANIFEST.sha256 $RC
  printf 'accessed=2026-11-15T22:57:10Z\nsnapshot=raw/fractracker/snapshots/2026-11-15T2257Z/data-centers\n' > prev/dc-current
  printf 'accessed=2026-11-15T23:25:24Z\nsnapshot=raw/fractracker/snapshots/2026-11-15T2325Z/moratoriums\n' > prev/mo-current
  rclone copyto prev/dc-current $R/CURRENT $RC
  rclone copyto prev/mo-current $R/moratoriums/CURRENT $RC
fi

# ---- data centers
if [ $DC = 1 ]; then
  D=raw/fractracker/snapshots/$SNAP/data-centers
  manifest dc data-centers.csv data-centers-workbook.xlsx data-dictionary.xlsx > dc/MANIFEST.sha256
  cat dc/MANIFEST.sha256
  rclone copy dc nrp:public-datacenters/$D $RC
  rclone copy dc $R $RC
  printf 'accessed=%s\nsnapshot=%s\n' "$NOW" "$D" > prev/dc-pending
  rclone copyto prev/dc-pending $R/PENDING $RC
  echo "staged -> $D"
fi

# ---- moratoriums: match each jurisdiction to its Census 2024 boundary (as fractracker-moratoriums-build.yaml)
if [ $MO = 1 ]; then
  D=raw/fractracker/snapshots/$SNAP/moratoriums
  rclone copy $R/moratoriums mo --include '2024_Gaz_*' --include 'tl_2024_*' $RC
  mkdir -p gaz && for z in mo/2024_Gaz_*_national.zip; do unzip -oq "$z" -d gaz; done
  python3 -I /scripts/match_jurisdictions.py mo/moratoriums.csv gaz mo/derived/matched.csv
  T=https://www2.census.gov/geo/tiger/TIGER2024
  for ss in $(python3 -I -c "import csv; print(' '.join(sorted({r['geoid'][:2] for r in csv.DictReader(open('mo/derived/matched.csv')) if r['geo_level'] == 'county_subdivision'})))"); do
    [ -f mo/tl_2024_${ss}_cousub.zip ] || $C -o mo/tl_2024_${ss}_cousub.zip "$T/COUSUB/tl_2024_${ss}_cousub.zip"
  done
  python3 -I /scripts/attach_boundaries.py mo/derived/matched.csv /work/mo mo/derived/moratoriums-boundaries.parquet
  SNAPFILES="moratoriums.csv moratoriums-workbook.xlsx derived/matched.csv derived/moratoriums-boundaries.parquet"
  manifest mo $SNAPFILES > prev/mo-snap-manifest
  (cd mo && find . -type f ! -name MANIFEST.sha256 | sed 's#^\./##' | sort) > prev/mo-all
  manifest mo $(cat prev/mo-all) > mo/MANIFEST.sha256
  cat prev/mo-snap-manifest
  for f in $SNAPFILES; do rclone copyto mo/$f nrp:public-datacenters/$D/$f $RC; done
  rclone copyto prev/mo-snap-manifest nrp:public-datacenters/$D/MANIFEST.sha256 $RC
  rclone copy mo $R/moratoriums $RC
  printf 'accessed=%s\nsnapshot=%s\n' "$NOW" "$D" > prev/mo-pending
  rclone copyto prev/mo-pending $R/moratoriums/PENDING $RC
  echo "staged -> $D"
fi
echo "$msg" > /dev/termination-log
echo "$msg"
