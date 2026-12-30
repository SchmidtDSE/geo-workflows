#!/usr/bin/env bash
# Regenerate every gHM v3 recipe (#1178): 9 layers x {1990-2020 change series, 2022 static}.
# Upstream ships no 2015 PO layer. --band 1 adds the preprocess-cog step, so each year gets its
# own published COG instead of the hex reading the raw staging copy. The sources mark no-data as
# NaN without declaring it; --nodata nan declares it, or the COG overviews average NaN into land
# pixels and the maps show holes at low zoom.
# Hex runs on Armada (scripts/armada-run.py <dir> --only hex); the one-pod steps run as k8s Jobs
# at opportunistic priority.
set -euo pipefail
cd "$(dirname "$0")"
declare -A COL=([AA]=ghm [AG]=agriculture [BU]=built [EX]=energy_mining [FR]=biological_resource_use
                [HI]=human_intrusion [NS]=natural_systems [PO]=pollution [TI]=transportation)
common=(--namespace geo-workflows --bucket public-human-modification --h3-resolution 8 --parent-resolutions 0
        --hex-resampling mean --nodata nan --band 1 --chunk-resolution 1 --hex-memory "${HEX_MEMORY:-8Gi}"
        --backend armada --priority-class opportunistic)
for L in AA AG BU EX FR HI NS PO TI; do
  l=${L,,}
  years=1990,1995,2000,2005,2010,2015,2020; [ "$L" = PO ] && years=1990,1995,2000,2005,2010,2020
  cng-datasets raster-workflow --dataset ghm-v3/change/$l --value-column "${COL[$L]}" --years $years \
    --source-url "s3://public-human-modification/raw/ghm-v3/HMv20240801_{year}c_${L}.tif" \
    "${common[@]}" --output-dir change/$l
  cng-datasets raster-workflow --dataset ghm-v3/static/$l --value-column "${COL[$L]}" --years 2022 \
    --source-url "s3://public-human-modification/raw/ghm-v3/HMv20240801_{year}s_${L}_300.tif" \
    "${common[@]}" --output-dir static/$l
done

# DEVIATION from generated output (boettiger-lab/datasets#392): cog-render's thumbnail crashes on
# NaN pixels, which every gHM v3 raster has. Render without thumbnails; the publish job draws them.
for f in */*/*-render.yaml; do
  grep -q -- '--no-thumbnails' "$f" && continue
  sed -i -e 's#\(\(cng-datasets\|hexbuild\) cog-render .*\) --output \(\S*render.json\)#\1 --output \3 --no-thumbnails#' "$f"
  grep -q -- '--no-thumbnails' "$f" || { echo "no cog-render command to edit in $f" >&2; exit 1; }
  sed -i '1i # DEVIATION from generated output (boettiger-lab/datasets#392): --no-thumbnails, because cog-render crashes on NaN pixels.' "$f"
done

# DEVIATION from generated output (#1178): the merge loops over every year, and a retry after a
# pod dies mid-loop restarts at the first year, whose chunks the earlier pass already merged and
# deleted, so it fails. Skip a year whose usage file (written by merge-chunks on success) exists.
for f in */*/ghm-v3-*-merge.yaml; do
  grep -q 'already merged' "$f" && continue
  ds=$(grep -o 'usage-out s3://public-human-modification/[^ ]*\.year=' "$f" | head -1 | sed 's|usage-out s3://public-human-modification/||; s|\.year=$||')
  sed -i "s|^\( *\)echo \"Merging year=\$YEAR\"|\1curl -sfI \"https://s3-west.nrp-nautilus.io/public-human-modification/$ds.year=\$YEAR.usage.json\" >/dev/null \&\& { echo \"year=\$YEAR already merged\"; continue; }\n\1echo \"Merging year=\$YEAR\"|" "$f"
  sed -i '1i # DEVIATION from generated output (#1178): the merge loop skips years already merged, so a retry can resume.' "$f"
done
