#!/usr/bin/env bash
# Regenerate every gHM v3 recipe (#1178): 9 layers x {1990-2020 change series, 2022 static}.
# Upstream ships no 2015 PO layer. --band 1 adds the preprocess-cog step, so each year gets its
# own published COG instead of the hex reading the raw staging copy.
# Hex runs on Armada (scripts/armada-run.py <dir> --only hex); the one-pod steps run as k8s Jobs
# at opportunistic priority.
set -euo pipefail
cd "$(dirname "$0")"
declare -A COL=([AA]=ghm [AG]=agriculture [BU]=built [EX]=energy_mining [FR]=biological_resource_use
                [HI]=human_intrusion [NS]=natural_systems [PO]=pollution [TI]=transportation)
common=(--namespace geo-workflows --bucket public-human-modification --h3-resolution 8 --parent-resolutions 0
        --hex-resampling mean --band 1 --chunk-resolution 1 --hex-memory "${HEX_MEMORY:-8Gi}"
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
  sed -i -e 's|\(cng-datasets cog-render .*\) --output \(\S*render.json\)|\1 --output \2 --no-thumbnails|' "$f"
  sed -i '1i # DEVIATION from generated output (boettiger-lab/datasets#392): --no-thumbnails, because cog-render crashes on NaN pixels.' "$f"
done
