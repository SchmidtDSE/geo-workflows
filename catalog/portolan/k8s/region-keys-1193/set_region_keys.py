"""Add region keys (#1193) to a live collection: `table:primary_key` and `glen:hex` on each
PMTiles asset that a glen app uses as a region, plus `table:primary_key` on its GeoParquet.
Usage: set_region_keys.py <collection path under s3, e.g. public-high-seas/iho> <collection.json>
Rewritten in place; a second run changes nothing. The mappings are the ones the global app
configured by hand in boettiger-lab/global layers-input.json (subject kinds).
"""
import json
import sys
from datetime import datetime, timezone

# collection path: [(pmtiles asset, tile id property, hex asset, hex id column, geoparquet asset)]
# The GeoParquet gets table:primary_key only where the id is unique per row (measured
# 2026-12-20): ramsar repeats ramsarid over site parcels and wdoecm has 36 repeated SITE_IDs.
# hydrobasins' unified tiles merge several level files, so no single GeoParquet matches.
REGIONS = {
    "public-wdpa/wdoecm-may-2026": [("wdoecm-pmtiles", "SITE_ID", "wdoecm-hex", "SITE_ID", None)],
    "public-indigenous/landmark/iplc-poly": [("iplc-poly-pmtiles", "OGC_FID", "iplc-poly-hex", "OGC_FID", "iplc-poly-parquet")],
    "public-wetlands/ramsar": [("ramsar-pmtiles", "ramsarid", "ramsar-hex", "ramsarid", None)],
    "public-hydrobasins": [("unified-pmtiles", "HYBAS_ID", "levels-h6-hex", "HYBAS_ID", None)],
    "public-ecoregion/wwf-ecoregions-2017": [("ecoregion-pmtiles", "ECO_ID", "ecoregion-hex", "ECO_ID", "ecoregion-parquet")],
    "public-high-seas/meow": [("ecoregions-pmtiles", "ECO_CODE", "ecoregions-hex", "ECO_CODE", "ecoregions-parquet")],
    "public-high-seas/iho": [("eez-pmtiles", "MRGID_EEZ", "eez-hex", "MRGID_EEZ", "eez-parquet")],
}

path, f = sys.argv[1], sys.argv[2]
c = json.load(open(f))
for tiles, prop, hexa, key, gpq in REGIONS[path]:
    for need in (tiles, hexa):
        if need not in c["assets"]:
            sys.exit(f"{path}: no asset {need}")
    c["assets"][tiles]["table:primary_key"] = prop
    c["assets"][tiles]["glen:hex"] = {"asset": hexa, "key": key}
    if gpq:
        c["assets"][gpq]["table:primary_key"] = prop
ext = "https://stac-extensions.github.io/table/v1.2.0/schema.json"
exts = c.setdefault("stac_extensions", [])
if not any("/table/" in e for e in exts):
    exts.append(ext)
c["updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
json.dump(c, open(f, "w"), indent=2, ensure_ascii=False)
