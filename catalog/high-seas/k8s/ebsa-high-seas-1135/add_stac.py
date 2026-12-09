"""Describe the high seas columns on the LIVE ebsa-2023 collection (#1135).

Adds high_seas_km2 and high_seas_share to the dictionary and to the GeoParquet, PMTiles
and hex assets' column lists, and sets `updated`. Nothing else is touched; a rerun is a no-op.
Usage: add_stac.py <collection.json>   (rewritten in place)
"""
import json
import sys
from datetime import datetime, timezone

path = sys.argv[1]
c = json.load(open(path))

NEW = [
    {"name": "high_seas_km2", "type": "double",
     "description": ("Area of the site in the high seas, beyond every exclusive economic zone, "
                     "in km², from the IHO high seas layer. 0 for a site wholly inside national "
                     "waters. Measured on H3 resolution 8 cells, so it is accurate to about a "
                     "kilometre along an EEZ boundary.")},
    {"name": "high_seas_share", "type": "double",
     "description": ("Share of the site's area in the high seas, from 0 to 1: high_seas_km2 "
                     "divided by the site's area on the same H3 resolution 8 cells. 0 for a site "
                     "wholly inside national waters. On the hex it repeats on every cell of a "
                     "site.\n\n"
                     "```sql\n"
                     "-- EBSAs that reach the high seas\n"
                     "SELECT GLOBAL_ID, NAME, high_seas_share\n"
                     "FROM read_parquet('s3://public-high-seas/ebsa-2023.parquet')\n"
                     "WHERE high_seas_share > 0\n"
                     "```")},
]

cols = c.setdefault("table:columns", [])
names = {col["name"] for col in cols}
cols.extend(col for col in NEW if col["name"] not in names)

for key in ("ebsa-2023-parquet", "ebsa-2023-pmtiles", "ebsa-2023-hex"):
    acols = c["assets"][key]["table:columns"]
    have = {col["name"] for col in acols}
    acols.extend({"name": col["name"], "type": col["type"]} for col in NEW if col["name"] not in have)

c["updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
json.dump(c, open(path, "w"), indent=2, ensure_ascii=False)
print("added high_seas_km2, high_seas_share")
