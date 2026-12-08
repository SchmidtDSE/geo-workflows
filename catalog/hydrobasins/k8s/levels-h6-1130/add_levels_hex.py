"""Add the levels 1-6 h6 hex asset to the live HydroBASINS collection (#1130).

Edits the collection in place: one asset, two dictionary columns (`level`,
`h6`), and `updated`. Nothing else on the collection is touched.
Usage: add_levels_hex.py <collection.json>   (rewritten in place)
"""
import json
import sys
from datetime import datetime, timezone

path = sys.argv[1]
c = json.load(open(path))

GLOB = "public-hydrobasins/levels-h6/hex/h0=*/data_0.parquet"
c["assets"]["levels-h6-hex"] = {
    "href": f"https://s3-west.nrp-nautilus.io/{GLOB}",
    "type": "application/vnd.apache.parquet",
    "title": "Basin levels 1 to 6 - H3 resolution 6",
    "roles": ["data"],
    "description": (
        "Which basin each H3 resolution 6 cell (about 36 km²) belongs to, at each of the "
        "HydroBASINS levels 1 to 6, in one table. One row per (level, cell): at each level "
        "every land cell belongs to exactly one basin, the one containing the cell's centre, "
        "so cell areas add up to basin footprints without deduplication. Filter on `level` "
        "first, and join basin attributes from the level's GeoParquet on `HYBAS_ID`. "
        "The table is resolution 6 at its finest and has no h8 column; to join a layer at "
        "resolution 8 or finer, roll that layer up with h3_cell_to_parent(<cell>, 6). "
        "Basins smaller than one cell can have none: 1 of 1,342 at level 4, 17 of 4,734 at "
        "level 5 and 150 of 16,397 at level 6 (levels 1 to 3 are complete); use the "
        "GeoParquet for complete basin lists.\n\n"
        "```sql\n"
        "-- the cells of each level 6 basin, joined to a layer at resolution 8\n"
        "SELECT b.HYBAS_ID, x.*\n"
        f"FROM read_parquet('s3://{GLOB}') b\n"
        "JOIN (SELECT h3_cell_to_parent(h8, 6) AS h6, h0, ... FROM <layer>) x USING (h6, h0)\n"
        "WHERE b.level = 6\n"
        "```"
    ),
    "h3:native_resolution": 6,
    "h3:parent_resolutions": [0],
    "table:storage_options": {"partitioning": "h0"},
    "created": "2026-12-08T00:00:00Z",
    "table:columns": [
        {"name": "level", "type": "int8"},
        {"name": "HYBAS_ID", "type": "int64"},
        {"name": "h6", "type": "uint64"},
        {"name": "h0", "type": "int64"},
    ],
}

cols = c.setdefault("table:columns", [])
names = {col["name"] for col in cols}
new = [
    {"name": "level", "type": "int8",
     "description": ("HydroBASINS level of the basin, from coarse to fine. Valid values: "
                     "1=Level 1 (10 continental basins), 2=Level 2 (62 basins), "
                     "3=Level 3 (292 basins), 4=Level 4 (1,342 basins), "
                     "5=Level 5 (4,734 basins), 6=Level 6 (16,397 basins)"),
     "values": [1, 2, 3, 4, 5, 6]},
    {"name": "h6", "type": "uint64", "description": "H3 cell ID at resolution 6."},
]
for col in new:
    if col["name"] not in names:
        cols.append(col)

c["updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
json.dump(c, open(path, "w"), indent=2, ensure_ascii=False)
print("added levels-h6-hex")
