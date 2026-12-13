"""Add the resolution 6 rollup assets to their LIVE collections (#1162).

Edits each collection in place: the rollup asset, dictionary entries for the columns the
collection does not yet describe, and `updated`. Nothing else is touched.
Usage: add_rollup_assets.py <key> <collection.json>   (rewritten in place)
Keys: ebsa-high-seas (high-seas/ebsa-2023-high-seas), iho-high-seas (high-seas/iho)
"""
import json
import sys
from datetime import datetime, timezone

S3 = "https://s3-west.nrp-nautilus.io/"
CREATED = "2026-12-13T00:00:00Z"
PARQUET = "application/vnd.apache.parquet"

H6 = {"name": "h6", "type": "uint64", "description": "H3 cell ID at resolution 6."}
H0 = {"name": "h0", "type": "int64", "description": "H3 cell ID at resolution 0; hive partition key."}
N_H8 = {"name": "n_h8", "type": "int32",
        "description": ("Number of resolution 8 cells inside the resolution 6 cell that the area "
                        "touches. A resolution 6 cell holds about 49 resolution 8 cells.")}
COVERED_KM2 = {"name": "covered_km2", "type": "double",
               "description": ("Area of the cell covered by the group, in km². A partly covered "
                               "finer cell counts by the share of its area that is covered, and "
                               "overlapping features are counted once.")}
COVERED_SHARE = {"name": "covered_share", "type": "double",
                 "description": ("Share of the cell's area covered by the group, from just above "
                                 "0 to 1: covered_km2 divided by the cell's area.")}


def asset(glob, title, desc, cols):
    return {"href": S3 + glob, "type": PARQUET, "title": title, "roles": ["data"],
            "description": desc, "h3:native_resolution": 6, "h3:parent_resolutions": [0],
            "table:storage_options": {"partitioning": "h0"}, "created": CREATED,
            "table:columns": [{"name": c["name"], "type": c["type"]} for c in cols]}


SPECS, DICT, GLOBAL_ID_NOTE = {}, {}, None

# ---- EBSA, high seas parts ----------------------------------------------------
g = "public-high-seas/ebsa-2023-high-seas/rollup-h6/h0=*/data_0.parquet"
gid = {"name": "GLOBAL_ID", "type": "string"}
cols = [H6, gid, N_H8, COVERED_KM2, COVERED_SHARE, H0]
SPECS["ebsa-high-seas"] = {"ebsa-2023-high-seas-rollup-h6": asset(
    g, "EBSA high seas coverage - rollup to H3 resolution 6",
    "Coverage of the high seas parts of the Ecologically or Biologically Significant Marine "
    "Areas summarised to H3 resolution 6 (about 36 km²), built from the resolution 8 hex asset. "
    "One row per (cell, GLOBAL_ID) for each of the 73 sites, plus rows with GLOBAL_ID 'All' for "
    "all sites together, where overlapping sites are counted once. Sites overlap, so the rows of "
    "one cell can add up to more than the cell; use the All rows for the area covered by any "
    "site. A resolution 8 cell counts in full when any part of it lies in a site. Cells outside "
    "every site have no rows.\n\n"
    "```sql\n"
    "-- fishing hours inside any high seas EBSA, by year, from a resolution 6 layer\n"
    "SELECT g.year, SUM(g.fishing_hours * r.covered_share)\n"
    f"FROM read_parquet('s3://{g}') r\n"
    "JOIN <your h6 layer> g ON g.h6 = r.h6 AND g.h0 = r.h0\n"
    "WHERE r.GLOBAL_ID = 'All'\n"
    "GROUP BY g.year\n"
    "```",
    cols)}
DICT["ebsa-high-seas"] = [H6, N_H8, COVERED_KM2, COVERED_SHARE, H0]
GLOBAL_ID_NOTE = " In the resolution 6 rollup, 'All' marks the rows for all sites together."

# ---- IHO high seas -------------------------------------------------------------
g = "public-high-seas/iho/high-seas/rollup-h6/h0=*/data_0.parquet"
cols = [H6, {**N_H8, "description": N_H8["description"].replace("the area", "the high seas")},
        COVERED_KM2, COVERED_SHARE, H0]
SPECS["iho-high-seas"] = {"high-seas-rollup-h6": asset(
    g, "High seas coverage - rollup to H3 resolution 6",
    "Coverage of the high seas, the ocean beyond every country's exclusive economic zone, "
    "summarised to H3 resolution 6 (about 36 km²), built from the resolution 8 high seas hex "
    "asset with each finer cell's cover_frac. One row per cell: the area of the cell in the "
    "high seas. Cells wholly inside national waters or on land have no rows.\n\n"
    "```sql\n"
    "-- high seas area inside a set of resolution 6 cells, in km²\n"
    "SELECT SUM(r.covered_km2)\n"
    f"FROM read_parquet('s3://{g}') r\n"
    "SEMI JOIN <your h6 cells> m ON r.h6 = m.h6 AND r.h0 = m.h0\n"
    "```",
    cols)}
# n_h8 serves only this asset in high-seas/iho; its text names the high seas.
DICT["iho-high-seas"] = [H6, cols[1], COVERED_KM2, COVERED_SHARE, H0]

# Dictionary names that only the rollup asset carries. A parquet asset with no table:columns of
# its own is read as declaring the whole dictionary, so such an asset is first pinned to the
# dictionary as it stood before these names were added.
ROLLUP_ONLY = {"ebsa-high-seas": {"n_h8", "covered_km2", "covered_share"},
               "iho-high-seas": {"n_h8", "covered_km2", "covered_share"}}

if __name__ == "__main__":
    key, path = sys.argv[1], sys.argv[2]
    c = json.load(open(path))
    for k, a in c["assets"].items():
        if k not in SPECS[key] and "parquet" in a.get("type", "") and not a.get("table:columns"):
            a["table:columns"] = [{"name": col["name"], "type": col["type"]}
                                  for col in c.get("table:columns", [])
                                  if col["name"] not in ROLLUP_ONLY[key]]
    c["assets"].update(SPECS[key])
    dcols = c.setdefault("table:columns", [])
    names = {col["name"] for col in dcols}
    for col in DICT[key]:
        if col["name"] not in names:
            dcols.append(col)
            names.add(col["name"])
    if key == "ebsa-high-seas":
        for col in dcols:
            if col["name"] == "GLOBAL_ID" and GLOBAL_ID_NOTE not in col.get("description", ""):
                col["description"] = col.get("description", "") + GLOBAL_ID_NOTE
    c["updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    json.dump(c, open(path, "w"), indent=2, ensure_ascii=False)
    print(f"{key}: added {', '.join(SPECS[key])}")
