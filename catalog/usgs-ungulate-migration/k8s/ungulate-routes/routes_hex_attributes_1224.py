#!/usr/bin/env python3
"""Correct the ungulate-routes text: the hex index carries every route attribute (#1224).

usage: routes_hex_attributes_1224.py collection.json README.md

The first #1224 pass (routes_analysis_1224.py) said the hex holds only `_cng_fid` and H3
columns and joined attributes from the flat GeoParquet. The hex files carry every route
attribute. This replaces that pass's analysis paragraph and README DuckDB example, rewrites
the hex and GeoParquet asset descriptions, lists the attribute columns in the hex asset's
`table:columns` (copied from the GeoParquet asset's), and sets `updated`. Idempotent.
"""
import datetime
import json
import sys

from routes_analysis_1224 import ANALYSIS_TEXT as OLD_ANALYSIS, DUCKDB_NEW as OLD_DUCKDB

ATTRS = ["state", "tribal_land", "species", "herd", "data_type", "ind_year", "first_date",
         "last_date", "volume", "source_release_date"]
ANALYSIS_TEXT = (
    "Use the hex index for analysis. It carries every route attribute ("
    + ", ".join(ATTRS)
    + ") beside `_cng_fid` and the H3 columns h10, h9, h8 and h0: one row for each route and each H3 "
    "resolution 10 cell the route passes through, so it answers questions on its own. To overlay routes on "
    "another layer, such as vegetation, land cover or protected areas, join the hex index to that layer's hex "
    "table on `h10` (or a parent both carry, such as `h8`) and `h0`. This needs no `ST_*` operations. "
    "The flat GeoParquet and the PMTiles hold the line geometry for display: do not explode it into vertices "
    "for analysis."
)
HEX_DESCRIPTION = (
    "One row for each route and each H3 resolution 10 cell it passes through, with every route attribute "
    "and parents h9, h8 and h0. Use it for analysis: join to other hex layers on `h10` (or a shared parent) and `h0`."
)
PARQUET_DESCRIPTION = (
    "The route line geometry for display, one row for each route segment (`_cng_fid`), with its attributes."
)
DUCKDB_NEW = """DuckDB, for analysis: read the hex index, which carries every route attribute. To overlay
another layer, join its hex table on `h10` (or a shared parent) and `h0`.

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT species, COUNT(DISTINCT _cng_fid) AS routes, COUNT(DISTINCT h10) AS cells
FROM read_parquet('s3://public-usgs-ungulate-migration/ungulate-routes/hex/h0=*/data_0.parquet')
GROUP BY species;
-- overlay: ... FROM read_parquet('<routes hex>') h JOIN read_parquet('<other layer hex>') o ON o.h10 = h.h10 AND o.h0 = h.h0
```
"""


def fix(text, duckdb=False):
    text = text.replace(OLD_ANALYSIS, ANALYSIS_TEXT)
    if duckdb:
        text = text.replace(OLD_DUCKDB, DUCKDB_NEW)
    return text


def main(coll_path, readme_path):
    d = json.load(open(coll_path))
    d["description"] = fix(d["description"])
    assert ANALYSIS_TEXT in d["description"], "analysis paragraph not found in the description"
    a = d["assets"]
    a["ungulate-routes-hex"]["description"] = HEX_DESCRIPTION
    a["ungulate-routes-parquet"]["description"] = PARQUET_DESCRIPTION
    flat = {c["name"]: c for c in a["ungulate-routes-parquet"]["table:columns"]}
    hexcols = [c for c in a["ungulate-routes-hex"]["table:columns"] if c["name"] not in ATTRS]
    a["ungulate-routes-hex"]["table:columns"] = hexcols[:1] + [flat[n] for n in ATTRS] + hexcols[1:]
    d["updated"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    json.dump(d, open(coll_path, "w"), indent=2)
    readme = fix(open(readme_path).read(), duckdb=True)
    assert ANALYSIS_TEXT in readme and DUCKDB_NEW in readme, "README text not found"
    open(readme_path, "w").write(readme)


if __name__ == "__main__":
    main(*sys.argv[1:3])
