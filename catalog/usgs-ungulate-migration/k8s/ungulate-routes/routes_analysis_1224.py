#!/usr/bin/env python3
"""Point the live ungulate-routes collection and README at its hex index for analysis (#1224).

usage: routes_analysis_1224.py collection.json README.md

Replaces the sentences that call the hex "a lean spatial index" (from OLD_START to
OLD_END) with ANALYSIS_TEXT in the collection description and the README, sets the
hex, GeoParquet and PMTiles asset descriptions, replaces the README's DuckDB example with a hex join, and
sets `updated`. Idempotent: a file already carrying the new text is left as it is.
"""
import datetime
import json
import sys

OLD_START = "Hex is a lean spatial index"
OLD_END = "join `hex._cng_fid = parquet._cng_fid`."
ANALYSIS_TEXT = (
    "Use the hex index for analysis. It holds only `_cng_fid` and H3 columns: one row for each route "
    "and each H3 resolution 10 cell the route passes through. To overlay routes on another layer, such as "
    "vegetation, land cover or protected areas, join the hex index to that layer's hex table on `h10` "
    "(or a parent both carry, such as `h8`) and `h0`, and take route attributes (species, herd, ind_year, "
    "first_date, last_date, …) from the flat GeoParquet, joined on `_cng_fid`. "
    "This needs no `ST_*` operations. The line geometry in the GeoParquet and PMTiles is for display: "
    "do not explode it into vertices for analysis."
)
HEX_DESCRIPTION = (
    "One row for each route and each H3 resolution 10 cell it passes through, with parents h9, h8 and h0. "
    "Use it for analysis: join to other hex layers on `h10` (or a shared parent) and `h0`, "
    "and to route attributes in the GeoParquet on `_cng_fid`."
)
PARQUET_DESCRIPTION = (
    "One row for each route segment: its attributes and LineString geometry. "
    "Take route attributes from here, joined to the hex index on `_cng_fid`; the geometry is for display."
)
PMTILES_DESCRIPTION = "Vector tiles of the routes, for map display."
DUCKDB_OLD = "DuckDB:\n\n```sql\n"
DUCKDB_NEW = """DuckDB, for analysis: read the hex index and join route attributes on `_cng_fid`. To overlay
another layer, join its hex table on `h10` (or a shared parent) and `h0`.

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT r.species, COUNT(DISTINCT h._cng_fid) AS routes, COUNT(DISTINCT h.h10) AS cells
FROM read_parquet('s3://public-usgs-ungulate-migration/ungulate-routes/hex/h0=*/data_0.parquet') h
JOIN read_parquet('s3://public-usgs-ungulate-migration/ungulate-routes.parquet') r USING (_cng_fid)
GROUP BY r.species;
-- overlay: ... JOIN read_parquet('<other layer hex>') o ON o.h10 = h.h10 AND o.h0 = h.h0
```
"""


def swap(text):
    if ANALYSIS_TEXT in text:
        return text
    i = text.index(OLD_START)
    j = text.index(OLD_END, i) + len(OLD_END)
    return text[:i] + ANALYSIS_TEXT + text[j:]


def main(coll_path, readme_path):
    d = json.load(open(coll_path))
    d["description"] = swap(d["description"])
    d["assets"]["ungulate-routes-hex"]["description"] = HEX_DESCRIPTION
    d["assets"]["ungulate-routes-parquet"]["description"] = PARQUET_DESCRIPTION
    d["assets"]["ungulate-routes-pmtiles"]["description"] = PMTILES_DESCRIPTION
    d["updated"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    json.dump(d, open(coll_path, "w"), indent=2)
    readme = swap(open(readme_path).read())
    if DUCKDB_NEW not in readme:
        i = readme.index(DUCKDB_OLD)
        j = readme.index("```\n", i + len(DUCKDB_OLD)) + len("```\n")
        readme = readme[:i] + DUCKDB_NEW + readme[j:]
    open(readme_path, "w").write(readme)


if __name__ == "__main__":
    main(*sys.argv[1:3])
