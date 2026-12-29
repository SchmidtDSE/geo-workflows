#!/usr/bin/env python3
"""Update the live landmark/indicative-pt collection after its rebuild (#44, #1061).

    set_stac.py LIVE.json WORK OUT

WORK holds indicative-pt.parquet, indicative-pt.pmtiles, style.json and thumbnail.png. Writes
OUT/collection.json and OUT/README.md: the PMTiles asset and link, the default style, the thumbnail,
the measured extent and types, and the descriptions. The tiles, style and thumbnail leave out the
locations of isolated Indigenous peoples; the GeoParquet keeps them.
"""
import gzip
import hashlib
import json
import os
import struct
import sys
from datetime import datetime, timezone

import duckdb

BASE = "https://s3-west.nrp-nautilus.io/public-indigenous/landmark"
SELF = f"{BASE}/indicative-pt/collection.json"
FILE_EXT = "https://stac-extensions.github.io/file/v2.1.0/schema.json"
LINK_EXT = "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json"
STYLE = "indicative-pt-ethncty-1"
RETIRED_STYLE = "style-indicative-pt-category"  # coloured the isolated peoples' locations
DESCRIPTION = (
    "Point locations of Indigenous communities and peoples in South America whose land boundaries "
    "LandMark does not map. {n:,} points in seven countries, of two kinds: {ind:,} Indigenous communities "
    "in Argentina, from the Instituto Nacional de Asuntos Indígenas (category Indicative), and {iso} "
    "locations of isolated Indigenous peoples in Brazil, Peru, Bolivia, Colombia, Venezuela and "
    "Ecuador, from members of the RAISG network (category Isolated Indigenous peoples). The map "
    "tiles, default style and thumbnail show the communities in Argentina only: the locations of peoples "
    "living in isolation are left out of them to protect those peoples, and are in the GeoParquet. Use with "
    "indicative-poly for the full indicative layer. The points carry no area: Area_Ofcl is 0 in "
    "every row and does not mean a measured area of zero. There is no H3 hex version of this layer. "
    "Data version: September 2025 (v202509). Source: LandMark (https://landmarkmap.org). License: "
    "CC BY-SA 4.0, under LandMark's Terms of Service. The source shapefile, "
    "LandMark_Indicative_pt_public_v202509.shp, was copied on 19 March 2026 (231,044 bytes, SHA-256 "
    "905c94b896b06526eba3daff4df96522d6835fb616a9eada5d9349162035b337).")


def facts(path):
    b = open(path, "rb").read()
    return {"file:size": len(b), "file:checksum": "1220" + hashlib.sha256(b).hexdigest()}


def tile_fields(path):
    """The layer's fields from the PMTiles v3 metadata."""
    b = open(path, "rb").read()
    off, n = struct.unpack_from("<QQ", b, 24)
    meta = b[off:off + n]
    if b[97] == 2:
        meta = gzip.decompress(meta)
    layer, = json.loads(meta)["vector_layers"]
    assert layer["id"] == "indicative-pt", layer["id"]
    return [{"name": k, "type": v} for k, v in layer["fields"].items()]


def main(live, work, out):
    c = json.load(open(live))
    pq, pm = f"{work}/indicative-pt.parquet", f"{work}/indicative-pt.pmtiles"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    schema = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM '{pq}'").fetchall()}
    assert schema["geom"].startswith("GEOMETRY"), schema["geom"]
    n, ind, iso, areas, valid, *box = con.execute(
        f"SELECT count(*), count(*) FILTER (Category = 'Indicative'), "
        f"count(*) FILTER (Category = 'Isolated Indigenous peoples'), count(*) FILTER (Area_Ofcl <> 0), "
        f"count(*) FILTER (ST_IsValid(geom) AND NOT ST_IsEmpty(geom)), "
        f"min(ST_XMin(geom)), min(ST_YMin(geom)), max(ST_XMax(geom)), max(ST_YMax(geom)) FROM '{pq}'").fetchone()
    assert n == valid == ind + iso == 2062 and areas == 0, (n, valid, ind, iso, areas)

    c["description"] = DESCRIPTION.format(n=n, ind=ind, iso=iso)
    c["extent"]["spatial"]["bbox"] = [[round(v, 4) for v in box]]
    names = [x["name"] for x in c["table:columns"]]
    if "bbox" not in names:
        names.append("bbox")
        c["table:columns"].append({"name": "bbox", "type": "struct", "description":
                                   "Bounding box of the feature in degrees (xmin, ymin, xmax, ymax)."})
    assert set(names) == set(schema), set(names) ^ set(schema)
    kinds = {"BIGINT": "int64", "INTEGER": "int32", "DOUBLE": "double", "VARCHAR": "string"}
    for x in c["table:columns"]:
        t = schema[x["name"]]
        x["type"] = "geometry" if t.startswith("GEOMETRY") else "struct" if t.startswith("STRUCT") else kinds[t]
        if x["name"] == "geom":
            x["description"] = "Point location in WGS84 (OGC:CRS84), stored as a MultiPoint with one point."
        elif x["name"] == "Area_Ofcl":
            x["description"] = "Official recorded area (hectares). 0 in every row of this layer: no area was recorded."
        elif x["name"] == "Identity":
            x["description"] = "Identity of the community. Every feature in this layer is Indigenous."
            x["values"] = ["Indigenous"]
        elif x["name"] == "Category":
            x["description"] = ("Kind of location. Values: Indicative=Indigenous community in Argentina, "
                                "Isolated Indigenous peoples=location of a people living in isolation")

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    c["updated"] = now
    a = c["assets"]
    a["indicative-pt-parquet"].update(
        {"description": "One row per point, with every LandMark attribute.", "created": now, **facts(pq)})
    a["indicative-pt-pmtiles"] = {
        "href": f"{BASE}/indicative-pt.pmtiles", "type": "application/vnd.pmtiles",
        "title": "Indicative Areas Point PMTiles (vector tiles)", "roles": ["data", "visual"],
        "description": (f"Vector tiles of the {ind:,} Indigenous communities in Argentina, for web maps. The {iso} "
                        "locations of isolated Indigenous peoples are left out."),
        "vector:layers": ["indicative-pt"], "created": now, "table:columns": tile_fields(pm), **facts(pm)}
    a.pop(RETIRED_STYLE, None)
    style = json.load(open(f"{work}/style.json"))
    assert "solated" not in json.dumps(style)
    a[f"style-{STYLE}"] = {
        "href": f"{BASE}/indicative-pt/styles/{STYLE}.json", "type": "application/vnd.mapbox.style+json",
        "title": "Indigenous communities in Argentina by people", "description": style["metadata"]["description"],
        "roles": ["style", "default"], **facts(f"{work}/style.json")}
    a["thumbnail"] = {
        "href": f"{BASE}/indicative-pt/thumbnail.png", "type": "image/png", "roles": ["thumbnail"],
        "title": "Thumbnail", "description": f"Preview drawn from the collection's default style style-{STYLE}.",
        **facts(f"{work}/thumbnail.png")}
    c["links"] = [l for l in c["links"] if l["rel"] not in ("pmtiles", "describedby")] + [
        {"rel": "pmtiles", "href": f"{BASE}/indicative-pt.pmtiles", "type": "application/vnd.pmtiles",
         "title": "Indicative Areas Point PMTiles (vector tiles)", "pmtiles:layers": ["indicative-pt"]},
        {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "Dataset documentation"}]
    for e in (FILE_EXT, LINK_EXT):
        if e not in c["stac_extensions"]:
            c["stac_extensions"].append(e)

    os.makedirs(out, exist_ok=True)
    with open(f"{out}/collection.json", "w") as f:
        json.dump(c, f, indent=2, ensure_ascii=False)
        f.write("\n")
    with open(f"{out}/README.md", "w") as f:
        f.write(f"""# {c['title']}

{c['description']}

## Files

| Asset | Location |
|---|---|
| GeoParquet | {BASE}/indicative-pt.parquet |
| PMTiles, source layer `indicative-pt` | {BASE}/indicative-pt.pmtiles |

## Usage

DuckDB:

```sql
INSTALL httpfs; LOAD httpfs; INSTALL spatial; LOAD spatial;
SELECT Category, Country, count(*) AS points
FROM read_parquet('{BASE}/indicative-pt.parquet')
GROUP BY ALL ORDER BY points DESC;
```

MapLibre GL JS, with the `pmtiles` protocol registered. The `source-layer` is `indicative-pt`:

```js
map.addSource('indicative-pt', {{ type: 'vector', url: 'pmtiles://{BASE}/indicative-pt.pmtiles' }});
map.addLayer({{ id: 'indicative-pt', type: 'circle', source: 'indicative-pt', 'source-layer': 'indicative-pt' }});
```

## License

CC BY-SA 4.0: https://creativecommons.org/licenses/by-sa/4.0/
LandMark Terms of Service: https://landmark.wridata.org/LandMark/LandMark_Terms_of_Service_202408.pdf

## Source

Cite as: {c['sci:citation']}

## Metadata

STAC: {SELF}
""")


if __name__ == "__main__":
    main(*sys.argv[1:])
