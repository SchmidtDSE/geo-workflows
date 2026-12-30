#!/usr/bin/env python3
"""STAC, README and default style for indigenous/peru-piaci-reserves (#1279).

    gen_stac.py WORK OUT

WORK holds what the publish job copied: peru-piaci-reserves.parquet and .pmtiles, checksums.json,
source.json (access date, size and checksum of the staged download), hex.json (hex row and cell
counts), style.json, thumbnail.png, and the live bucket node catalog.json and README.md.
OUT receives collection.json, README.md, style.json, and node/{catalog.json,README.md}: the bucket
node with this collection added, no longer described as LandMark only.
"""
import gzip
import hashlib
import json
import struct
import sys
from pathlib import Path

import duckdb

DS = "peru-piaci-reserves"
PUB = "https://s3-west.nrp-nautilus.io/public-indigenous"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
LIST = "https://bdpi.cultura.gob.pe/piaci"
PORTAL = "https://geoportal.cultura.gob.pe/mapa/portal"
CAPS = "https://geoservicios.cultura.gob.pe/geoserver/geoprocesamiento/ows?service=WFS&version=1.1.0&request=GetCapabilities"
TITLE = "Peru: Reserves for Indigenous Peoples in Isolation and Initial Contact"
PROPOSED = "Solicitud de creación de Reserva Indígena"
CATEGORIES = {
    "Reserva Indígena": "established Indigenous reserve",
    "Reserva Territorial": "established territorial reserve (an earlier legal category)",
    PROPOSED: "requested Indigenous reserve that is not established",
}
STYLE = f"{DS}-categoria"
COLUMNS = {
    "_cng_fid": "Row id assigned at conversion, one per polygon.",
    "OGC_FID": "Row number given when the source file was read. Use _cng_fid to identify a polygon.",
    "id": "Feature id given by the ministry's map service.",
    "nombre": "Name of the reserve or of the requested reserve. Kakataibo Norte y Sur has two polygons with the same name.",
    "categoria": "Legal category. Values: " + ", ".join(f"{k}={v}" for k, v in CATEGORIES.items()),
    "departamento": "Department or departments of Peru the polygon lies in, separated by semicolons.",
    "bbox": "Bounding box of the polygon in degrees (xmin, ymin, xmax, ymax).",
    "geom": "Boundary in longitude and latitude (OGC:CRS84).",
    "h10": "H3 cell id at resolution 10.",
    "h9": "H3 cell id at resolution 9.",
    "h8": "H3 cell id at resolution 8.",
    "h0": "H3 cell id at resolution 0, the partition key.",
}


def facts(path):
    b = Path(path).read_bytes()
    return {"file:size": len(b), "file:checksum": "1220" + hashlib.sha256(b).hexdigest()}


def tile_fields(path):
    b = Path(path).read_bytes()
    off, n = struct.unpack_from("<QQ", b, 24)
    meta = b[off:off + n]
    layer, = json.loads(gzip.decompress(meta) if b[97] == 2 else meta)["vector_layers"]
    assert layer["id"] == DS, layer["id"]
    return [{"name": k, "type": v} for k, v in layer["fields"].items()]


def stype(t):
    if t.startswith("GEOMETRY"):
        return "geometry"
    if t.startswith("STRUCT"):
        return "struct"
    return {"BIGINT": "int64", "UBIGINT": "uint64", "VARCHAR": "string", "DOUBLE": "double"}[t]


def main(work, out):
    W, O = Path(work), Path(out)
    (O / "node").mkdir(parents=True, exist_ok=True)
    src, hexa = json.loads((W / "source.json").read_text()), json.loads((W / "hex.json").read_text())
    pq, pm = W / f"{DS}.parquet", W / f"{DS}.pmtiles"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    schema = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM '{pq}'").fetchall()}
    n, fids, valid, *box = con.execute(
        f"SELECT count(*), count(DISTINCT _cng_fid), count(*) FILTER (ST_IsValid(geom)), min(ST_XMin(geom)), "
        f"min(ST_YMin(geom)), max(ST_XMax(geom)), max(ST_YMax(geom)) FROM '{pq}'").fetchone()
    assert n == fids == valid == 14, (n, fids, valid)
    kinds = dict(con.execute(f"SELECT categoria, count(DISTINCT nombre) FROM '{pq}' GROUP BY 1").fetchall())
    assert kinds == {"Reserva Indígena": 6, "Reserva Territorial": 2, PROPOSED: 5}, kinds
    names = lambda q: ", ".join(r[0] for r in con.execute(
        f"SELECT DISTINCT nombre FROM '{pq}' WHERE categoria {q} ORDER BY 1", [PROPOSED]).fetchall())
    est, prop = names("<> ?").replace("Kugapakori, Nahua, Nanti y otros", "“Kugapakori, Nahua, Nanti y otros”"), \
        names("= ?").replace("Napo, Tigre y afluentes", "“Napo, Tigre y afluentes”")
    assert -82 < box[0] < box[2] < -68 and -19 < box[1] < box[3] < 0, box
    day = src["accessed"][:10]

    desc = f"""Boundaries of the areas Peru sets aside for Indigenous peoples living in isolation or in initial contact (PIACI), from the Ministry of Culture. There are 8 established reserves: {est}. A further 5 areas are requests for new reserves that had not been established when the data was read: {prop}. The column categoria tells them apart:

```sql
-- established reserves only
SELECT nombre, categoria, departamento
FROM read_parquet('{PUB}/{DS}.parquet')
WHERE categoria <> '{PROPOSED}'
```

These are officially published territories, not the locations of people. Peoples in isolation have chosen to have no contact. The Inter-American Commission on Human Rights says this should be understood as their answer to any consultation, so consent to an activity in these areas cannot be sought from them. They may also be present outside the mapped areas.

The ministry states that its database of Indigenous peoples is a reference, not a register. LandMark's layers in this catalog do not include these reserves.

Source: map service of the Ministry of Culture's geoportal, layer mc_reserva_piaci_ubigeo, read on {day} ({src['size']:,} bytes, SHA-256 {src['sha256']}). The ministry gives no edition label. No licence is stated: the map service lists its fees and access constraints as NONE, and no grant of reuse rights has been located. Credit the Ministry of Culture of Peru."""

    hex_cols = [(c["name"], c["type"]) for c in hexa["columns"]]
    present = list(dict.fromkeys([*schema, *(c for c, _ in hex_cols)]))
    missing = [c for c in present if c not in COLUMNS]
    assert not missing, missing
    types = {**{c: stype(t) for c, t in hex_cols}, **{c: stype(t) for c, t in schema.items()}}
    dictionary = [{"name": c, "type": types[c], "description": COLUMNS[c],
                   **({"values": list(CATEGORIES)} if c == "categoria" else {})} for c in present]

    sums = json.loads((W / "checksums.json").read_text())
    made = {k: v["created"] for k, v in sums["files"].items()}
    hex_made = max(v for k, v in made.items() if k.startswith(f"{DS}/hex/"))
    style = json.loads((W / "style.json").read_text())
    style["sources"]["data"]["url"] = f"pmtiles://../../{DS}.pmtiles"
    (O / "style.json").write_text(json.dumps(style, indent=2, ensure_ascii=False) + "\n")

    c = {
        "type": "Collection", "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json",
            "https://stac-extensions.github.io/storage/v2.0.0/schema.json",
            "https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": f"indigenous/{DS}", "title": TITLE, "description": desc, "license": "other",
        "keywords": ["Peru", "Indigenous peoples", "isolated peoples", "initial contact", "PIACI", "reserves",
                     "land rights", "Amazon"],
        "providers": [
            {"name": "Ministerio de Cultura del Perú", "roles": ["producer"], "url": LIST},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://github.com/boettiger-lab"},
        ],
        "extent": {"spatial": {"bbox": [[round(v, 5) for v in box]]},
                   "temporal": {"interval": [[None, src["accessed"]]]}},
        "created": min(made.values()), "updated": max(made.values()),
        "sci:citation": (f"Ministerio de Cultura del Perú. Reserva PIACI (reservas indígenas y territoriales, y "
                         f"solicitudes). Geoportal, {PORTAL}. Accessed {day}."),
        "table:columns": dictionary,
        "partition:scheme": "hive", "partition:strategy": "h3",
        "partition:keys": [{"name": "h0", "type": "int64", "description": "H3 resolution-0 cell id"}],
        "partition:glob": f"s3://public-indigenous/{DS}/hex/h0=*/data_0.parquet",
        "partition:file_count": hexa["files"],
        "storage:schemes": {"nrp": {"type": "custom-s3", "platform": "https://s3-west.nrp-nautilus.io",
                                    "bucket": "public-indigenous"}},
        "links": [
            {"rel": "self", "href": f"{PUB}/{DS}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": CAPS, "type": "application/xml",
             "title": "Map service description: fees and access constraints NONE, no licence stated"},
            {"rel": "about", "href": LIST, "type": "text/html", "title": "The ministry's list of reserves, with decrees and maps"},
            {"rel": "via", "href": LIST, "type": "text/html", "title": "The ministry's list of reserves, with decrees and maps"},
            {"rel": "source", "href": PORTAL, "type": "text/html", "title": "Geoportal, layer Reserva PIACI"},
            {"rel": "pmtiles", "href": f"{PUB}/{DS}.pmtiles", "type": "application/vnd.pmtiles",
             "title": "Reserves (vector tiles)", "pmtiles:layers": [DS]},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            f"{DS}-parquet": {
                "href": f"{PUB}/{DS}.parquet", "type": "application/vnd.apache.parquet",
                "title": "Reserves (GeoParquet)", "roles": ["data"], "created": made[f"{DS}.parquet"], "table:row_count": n,
                "description": "One row per polygon: 14 polygons, 9 for the 8 established reserves and 5 for requested ones.",
                "table:columns": [{"name": k, "type": stype(t)} for k, t in schema.items()], **facts(pq)},
            f"{DS}-pmtiles": {
                "href": f"{PUB}/{DS}.pmtiles", "type": "application/vnd.pmtiles",
                "title": "Reserves (vector tiles)", "roles": ["data", "visual"], "created": made[f"{DS}.pmtiles"],
                "description": "Vector tiles of all 14 polygons, established and requested, for web maps.",
                "vector:layers": [DS], "table:columns": tile_fields(pm), **facts(pm)},
            f"{DS}-hex": {
                "href": f"{PUB}/{DS}/hex/h0=*/data_0.parquet", "type": "application/vnd.apache.parquet",
                "title": "Reserves (H3 resolution 10)", "roles": ["data"], "created": hex_made,
                "description": (f"One row per polygon and H3 resolution-10 cell (about 1.5 ha), {hexa['rows']:,} rows. Every "
                                "attribute is repeated on every cell the polygon covers. Established and requested reserves "
                                "are both included, so filter on categoria to use one kind. "
                                + hexa["overlap_note"]),
                "h3:native_resolution": 10, "h3:parent_resolutions": [9, 8, 0],
                "table:columns": [{"name": k, "type": stype(t)} for k, t in hex_cols]},
            f"style-{STYLE}": {
                "href": f"{PUB}/{DS}/styles/{STYLE}.json", "type": "application/vnd.mapbox.style+json",
                "title": style["name"], "description": style["metadata"]["description"],
                "roles": ["style", "default"], **facts(O / "style.json")},
            "thumbnail": {
                "href": f"{PUB}/{DS}/thumbnail.png", "type": "image/png", "title": "Thumbnail", "roles": ["thumbnail"],
                "description": f"Preview drawn from the collection's default style style-{STYLE}.",
                **facts(W / "thumbnail.png")},
        },
    }
    for ext in ("parquet", "pmtiles"):
        a, b = c["assets"][f"{DS}-{ext}"]["file:checksum"], sums["files"][f"{DS}.{ext}"]["file:checksum"]
        assert a == b, f"{DS}.{ext}: {a} here, {b} in checksums.json"
    (O / "collection.json").write_text(json.dumps(c, indent=2, ensure_ascii=False) + "\n")

    table = "\n".join(f"| {a} | {b} | {d} |" for a, b, d in con.execute(
        f"SELECT nombre, categoria, departamento FROM '{pq}' ORDER BY categoria = ?, nombre", [PROPOSED]).fetchall())
    (O / "README.md").write_text(f"""# {TITLE}

{desc}

## Polygons

| Name | Category | Departments |
|---|---|---|
{table}

## Files

| Asset | Location |
|---|---|
| GeoParquet | {PUB}/{DS}.parquet |
| PMTiles, source layer `{DS}` | {PUB}/{DS}.pmtiles |
| H3 hex, resolution 10 with 9, 8 and 0 | s3://public-indigenous/{DS}/hex/h0=*/data_0.parquet |

## Usage

DuckDB, the established reserves that reach each resolution-8 cell:

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET nrp (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT h8, string_agg(DISTINCT nombre, '; ') AS reserves
FROM read_parquet('s3://public-indigenous/{DS}/hex/h0=*/data_0.parquet', hive_partitioning = true)
WHERE categoria <> '{PROPOSED}'
GROUP BY h8;
```

MapLibre GL JS, with the `pmtiles` protocol registered. The `source-layer` is `{DS}`:

```js
map.addSource('{DS}', {{ type: 'vector', url: 'pmtiles://{PUB}/{DS}.pmtiles' }});
map.addLayer({{ id: '{DS}', type: 'fill', source: '{DS}', 'source-layer': '{DS}',
  paint: {{ 'fill-color': '#7b3294', 'fill-opacity': 0.4 }} }});
```

## Source

Cite as: {c['sci:citation']}
""")

    # The bucket node was written for LandMark alone.
    node = json.loads((W / "catalog.json").read_text())
    node["title"] = "Indigenous and Community Lands"
    if DS not in json.dumps(node["links"]):
        node["description"] = ("Maps of the lands of Indigenous Peoples and local communities. " + node["description"]
                               + " Peru's reserves for Indigenous peoples in isolation and initial contact, established "
                               "and requested, are a separate dataset from the Ministry of Culture of Peru, with its own terms.")
        i = max(k for k, l in enumerate(node["links"]) if l["rel"] == "child") + 1
        node["links"].insert(i, {"rel": "child", "href": f"./{DS}/collection.json", "type": "application/json", "title": TITLE})
        node["providers"].insert(1, {"name": "Ministerio de Cultura del Perú", "roles": ["producer"], "url": LIST})
        for l in node["links"]:
            if l["rel"] == "license":
                l["title"] = "CC BY-SA 4.0 (LandMark layers)"
    (O / "node/catalog.json").write_text(json.dumps(node, indent=2, ensure_ascii=False) + "\n")
    r = (W / "README.md").read_text()
    if DS not in r:
        head, mark = "# LandMark: Indigenous & Community Land Rights (v202509)\n", "---\n\n## Field Descriptions\n\nThe layers share"
        assert r.count(head) == 1 and r.count(mark) == 1
        r = r.replace(head, "# Indigenous and Community Lands\n\nTwo sources: LandMark's four global layers, described "
                      f"below, and [Peru's reserves for peoples in isolation and initial contact](./{DS}/README.md), "
                      "from the Ministry of Culture of Peru, which has its own terms.\n\n## LandMark (v202509)\n")
        r = r.replace(mark, f"### Peru: reserves for peoples in isolation and initial contact (`{DS}`)\n14 polygons, "
                      f"established and requested, from the Ministry of Culture of Peru. See [its README](./{DS}/README.md).\n\n"
                      "---\n\n## Field Descriptions\n\nThe LandMark layers share")
    (O / "node/README.md").write_text(r)
    print("polygons", n, "bbox", box, "hex rows", hexa["rows"])


if __name__ == "__main__":
    main(*sys.argv[1:])
