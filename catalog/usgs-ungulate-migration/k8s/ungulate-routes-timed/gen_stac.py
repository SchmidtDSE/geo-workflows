#!/usr/bin/env python3
"""Write collection.json and README.md for one state's timed routes.

Usage:
    gen_stac.py STATS.json GEOJSON.gz ROUTES_COLLECTION.json OUT_DIR

STATS.json is build_timed_geojson.py's summary. GEOJSON.gz is the object as
published (gzip bytes), so file:size and file:checksum describe what is
stored. ROUTES_COLLECTION.json is the live routes collection, read for its
citation and providers so the two stay the same.
"""
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

BASE = "https://s3-west.nrp-nautilus.io/public-usgs-ungulate-migration"

# What the file is for, and where analysis goes instead (#1218). analysis_pointer_1218.py
# patches the live collections and READMEs with the same text.
ANALYSIS_PARAGRAPH = (
    "This file is for display in GLEN's trajectory animation, which reads it with `id_field: \"track_id\"`; "
    "`cycle: \"year\"` plays every year on one seasonal clock. "
    "It is served gzip-compressed (Content-Encoding: gzip): browsers decompress it on download, and so does `curl --compressed`. "
    "Its per-point times are interpolated for the animation, not GPS fix times, so they do not suit analysis, and SQL should not read this file. "
    "For analysis, such as finding what each route passes through in another layer, use the routes hex index, "
    "`s3://public-usgs-ungulate-migration/ungulate-routes/hex/h0=*/data_0.parquet`: one row for each route and each H3 resolution 10 cell it passes through, "
    "joined to other hex layers on `h10` (or a parent) and `h0`. "
    "Route attributes such as species, herd and dates come from the routes collection's flat parquet, joined on `_cng_fid`."
)
ASSET_DESCRIPTION = (
    "One LineString per track, with an interpolated time for each vertex in `timestamps`, "
    "for display in GLEN's trajectory animation. Served gzip-compressed. "
    "For analysis use the routes hex index instead."
)
DUCKDB_SECTION = """For analysis, read the routes hex index, not this file. One row for each route and
H3 resolution 10 cell it passes through; route attributes join on `_cng_fid`:

```sql
CREATE SECRET (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT r.species, COUNT(DISTINCT h._cng_fid) AS routes, COUNT(DISTINCT h.h10) AS cells
FROM read_parquet('s3://public-usgs-ungulate-migration/ungulate-routes/hex/h0=*/data_0.parquet') h
JOIN read_parquet('s3://public-usgs-ungulate-migration/ungulate-routes.parquet') r USING (_cng_fid)
GROUP BY r.species;
```

"""
LICENSE_URL = "https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits"
LANDING = "https://www.usgs.gov/centers/fort-collins-science-center/science/ungulate-migrations-western-united-states"

COLUMNS = [
    {"name": "track_id", "type": "string",
     "description": "Unique id of this track: the source route's _cng_fid, a dash, and the piece number within that route."},
    {"name": "_cng_fid", "type": "int64",
     "description": "Id of the source route in the USGS ungulate migration routes collection. Routes split at gaps in the GPS fixes share it."},
    {"name": "species", "type": "string", "description": "Species of the collared animal.",
     "values": [{"value": "Elk"}, {"value": "MuleDeer", "description": "Mule deer"},
                {"value": "Pronghorn"}, {"value": "Moose"}]},
    {"name": "herd", "type": "string", "description": "Herd name as published by USGS."},
    {"name": "ind_year", "type": "string",
     "description": "Animal and migration identifier as published by USGS, where the volume provides one."},
    {"name": "season", "type": "string",
     "description": "Season of the migration, from the month of its first date: spring for February to July, fall otherwise.",
     "values": [{"value": "spring"}, {"value": "fall"}]},
    {"name": "first_date", "type": "date", "description": "First date of the source migration route."},
    {"name": "last_date", "type": "date", "description": "Last date of the source migration route."},
    {"name": "timestamps", "type": "array<int64>",
     "description": "Time of each vertex of the line, in milliseconds since 1970-01-01 UTC, one per coordinate. "
                    "Times are interpolated evenly between the route's first and last dates by vertex position."},
    {"name": "geometry", "type": "geometry", "description": "Track line in longitude and latitude (EPSG:4326)."},
]


def multihash_sha256(data):
    return "1220" + hashlib.sha256(data).hexdigest()


def main(stats_path, gz_path, routes_path, out_dir):
    stats = json.loads(Path(stats_path).read_text())
    routes = json.loads(Path(routes_path).read_text())
    blob = Path(gz_path).read_bytes()
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sp = stats["features_by_species"]
    name = stats["state_name"]
    node = f"ungulate-routes-{stats['state'].lower()}-timed"
    key = f"{node}-geojson"
    href = f"{BASE}/{node}.geojson"
    title = f"Timed ungulate migration routes in {name}"

    description = (
        f"GPS migration routes of elk, mule deer, pronghorn and moose in herds that use {name}, "
        f"with a time for every point, for animated maps. "
        f"It holds {stats['features']:,} tracks from {stats['routes']:,} dated migrations in {stats['herds']} herds, "
        f"recorded from {stats['first_date'][:4]} to {stats['last_date'][:4]}. "
        f"The routes are those of the USGS ungulate migration routes collection whose state includes {name}. "
        f"They are not clipped to the state, so parts of some routes lie in {stats['neighbours']}: "
        f"{stats['share_outside_state']:.1%} of the points are outside {name}'s bounding box.\n\n"
        "The USGS routes record a first and a last date for each migration, but not a time for each GPS fix. "
        "Each point's time is therefore interpolated evenly between those dates by its position along the line. "
        "Where and when a migration starts and ends is exact, while the pace along the way is smoothed. "
        "Routes were split where consecutive fixes are more than 10 km apart, so a gap in the collar data does not draw as a straight jump. "
        "Lines were simplified to a tolerance of about 150 m. "
        f"Of {stats['routes_read']:,} {name} routes, {stats['skipped']['no_dates']:,} without usable dates and "
        f"{stats['skipped']['duration']} lasting under half a day or over 150 days were left out.\n\n"
        + ANALYSIS_PARAGRAPH
    )

    collection = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": f"usgs-ungulate-migration/{node}",
        "title": title,
        "description": description,
        "license": "public-domain",
        "providers": routes["providers"],
        "extent": {
            "spatial": {"bbox": [stats["bbox"]]},
            "temporal": {"interval": [[f"{stats['first_date']}T00:00:00Z", f"{stats['last_date']}T00:00:00Z"]]},
        },
        "keywords": ["ungulate", "migration", "animation", "GPS", "elk", "mule deer", "pronghorn", "moose", name, "USGS"],
        "created": now,
        "updated": now,
        "sci:citation": routes["sci:citation"],
        "table:columns": COLUMNS,
        "links": [
            {"rel": "self", "href": f"{BASE}/{node}/collection.json", "type": "application/json"},
            {"rel": "root", "href": "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json", "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": LICENSE_URL, "type": "text/html", "title": "USGS public-domain / U.S. Government Works"},
            {"rel": "derived_from", "href": "../ungulate-routes/collection.json", "type": "application/json",
             "title": "USGS ungulate individual migration routes"},
            {"rel": "about", "href": LANDING, "type": "text/html", "title": "Ungulate Migrations of the Western United States"},
            {"rel": "via", "href": LANDING, "type": "text/html", "title": "Ungulate Migrations of the Western United States"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            key: {
                "href": href,
                "type": "application/geo+json",
                "title": "Timed migration tracks",
                "description": ASSET_DESCRIPTION,
                "roles": ["data"],
                "created": now,
                "file:size": len(blob),
                "file:checksum": multihash_sha256(blob),
            },
        },
    }

    readme = f"""# {title}

{description}

## Contents

| Species | Tracks |
|---|---:|
""" + "".join(f"| {k} | {v:,} |\n" for k, v in sorted(sp.items())) + f"""
Every feature is a LineString whose `timestamps` property has one time per coordinate, in milliseconds since 1970-01-01 UTC.

## MapLibre GL JS

```js
const tracks = await (await fetch('{href}')).json();
map.addSource('tracks', {{ type: 'geojson', data: tracks }});
map.addLayer({{ id: 'tracks', type: 'line', source: 'tracks',
  paint: {{ 'line-color': ['match', ['get', 'species'], 'Elk', '#ff8a5c', 'MuleDeer', '#ffce54', 'Pronghorn', '#68d8ff', '#b0f078'], 'line-width': 1 }} }});
```

## GLEN

```json
{{
  "url": "{BASE}/{node}/collection.json",
  "assets": [{{
    "id": "{key}",
    "display_name": "Ungulate migrations",
    "animation": {{ "type": "trajectory", "id_field": "track_id", "cycle": "year", "cycle_start": "08-01",
                   "show_idle": false, "show_track_line": false, "trail_hours": 168 }}
  }}]
}}
```

## DuckDB

{DUCKDB_SECTION}
## Source and licence

Derived from the USGS ungulate migration routes collection ({BASE}/ungulate-routes/collection.json), compiled from *Ungulate Migrations of the Western United States*, Volumes 1 to 6 (Kauffman et al., U.S. Geological Survey). U.S. Government works are in the public domain.
"""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (out / "README.md").write_text(readme)
    print(json.dumps({"file:size": len(blob), "file:checksum": collection["assets"][key]["file:checksum"]}))


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    main(*sys.argv[1:])
