#!/usr/bin/env python3
"""STAC for the Galapagos Albatrosses Movebank study (#1199): the movebank/galapagos-albatrosses
collection, its reference-data table, the new public-movebank bucket node, their READMEs, and the
root catalog with one child link added.

Usage: gen_stac.py WORK OUT

WORK holds what the publish job downloaded:
  galapagos-albatrosses.parquet, hex/h0=*/data_0.parquet   the published data
  galapagos-albatrosses.checksums.json                      written by the generated checksums step
  provenance.json, reference-data.csv                       staged by galapagos-albatrosses-stage.yaml
  style.json, thumbnail.png                                 drawn by cng-datasets style / vector-thumbnail
  root.json                                                 the live root catalog
OUT receives catalog.json, README.md, root.json and galapagos-albatrosses/{collection.json,
README.md, reference-data.parquet, styles/..., thumbnail.png}. Every count, range and extent is
measured from the data here, never typed in.
"""
import hashlib
import json
import shutil
import sys
from pathlib import Path

import duckdb

BUCKET = "public-movebank"
DS = "galapagos-albatrosses"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
DOI = "https://doi.org/10.5441/001/1.3hp3s250"
PAPER = "https://doi.org/10.1186/2051-3933-1-3"
STUDY = "https://www.movebank.org/cms/webapp?gwt_fragment=page=studies,path=study2911040"
MOVEBANK = "https://www.movebank.org/"
MDR = "https://www.movebank.org/cms/movebank-content/data-repository"
DICTIONARY = "https://www.movebank.org/cms/movebank-content/movebank-attribute-dictionary"
CC0 = "https://creativecommons.org/publicdomain/zero/1.0/"
STYLE_REL = f"styles/{DS}-individual.json"

E = "From the e-obs GPS tag. "
DESC = {
    "_cng_fid": "Feature id assigned at conversion, one per event. It joins the GeoParquet, the PMTiles and the hex.",
    "event-id": "Movebank's unique identifier for the event (one GPS record).",
    "timestamp": "Date and time of the GPS record, in UTC.",
    "location-long": "Longitude in decimal degrees (WGS84). Empty for failed fixes.",
    "location-lat": "Latitude in decimal degrees (WGS84). Empty for failed fixes.",
    "eobs:battery-voltage": E + "Unloaded battery voltage, in millivolts.",
    "eobs:fix-battery-voltage": E + "Battery voltage while the GPS module was acquiring the fix, in millivolts.",
    "eobs:horizontal-accuracy-estimate": E + "Horizontal inaccuracy estimate calculated by the GPS module, in metres. Empty for failed fixes.",
    "eobs:key-bin-checksum": E + "Checksum of the original binary record, which Movebank uses to compare records.",
    "eobs:speed-accuracy-estimate": E + "Speed inaccuracy estimate calculated by the GPS module, in metres per second. The module's estimate is conservative and can be very high. Empty for failed fixes.",
    "eobs:start-timestamp": E + "Date and time the tag began the record, in GPS time, which differs from UTC by a few leap seconds.",
    "eobs:status": E + "Record status. Values: A=position and time within the tag's accuracy masks, D=no valid data (a failed fix, with no location).",
    "eobs:temperature": E + "Temperature in degrees Celsius. Not calibrated, so only a rough guide.",
    "eobs:type-of-fix": E + "Type of GPS fix. Values: 3=3D fix, 0=no fix (the failed fixes).",
    "eobs:used-time-to-get-fix": E + "Time the GPS module needed to get the fix, in seconds.",
    "ground-speed": "Ground speed reported for the fix, in metres per second. Values are as Movebank holds them and include a few implausibly high ones; nothing was filtered. Empty for failed fixes.",
    "heading": "Direction of travel in degrees clockwise from north (0 north, 90 east, 180 south). Empty for failed fixes.",
    "height-above-ellipsoid": "Height above the WGS84 ellipsoid returned by the GPS, in metres. Empty for failed fixes.",
    "visible": "Whether Movebank shows the event on its map; false would mark an outlier. Every event in this study is true.",
    "sensor-type": "Type of sensor that recorded the event. Every event is gps.",
    "individual-taxon-canonical-name": "Scientific name of the animal. Every event is Phoebastria irrorata, the waved albatross.",
    "tag-local-identifier": "Identifier of the tag, as given by the study owners. Joins to tag-id in the reference data.",
    "individual-local-identifier": "Identifier of the bird (usually its band number), as given by the study owners. One value per bird; joins to animal-id in the reference data.",
    "study-name": "Name of the Movebank study. Every event is Galapagos Albatrosses.",
    "utm-easting": "Easting of the location in metres, in the UTM zone given by utm-zone (WGS84). Empty for failed fixes.",
    "utm-northing": "Northing of the location in metres, in the UTM zone given by utm-zone (WGS84). Empty for failed fixes.",
    "utm-zone": "UTM zone Movebank used for utm-easting and utm-northing, chosen from each event's location. Empty for failed fixes.",
    "study-timezone": "Time zone of the study's reference location. Every event is Galapagos Time.",
    "study-local-timestamp": "Date and time of the GPS record in the study's time zone (Galapagos Time, UTC minus 6 hours).",
    "geom": "Location of the GPS fix as a point in longitude and latitude (OGC:CRS84). Null for failed fixes.",
    "bbox": "Bounding box of the point, for row-group filtering.",
    "h10": "H3 cell id at resolution 10, the cell holding the GPS fix.",
    "h9": "H3 cell id at resolution 9.",
    "h8": "H3 cell id at resolution 8.",
    "h0": "H3 cell id at resolution 0, the partition key for hive-partitioned reads.",
    # reference data: one row per tag deployment
    "tag-id": "Identifier of the tag. Joins to tag-local-identifier in the events.",
    "animal-id": "Identifier of the bird. Joins to individual-local-identifier in the events.",
    "animal-taxon": "Scientific name of the bird.",
    "deploy-on-date": "Date the tag was deployed. Empty for the six birds tagged at Isla de la Plata.",
    "deploy-on-latitude": "Latitude of the deployment site, in decimal degrees (WGS84).",
    "deploy-on-longitude": "Longitude of the deployment site, in decimal degrees (WGS84).",
    "study-site": "Colony where the bird was tagged.",
    "animal-comments": "Notes on the bird from the study owners, such as its nest stage when tagged.",
    "tag-manufacturer-name": "Maker of the tag.",
    "tag-mass": "Mass of the tag, in grams.",
    "animal-life-stage": "Life stage of the bird when tagged.",
    "deployment-comments": "Notes on the deployment from the study owners: whether the bird's track was used in the analysis of Dodge et al. (2013).",
    "duty-cycle": "How often the tag recorded a location.",
    "attachment-type": "How the tag was attached to the bird.",
    "tag-readout-method": "How data were retrieved from the tag.",
    "manipulation-type": "Whether the bird was manipulated beyond the tag attachment.",
}

STAC_TYPE = {"BIGINT": "int64", "UBIGINT": "uint64", "INTEGER": "int32", "VARCHAR": "string",
             "BOOLEAN": "boolean", "DOUBLE": "double", "DATE": "date", "TIMESTAMP": "timestamp"}
TILE_TYPE = {"int64": "Number", "uint64": "Number", "int32": "Number", "double": "Number",
             "string": "String", "boolean": "Boolean", "date": "String", "timestamp": "String"}


def stac_type(t):
    if t.startswith("GEOMETRY"):
        return "geometry"
    if t.startswith("STRUCT"):
        return "struct"
    return STAC_TYPE[t]


def multihash(path):
    return "1220" + hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main(work, out):
    W, O = Path(work), Path(out)
    D = O / DS
    (D / "styles").mkdir(parents=True, exist_ok=True)
    prov = json.loads((W / "provenance.json").read_text())
    sums = json.loads((W / f"{DS}.checksums.json").read_text())["files"]
    root = json.loads((W / "root.json").read_text())
    accessed = prov["accessed"][:10]
    ev, rf = prov["files"]["events.csv"], prov["files"]["reference-data.csv"]

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial;")
    q = lambda s: con.sql(s).fetchall()

    # Reference data: upstream ends lines with a bare carriage return; normalise, then convert.
    txt = (W / "reference-data.csv").read_bytes().decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
    (W / "reference-data.norm.csv").write_text(txt)
    ref_path = D / "reference-data.parquet"
    con.sql(f"""COPY (SELECT * FROM read_csv('{W / "reference-data.norm.csv"}', header=true, all_varchar=false)
                     ORDER BY "tag-id") TO '{ref_path}' (FORMAT parquet, COMPRESSION zstd)""")

    gpq = str(W / f"{DS}.parquet")
    hexg = str(W / "hex" / "h0=*" / "data_0.parquet")
    cols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{gpq}'))")
    hcols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{hexg}', hive_partitioning=false))")
    rcols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{ref_path}'))")
    unknown = {c for c, _ in cols + hcols + rcols} - DESC.keys()
    assert not unknown, f"undocumented columns: {unknown}"

    n, npt, nbird, t0, t1, xmin, ymin, xmax, ymax = q(f"""
        SELECT count(*), count(geom), count(DISTINCT "individual-local-identifier"),
               min("timestamp"), max("timestamp"),
               min(ST_X(geom)), min(ST_Y(geom)), max(ST_X(geom)), max(ST_Y(geom))
        FROM read_parquet('{gpq}')""")[0]
    nfail = n - npt
    assert q(f"""SELECT count(*) FROM read_parquet('{gpq}')
                 WHERE (geom IS NULL) <> ("eobs:status" = 'D')""")[0][0] == 0, "failed fixes are not exactly status D"
    status = [v for (v,) in q(f'SELECT DISTINCT "eobs:status" FROM read_parquet(\'{gpq}\') ORDER BY 1')]
    tof = [v for (v,) in q(f'SELECT DISTINCT "eobs:type-of-fix" FROM read_parquet(\'{gpq}\') ORDER BY 1 DESC')]
    assert status == ["A", "D"] and tof == [3, 0], (status, tof)
    nhex, nhexfid, nh10 = q(f"SELECT count(*), count(DISTINCT _cng_fid), count(DISTINCT h10) FROM read_parquet('{hexg}')")[0]
    assert nhex == npt == nhexfid, (nhex, npt, nhexfid)
    nref, nref_birds = q(f"SELECT count(*), count(DISTINCT \"animal-id\") FROM read_parquet('{ref_path}')")[0]
    assert nref == nbird == nref_birds, (nref, nbird, nref_birds)
    assert q(f"""SELECT count(*) FROM (SELECT DISTINCT "individual-local-identifier" i FROM read_parquet('{gpq}'))
                 ANTI JOIN read_parquet('{ref_path}') r ON i = r."animal-id" """)[0][0] == 0, "bird ids do not join"
    sites = q(f"""SELECT "study-site", count(*) FROM read_parquet('{ref_path}') GROUP BY 1 ORDER BY 2 DESC""")
    sites_txt = ", ".join(f"{c} at {s}" for s, c in sites)
    hexfiles = sorted(k for k in sums if k.startswith(f"{DS}/hex/"))
    d0, d1 = str(t0)[:10], str(t1)[:10]

    title = "Waved albatross GPS tracks from Galápagos and Isla de la Plata, 2008"
    description = (
        f"GPS tracks of {nbird} waved albatrosses (Phoebastria irrorata) tagged at their breeding colonies "
        f"({sites_txt}) and followed from {d0} to {d1}, one location every 90 minutes. This is the complete "
        f"Movebank study \"Galapagos Albatrosses\" (study id 2911040), as published in the Movebank Data "
        f"Repository by Cruz, Proaño, Anderson, Huyvaert and Wikelski (2013). The tracks run from the "
        f"Galápagos Islands east to the coasts of Ecuador and Peru, where the birds forage.\n\n"
        f"Each row is one GPS record ({n:,} in all), with every attribute Movebank publishes: time, location, "
        f"the tag's own accuracy and battery readings, the reported ground speed and heading, and the bird's "
        f"identifier. {nfail:,} records are failed fixes (status D) with no location; they are kept with an "
        f"empty geometry so that every record the tags sent is in the GeoParquet, and they are not in the map "
        f"tiles or the hex. Values are as Movebank holds them; no outliers were removed, and Movebank marks no "
        f"record in this study as an outlier.\n\n"
        f"A companion table, reference-data.parquet, has one row per tagged bird: colony, deployment date and "
        f"position, nest stage, tag details, and whether the authors used the track in their analysis. Join it "
        f"to the tracks on the bird's identifier:\n\n"
        f"```sql\nSELECT r.\"study-site\", count(*) AS fixes\n"
        f"FROM read_parquet('{PUB}/{DS}.parquet') e\n"
        f"JOIN read_parquet('{PUB}/{DS}/reference-data.parquet') r\n"
        f"  ON e.\"individual-local-identifier\" = r.\"animal-id\"\nGROUP BY 1;\n```\n\n"
        f"Column names are Movebank's own (see the Movebank Attribute Dictionary) and contain hyphens and "
        f"colons, so quote them in SQL as above.\n\n"
        f"Each GPS fix was assigned to the one H3 cell at resolution 10 that holds it (cells of about "
        f"15,000 m²), with parent cells at resolutions 9, 8 and 0. Fixes in the same cell are not merged, so "
        f"the hex has one row per fix and count(*) counts fixes:\n\n"
        f"```sql\nSELECT h8, count(*) AS fixes, count(DISTINCT \"individual-local-identifier\") AS birds\n"
        f"FROM read_parquet('s3://{BUCKET}/{DS}/hex/h0=*/data_0.parquet')\nGROUP BY h8;\n```\n\n"
        f"Downloaded from the Movebank Data Repository ({DOI}) on {accessed}. The repository publishes no "
        f"edition label; the package was released on 2013-07-03. Files as staged: Galapagos Albatrosses.csv, {ev['size']:,} bytes, sha256 "
        f"{ev['sha256']}; Galapagos Albatrosses-reference-data.csv, {rf['size']:,} bytes, sha256 {rf['sha256']}.\n\n"
        f"Licence: CC0 1.0 (public domain dedication). The repository asks users to cite the data package and "
        f"the paper it supports (Dodge et al. 2013, Movement Ecology 1:3, {PAPER}), and suggests contacting "
        f"the data owners before reusing the data."
    )

    dict_cols, seen = [], set()
    for c, t in cols + hcols + rcols:
        if c in seen:
            continue
        seen.add(c)
        e = {"name": c, "type": stac_type(t), "description": DESC[c]}
        if c == "eobs:status":
            e["values"] = status
        if c == "eobs:type-of-fix":
            e["values"] = tof
        dict_cols.append(e)
    gpq_cols = [{"name": c, "type": stac_type(t)} for c, t in cols]
    hex_cols = [{"name": c, "type": stac_type(t)} for c, t in hcols]
    ref_cols = [{"name": c, "type": stac_type(t)} for c, t in rcols]
    tile_cols = [{"name": c, "type": TILE_TYPE[stac_type(t)]} for c, t in cols if c not in ("geom", "bbox")]

    style = json.loads((W / "style.json").read_text())
    style["sources"]["data"]["url"] = f"pmtiles://../../{DS}.pmtiles"
    style_path = D / STYLE_REL
    style_path.write_text(json.dumps(style, indent=1, ensure_ascii=False) + "\n")
    shutil.copy(W / "thumbnail.png", D / "thumbnail.png")

    def sized(key):
        s = sums[key]
        return {"created": s["created"], "file:size": s["file:size"], "file:checksum": s["file:checksum"]}

    def local(p):
        return {"file:size": p.stat().st_size, "file:checksum": multihash(p)}

    pm_href = f"{PUB}/{DS}.pmtiles"
    collection = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json",
            "https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json",
            "https://stac-extensions.github.io/storage/v2.0.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": f"movebank/{DS}",
        "title": title,
        "description": description,
        "license": "CC0-1.0",
        "providers": [
            {"name": "Sebastian Cruz, Carolina B. Proaño, David J. Anderson, Kate Huyvaert, Martin Wikelski",
             "roles": ["producer", "licensor"], "url": DOI},
            # Upstream distributor, not a host: the files are served from NRP (PTL-PRV-002).
            {"name": "Movebank Data Repository", "url": MDR},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
        ],
        "keywords": ["Movebank", "animal movement", "animal tracking", "GPS telemetry", "seabirds",
                     "waved albatross", "Phoebastria irrorata", "Galápagos", "Eastern Tropical Pacific"],
        "extent": {
            "spatial": {"bbox": [[xmin, ymin, xmax, ymax]]},
            "temporal": {"interval": [[f"{str(t0)[:10]}T{str(t0)[11:19]}Z", f"{str(t1)[:10]}T{str(t1)[11:19]}Z"]]},
        },
        "created": prov["accessed"],
        "updated": max(sums[k]["created"] for k in sums),
        "sci:doi": "10.5441/001/1.3hp3s250",
        "sci:citation": (f"Cruz S, Proaño CB, Anderson DJ, Huyvaert K, Wikelski M (2013) Data from: The "
                         f"Environmental-Data Automated Track Annotation (Env-DATA) System: Linking animal tracks "
                         f"with environmental data. Movebank Data Repository. {DOI}. Accessed {accessed}."),
        "sci:publications": [{
            "doi": "10.1186/2051-3933-1-3",
            "citation": ("Dodge S, Bohrer G, Weinzierl R, Davidson SC, Kays R, Douglas D, Cruz S, Han J, "
                         "Brandes D, Wikelski M (2013) The Environmental-Data Automated Track Annotation "
                         "(Env-DATA) System: linking animal tracks with environmental data. Movement Ecology 1:3."),
        }],
        "table:columns": dict_cols,
        "partition:scheme": "hive",
        "partition:strategy": "h3",
        "partition:keys": [{"name": "h0", "type": "int64", "description": "H3 resolution-0 cell id"}],
        "partition:glob": f"s3://{BUCKET}/{DS}/hex/h0=*/data_0.parquet",
        "partition:file_count": len(hexfiles),
        "storage:schemes": {"nrp": {"type": "custom-s3", "platform": "https://s3-west.nrp-nautilus.io",
                                    "bucket": BUCKET}},
        "links": [
            {"rel": "self", "href": f"{PUB}/{DS}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": CC0, "type": "text/html", "title": "CC0 1.0 Universal"},
            {"rel": "about", "href": DOI, "type": "text/html", "title": "Movebank Data Repository package"},
            {"rel": "via", "href": DOI, "type": "text/html", "title": "Movebank Data Repository package"},
            {"rel": "source", "href": DOI, "type": "text/html", "title": "Movebank Data Repository package"},
            {"rel": "cite-as", "href": DOI, "type": "text/html"},
            {"rel": "related", "href": STUDY, "type": "text/html", "title": "Movebank study 2911040"},
            {"rel": "related", "href": PAPER, "type": "text/html", "title": "Dodge et al. 2013, Movement Ecology"},
            {"rel": "related", "href": DICTIONARY, "type": "text/html", "title": "Movebank Attribute Dictionary"},
            {"rel": "pmtiles", "href": pm_href, "type": "application/vnd.pmtiles",
             "title": "GPS fixes (map tiles)", "pmtiles:layers": [DS]},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            f"{DS}-parquet": {
                "href": f"{PUB}/{DS}.parquet", "type": "application/vnd.apache.parquet",
                "title": "GPS records (GeoParquet)",
                "description": f"One row per GPS record, {n:,} rows; the {nfail:,} failed fixes have an empty geometry.",
                "roles": ["data"], "table:columns": gpq_cols, **sized(f"{DS}.parquet"),
            },
            f"{DS}-pmtiles": {
                "href": pm_href, "type": "application/vnd.pmtiles",
                "title": "GPS fixes (map tiles)",
                "description": f"The {npt:,} GPS fixes with a location, as points in the layer '{DS}'.",
                "roles": ["data", "visual"], "vector:layers": [DS], "table:columns": tile_cols,
                **sized(f"{DS}.pmtiles"),
            },
            f"{DS}-hex": {
                "href": f"{PUB}/{DS}/hex/h0=*/data_0.parquet", "type": "application/vnd.apache.parquet",
                "title": "GPS fixes by H3 cell (resolution 10)",
                "description": (f"One row per GPS fix with a location ({nhex:,} rows in {nh10:,} cells at "
                                f"resolution 10), carrying all the record's attributes. Each fix lies in exactly "
                                f"one cell, so count(*) counts fixes and count(DISTINCT "
                                f"\"individual-local-identifier\") counts birds, at any resolution. Fixes are "
                                f"90 minutes apart, so a count of fixes measures time spent in a cell. The "
                                f"{nfail:,} failed fixes have no location, so they have no hex cell and are only in the GeoParquet."),
                "roles": ["data"], "h3:native_resolution": 10, "h3:parent_resolutions": [9, 8, 0],
                "storage:refs": ["nrp"], "table:columns": hex_cols,
                "created": max(sums[k]["created"] for k in hexfiles),
            },
            f"{DS}-reference-data": {
                "href": f"{PUB}/{DS}/reference-data.parquet", "type": "application/vnd.apache.parquet",
                "title": "Tagged birds (reference data)",
                "description": (f"One row per tagged bird ({nref} rows): colony, deployment date and position, "
                                f"nest stage, tag details and whether the track was used in the published "
                                f"analysis. Converted from the repository's reference-data CSV unchanged. Joins "
                                f"to the GPS records on animal-id = individual-local-identifier."),
                "roles": ["metadata"], "table:columns": ref_cols, **local(ref_path),
            },
            "style-individual": {
                "href": f"{PUB}/{DS}/{STYLE_REL}", "type": "application/vnd.mapbox.style+json",
                "title": "GPS fixes by bird",
                "description": "GPS fixes coloured by bird, so each bird's track reads as one colour.",
                "roles": ["style", "default"], **local(style_path),
            },
            "thumbnail": {
                "href": f"{PUB}/{DS}/thumbnail.png", "type": "image/png",
                "title": "Thumbnail",
                "description": "Preview of the GPS fixes, drawn with the default style.",
                "roles": ["thumbnail"], **local(D / "thumbnail.png"),
            },
        },
    }

    site_rows = "".join(f"| {s} | {c} |\n" for s, c in sites)
    readme = f"""# {title}

{description}

## Tagged birds

| Colony | Birds |
|---|---:|
{site_rows}
## MapLibre GL JS

The PMTiles layer (`source-layer`) is `{DS}`.

```js
import {{ Protocol }} from 'pmtiles';
maplibregl.addProtocol('pmtiles', new Protocol().tile);
map.addSource('albatrosses', {{ type: 'vector', url: 'pmtiles://{pm_href}' }});
map.addLayer({{
  id: 'albatross-fixes', type: 'circle', source: 'albatrosses', 'source-layer': '{DS}',
  paint: {{ 'circle-radius': 2, 'circle-color': '#1565c0' }}
}});
```

## DuckDB

```sql
-- fixes and date range per bird
SELECT "individual-local-identifier" AS bird, count(*) AS fixes,
       min("timestamp") AS first_fix, max("timestamp") AS last_fix
FROM read_parquet('{PUB}/{DS}.parquet')
WHERE geom IS NOT NULL
GROUP BY 1 ORDER BY fixes DESC;

-- fixes per resolution-8 cell, to join with other H3 layers on h8 and h0
SELECT h8, h0, count(*) AS fixes
FROM read_parquet('s3://{BUCKET}/{DS}/hex/h0=*/data_0.parquet')
GROUP BY h8, h0;
```

## Source

Movebank Data Repository, {DOI} (CC0 1.0). Movebank study 2911040: {STUDY}.
Paper: Dodge et al. 2013, Movement Ecology 1:3, {PAPER}.
"""

    node = {
        "type": "Catalog",
        "stac_version": "1.1.0",
        "id": "movebank",
        "title": "Movebank animal tracking",
        "description": ("Animal tracking studies from Movebank (movebank.org), the global database of animal "
                        "movement data, taken from the curated, openly licensed Movebank Data Repository. Each "
                        "collection is one study: the tracking records as published, with their reference data."),
        "links": [
            {"rel": "self", "href": f"{PUB}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": ROOT, "type": "application/json"},
            {"rel": "child", "href": f"./{DS}/collection.json", "type": "application/json", "title": title},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
    }
    node_readme = f"""# Movebank animal tracking

{node['description']}

| Collection | Description |
|---|---|
| [{title}](./{DS}/collection.json) | {n:,} GPS records of {nbird} waved albatrosses, as GeoParquet, PMTiles and H3 hex, with reference data |
"""
    href = f"{PUB}/catalog.json"
    if not any(l.get("href") == href for l in root["links"]):
        root["links"].append({"rel": "child", "id": "movebank", "href": href, "type": "application/json",
                              "title": node["title"]})

    (D / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (D / "README.md").write_text(readme)
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    (O / "README.md").write_text(node_readme)
    (O / "root.json").write_text(json.dumps(root, indent=1, ensure_ascii=False) + "\n")
    print(json.dumps({"records": n, "fixes": npt, "failed": nfail, "birds": nbird, "hex_rows": nhex,
                      "h10_cells": nh10, "hex_files": len(hexfiles), "sites": dict(sites),
                      "time": [str(t0), str(t1)]}, indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
