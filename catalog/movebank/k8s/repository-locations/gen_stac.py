#!/usr/bin/env python3
"""STAC for the Movebank Data Repository combined tables (#1223): the movebank/repository-locations
collection (point GeoParquet, its H3 hex, the per-animal track lines as GeoParquet and PMTiles), its
packages table, and the public-movebank bucket node with one child link added.

Usage: gen_stac.py WORK OUT

WORK holds what the publish job prepared:
  manifest.json                              the repository snapshot staged by mdr-1223/stage.yaml
  repository-locations.checksums.json        written by the repository-locations checksums step
  repository-tracks.checksums.json           written by the repository-tracks checksums step
  style.json, thumbnail.png                  drawn by cng-datasets style / vector-thumbnail
  catalog.json, README.md                    the live bucket node and its README
The published data is read in place over S3 (DuckDB; the job sets the internal endpoint).
OUT receives catalog.json, README.md and repository-locations/{collection.json, README.md,
packages.parquet, styles/..., thumbnail.png}. Every count, range and extent is measured here.
"""
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import sys
from pathlib import Path

import duckdb

BUCKET = "public-movebank"
DS = "repository-locations"
TR = "repository-tracks"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
S3 = os.environ.get("MDR_DATA", f"s3://{BUCKET}")  # where the data is read; a local copy for testing
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
MDR = "https://www.movebank.org/cms/movebank-content/data-repository"
MDR_SEARCH = "https://datarepository.movebank.org/"
DICTIONARY = "https://www.movebank.org/cms/movebank-content/movebank-attribute-dictionary"
STYLE_REL = f"styles/{TR}-sensor.json"
LICENCES = {
    "CC0-1.0": ("CC0 1.0 Universal", "https://creativecommons.org/publicdomain/zero/1.0/"),
    "CC-BY-4.0": ("Creative Commons Attribution 4.0 International", "https://creativecommons.org/licenses/by/4.0/"),
    "CC-BY-NC-4.0": ("Creative Commons Attribution-NonCommercial 4.0 International",
                     "https://creativecommons.org/licenses/by-nc/4.0/"),
}
RIGHTS = {v[0]: k for k, v in LICENCES.items()}  # dc.rights as the repository writes it -> SPDX
RIGHTS["Attribution 4.0 International"] = "CC-BY-4.0"
RIGHTS["Attribution-NonCommercial 4.0 International"] = "CC-BY-NC-4.0"

DESC = {
    "_cng_fid": "Feature id assigned at conversion: one per location in the location table and its hex, one per animal in the track table and its map tiles. The two tables number their features separately.",
    "package": "Movebank Data Repository package the record comes from, by its handle (for example move.258). The key to the packages table and, with individual_local_identifier, to an animal.",
    "package_doi": ("DOI of the data package, the citation for the data, as the repository writes it: most as "
                    "doi:10.5441/001/1.034jj41h, some as https://doi.org/10.5441/001/1.664. Remove either prefix before comparing DOIs."),
    "package_title": "Title of the data package.",
    "license": "Licence of the data package, as an SPDX id. Values: CC0-1.0=public domain dedication, CC-BY-4.0=attribution required, CC-BY-NC-4.0=attribution required and no commercial use.",
    "study_id": "Movebank study id. Empty where the package names no Movebank study; a package can hold several studies.",
    "study_name": "Name of the Movebank study, or the package title where the package names no study.",
    "individual_local_identifier": "Identifier of the animal, as given by the study owners. Unique only within a package: identify an animal by package and individual_local_identifier together.",
    "tag_local_identifier": "Identifier of the tag, as given by the study owners.",
    "individual_taxon_canonical_name": "Scientific name of the animal, as the study owners give it.",
    "sensor_type": ("Sensor that recorded the location, in Movebank's terms. Values: gps=GPS, "
                    "argos-doppler-shift=Argos satellite, solar-geolocator=light-level geolocator, "
                    "radio-transmitter=radio telemetry, atlas-geolocation=ATLAS terrestrial tracking network, "
                    "sigfox-geolocation=Sigfox network, acoustic-telemetry=acoustic receivers, "
                    "natural-mark=resighting of natural markings, bird-ring=resighting of a ring, gnss=satellite "
                    "navigation other than GPS, other=other sensor, atles-geolocation=atlas-geolocation as "
                    "misspelled in one record, atLas-geolocation=atlas-geolocation as misspelled in one record. "
                    "Empty where the study does not say."),
    "sensor_types": "Sensors that recorded the animal's locations, comma-separated, in Movebank's terms (see sensor_type in the location table).",
    "timestamp": "Date and time of the location, in UTC, as the study owners give it. Empty for about 1 million records; a handful lie in the future and are errors in the source.",
    "location_long": "Longitude in decimal degrees (WGS84).",
    "location_lat": "Latitude in decimal degrees (WGS84).",
    "visible": "Whether Movebank shows the record on its maps: false marks a record the study owners or Movebank's filters flagged as an outlier. Empty where the study does not mark outliers.",
    "event_id": "Movebank's identifier for the record. Empty where the package file has none.",
    "source_file": "Name of the package file the record was read from.",
    "geom": "Geometry: the location as a point in the location table; the animal's track as lines in the track table (longitude and latitude, OGC:CRS84).",
    "bbox": "Bounding box of the geometry, for row-group filtering.",
    "h10": "H3 cell id at resolution 10, the cell holding the location.",
    "h9": "H3 cell id at resolution 9.",
    "h8": "H3 cell id at resolution 8.",
    "h0": "H3 cell id at resolution 0, the partition key for hive-partitioned reads.",
    "n_locations": "Number of the animal's locations drawn in its track.",
    "first_timestamp": "Time of the animal's first location with a timestamp, in UTC.",
    "last_timestamp": "Time of the animal's last location with a timestamp, in UTC.",
    "n_pieces": "Number of separate lines in the animal's track: a track is broken where fixes are more than 30 days apart or cross the antimeridian.",
    # packages table
    "citation": "How the repository asks the package to be cited.",
    "rights": "Licence as the repository states it.",
    "rights_uri": "Link to the licence the repository states.",
    "repository_study_id": "Movebank study id as the repository records it: a number, 'multiple', or empty.",
    "issued": "Date the repository published the package.",
    "taxa": "Taxa the repository lists for the package.",
    "sensors": "Sensors the repository lists for the package.",
    "stated_locations": "Number of location records the repository states for the package.",
    "stated_animals": "Number of animals the repository states for the package.",
    "locations_in_table": "Number of the package's records in the location table. Zero for packages with no location records.",
    "animals_in_table": "Number of the package's animals in the location table.",
    "tracks_in_table": "Number of the package's animals with a track in the track table.",
    "files": "The package's files as downloaded: name, size in bytes, MD5 checksum and download link.",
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
    if t.endswith("[]"):
        return "array"
    return STAC_TYPE[t]


def multihash(path):
    return "1220" + hashlib.sha256(Path(path).read_bytes()).hexdigest()


def strip_html(s):
    return re.sub(r"<[^>]+>", "", s or "").strip()


def count(v):
    """A count as the repository's landing page states it ("10,623"), or None when it states none."""
    return int(str(v).replace(",", "")) if v else None


def main(work, out):
    W, O = Path(work), Path(out)
    D = O / DS
    (D / "styles").mkdir(parents=True, exist_ok=True)
    man = json.loads((W / "manifest.json").read_text())
    accessed = man["accessed"]
    sums = json.loads((W / f"{DS}.checksums.json").read_text())["files"]
    sums.update(json.loads((W / f"{TR}.checksums.json").read_text())["files"])

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs; SET threads=4;")
    con.sql(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY_LIMIT', '6GB')}'")
    if "AWS_ACCESS_KEY_ID" in os.environ:
        con.sql(f"""CREATE SECRET nrp (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', ENDPOINT 'rook-ceph-rgw-nautiluss3.rook',
            USE_SSL false, URL_STYLE 'path')""")
    elif "S3_PUBLIC_ENDPOINT" in os.environ:  # off NRP (cirrus): the bucket is public, read it anonymously
        con.sql(f"""CREATE SECRET nrp (TYPE s3, KEY_ID '', SECRET '', ENDPOINT '{os.environ["S3_PUBLIC_ENDPOINT"]}',
            USE_SSL true, URL_STYLE 'path')""")
    q = lambda s: con.sql(s).fetchall()

    pts = f"read_parquet('{S3}/{DS}.parquet')"
    hexg = f"{S3}/{DS}/hex/h0=*/data_0.parquet"
    trk = f"read_parquet('{S3}/{TR}.parquet')"

    # ---- measurements -------------------------------------------------------------------
    cut = accessed.replace("T", " ").rstrip("Z")
    (n, npk, nanimal, ntaxa, t0, tmax, tlast, nfuture, nnots, ninvis, nvisnull, nnostudy,
     xmin, ymin, xmax, ymax) = q(f"""
        SELECT count(*), count(DISTINCT package), count(DISTINCT (package, individual_local_identifier)),
               count(DISTINCT individual_taxon_canonical_name), min(timestamp), max(timestamp),
               max(timestamp) FILTER (WHERE timestamp <= TIMESTAMP '{cut}'),
               count(*) FILTER (WHERE timestamp > TIMESTAMP '{cut}'),
               count(*) FILTER (WHERE timestamp IS NULL), count(*) FILTER (WHERE visible = false),
               count(*) FILTER (WHERE visible IS NULL), count(*) FILTER (WHERE study_id IS NULL),
               min(location_long), min(location_lat), max(location_long), max(location_lat)
        FROM {pts}""")[0]
    lic_rows = q(f"SELECT license, count(*), count(DISTINCT package) FROM {pts} GROUP BY 1 ORDER BY 2 DESC")
    assert {l for l, _, _ in lic_rows} <= set(LICENCES), lic_rows
    sensors = q(f"SELECT sensor_type, count(*), count(DISTINCT package) FROM {pts} GROUP BY 1 ORDER BY 2 DESC")
    sensor_values = sorted(s for s, _, _ in sensors if s is not None)
    assert all(f"{v}=" in DESC["sensor_type"] for v in sensor_values), sensor_values
    biggest = q(f"""SELECT package, any_value(study_name), count(*) FROM {pts}
                    GROUP BY 1 ORDER BY 3 DESC LIMIT 1""")[0]
    per_pkg = {r[0]: r[1:] for r in q(f"""
        SELECT package, count(*), count(DISTINCT individual_local_identifier) FROM {pts} GROUP BY 1""")}

    nhex = q(f"SELECT count(*) FROM read_parquet('{hexg}')")[0][0]
    assert nhex == n, (nhex, n)

    (ntr, ntrpk, npieces, ntrloc, tx0, ty0, tx1, ty1, nbadgeom) = q(f"""
        SELECT count(*), count(DISTINCT package), sum(n_pieces), sum(n_locations),
               min(ST_XMin(geom)), min(ST_YMin(geom)), max(ST_XMax(geom)), max(ST_YMax(geom)),
               count(*) FILTER (WHERE ST_GeometryType(geom)::VARCHAR <> 'MULTILINESTRING')
        FROM {trk}""")[0]
    assert nbadgeom == 0, nbadgeom
    trk_pkg = dict(q(f"SELECT package, count(*) FROM {trk} GROUP BY 1"))

    pcols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {pts})")
    hcols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{hexg}', hive_partitioning=false))")
    tcols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {trk})")

    # ---- packages table (also the provenance record: every file with its size and MD5) --------
    rows = []
    for p in man["packages"]:
        key = p["handle"].split("/")[-1]
        locs, animals = per_pkg.get(key, (0, 0))
        rows.append({
            "package": key, "package_doi": p["doi"],
            "package_title": p["title"], "citation": strip_html(p["citation"]),
            "license": RIGHTS.get(p["rights"]), "rights": p["rights"] or None,
            "rights_uri": p["rights_uri"] or None, "repository_study_id": p["study_id"] or None,
            "issued": p["issued"] or None, "taxa": p["taxa"], "sensors": p["sensors"],
            "stated_locations": count(p["locations"]),
            "stated_animals": count(p["animals"]),
            "locations_in_table": locs, "animals_in_table": animals, "tracks_in_table": trk_pkg.get(key, 0),
            "files": [{"name": f["name"], "size": f["size"], "md5": f["md5"], "url": f["url"]} for f in p["files"]],
        })
    assert sum(r["locations_in_table"] for r in rows) == n, "a package in the table is not in the manifest"
    (W / "packages.json").write_text(json.dumps(rows, ensure_ascii=False))
    pk_path = D / "packages.parquet"
    con.sql(f"""COPY (SELECT package, package_doi, package_title, citation, license, rights, rights_uri,
                       repository_study_id, issued::DATE AS issued, taxa, sensors, stated_locations,
                       stated_animals, locations_in_table, animals_in_table, tracks_in_table, files
                FROM read_json('{W / "packages.json"}', columns={{package: 'VARCHAR', package_doi: 'VARCHAR',
                  package_title: 'VARCHAR', citation: 'VARCHAR', license: 'VARCHAR', rights: 'VARCHAR',
                  rights_uri: 'VARCHAR', repository_study_id: 'VARCHAR', issued: 'VARCHAR', taxa: 'VARCHAR[]',
                  sensors: 'VARCHAR[]', stated_locations: 'BIGINT', stated_animals: 'BIGINT',
                  locations_in_table: 'BIGINT', animals_in_table: 'BIGINT', tracks_in_table: 'BIGINT',
                  files: 'STRUCT(name VARCHAR, size BIGINT, md5 VARCHAR, url VARCHAR)[]'}})
                ORDER BY package) TO '{pk_path}' (FORMAT parquet, COMPRESSION zstd)""")
    kcols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{pk_path}'))")
    npkg_all = len(rows)
    empty = [r for r in rows if r["locations_in_table"] == 0]
    nfiles = sum(len(r["files"]) for r in rows)
    nbytes = sum(f["size"] for r in rows for f in r["files"])
    unlicensed = [r["package"] for r in rows if r["license"] is None]
    assert all(r["locations_in_table"] == 0 for r in rows if r["license"] is None), "unlicensed package has rows"

    unknown = {c for c, _ in pcols + hcols + tcols + kcols} - DESC.keys()
    assert not unknown, f"undocumented columns: {unknown}"

    # ---- prose ----------------------------------------------------------------------------
    acc_d = accessed[:10]
    d0, d1 = str(t0)[:10], str(tlast)[:10]
    lic_txt = "; ".join(f"{LICENCES[l][0]} ({l}), {k} packages and {c:,} records" for l, c, k in lic_rows)
    big_share = 100 * biggest[2] / n
    title = "Movebank Data Repository animal tracking locations"
    description = (
        f"Every location record in the Movebank Data Repository, the curated, openly licensed studies "
        f"published from Movebank, in one table: {n:,} locations of {nanimal:,} animals of {ntaxa} taxa, "
        f"from {npk} data packages, recorded between {d0} and {d1}. Most are GPS fixes; others come from "
        f"Argos satellites, light-level geolocators, radio telemetry and other sensors (sensor_type). One "
        f"package, {biggest[1]} ({biggest[0]}), holds {biggest[2]:,} records, {big_share:.0f}% of the table.\n\n"
        f"The table keeps the columns common to every study: the package and study, the animal, its taxon, "
        f"the tag, the sensor, the time and the position. Each package's other columns (sensor readings and "
        f"tag diagnostics) and its reference data are in the package files at its DOI. An animal is "
        f"identified by package and individual_local_identifier together, since identifiers repeat across "
        f"studies:\n\n"
        f"```sql\nSELECT package, individual_local_identifier, any_value(individual_taxon_canonical_name) AS taxon,\n"
        f"       count(*) AS locations\nFROM read_parquet('{PUB}/{DS}.parquet')\nGROUP BY 1, 2 ORDER BY locations DESC;\n```\n\n"
        f"Values are as the study owners published them. Records Movebank marks as outliers are kept "
        f"({ninvis:,} have visible = false); leave them out with WHERE visible IS NOT false. {nnots:,} records "
        f"have no timestamp, and {nfuture} carry a timestamp after the download date, which are errors in "
        f"the source. Records with a longitude or latitude outside the valid range could not be placed and "
        f"are left out.\n\n"
        f"Each animal's track is also published as lines, for maps: one feature per animal ({ntr:,} animals "
        f"from {ntrpk} packages), its locations joined in time order. A track is broken where fixes are more "
        f"than 30 days apart or cross the antimeridian. Records marked visible = false and records without a "
        f"timestamp are left out of the lines, as are runs of fixes that never move; an animal with no other "
        f"fixes has no line, though its records stay in the location table.\n\n"
        f"Each location was assigned to the one H3 cell at resolution 10 that holds it (cells of about "
        f"15,000 m²), with parent cells at resolutions 9, 8 and 0. Locations in the same cell are not merged, "
        f"so the hex has one row per location and count(*) counts locations:\n\n"
        f"```sql\nSELECT h8, count(*) AS locations,\n       count(DISTINCT (package, individual_local_identifier)) AS animals\n"
        f"FROM read_parquet('s3://{BUCKET}/{DS}/hex/h0=*/data_0.parquet')\nGROUP BY h8;\n```\n\n"
        f"Licences differ by package and travel with every record in the license column: {lic_txt}. Leave "
        f"out the non-commercial packages with WHERE license <> 'CC-BY-NC-4.0'. Each package asks to be "
        f"cited by its DOI; the packages table gives the citation for each.\n\n"
        f"Downloaded from the Movebank Data Repository on {acc_d}: all {npkg_all} packages it listed, "
        f"{nfiles:,} files and {nbytes:,} bytes. The repository publishes no edition label. The packages table "
        f"(packages.parquet) records every package with its licence, citation and counts, and every file with "
        f"its size, MD5 checksum and download link. {len(empty)} packages hold no location records (they "
        f"carry other sensor data, or software) and are listed there with zero rows in the table."
    )
    if unlicensed:
        description += (f" {len(unlicensed)} package states no data licence ({', '.join(unlicensed)}); it holds "
                        f"no location records, so none of its data is in these tables.")

    # ---- columns --------------------------------------------------------------------------
    dict_cols, seen = [], set()
    for c, t in pcols + hcols + tcols + kcols:
        if c in seen:
            continue
        seen.add(c)
        e = {"name": c, "type": stac_type(t), "description": DESC[c]}
        if c == "license":
            e["values"] = sorted(LICENCES)
        if c == "sensor_type":
            e["values"] = sensor_values
        dict_cols.append(e)
    cl = lambda cs: [{"name": c, "type": stac_type(t)} for c, t in cs]
    tile_cols = [{"name": c, "type": TILE_TYPE[stac_type(t)]} for c, t in tcols if c not in ("geom", "bbox")]

    # ---- style and thumbnail ------------------------------------------------------------------
    style = json.loads((W / "style.json").read_text())
    style["sources"]["data"]["url"] = f"pmtiles://../../{TR}.pmtiles"
    style_path = D / STYLE_REL
    style_path.write_text(json.dumps(style, indent=1, ensure_ascii=False) + "\n")
    shutil.copy(W / "thumbnail.png", D / "thumbnail.png")

    def sized(key):
        s = sums[key]
        return {"created": s["created"], "file:size": s["file:size"], "file:checksum": s["file:checksum"]}

    def local(p):
        return {"file:size": p.stat().st_size, "file:checksum": multihash(p)}

    hexfiles = sorted(k for k in sums if k.startswith(f"{DS}/hex/"))
    pm_href = f"{PUB}/{TR}.pmtiles"
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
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
        "license": "various",
        "providers": [
            {"name": "Movebank Data Repository study owners (each package names its authors)",
             "roles": ["producer", "licensor"], "url": MDR},
            # Upstream distributor, not a host: the files are served from NRP (PTL-PRV-002).
            {"name": "Movebank Data Repository", "url": MDR},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
        ],
        "keywords": ["Movebank", "animal movement", "animal tracking", "GPS telemetry", "Argos",
                     "geolocators", "biologging", "migration"],
        "extent": {
            "spatial": {"bbox": [[xmin, ymin, xmax, ymax]]},
            "temporal": {"interval": [[f"{str(t0)[:10]}T{str(t0)[11:19]}Z",
                                       f"{str(tlast)[:10]}T{str(tlast)[11:19]}Z"]]},
        },
        "created": accessed,
        "updated": max(s["created"] for s in sums.values()),
        "sci:citation": (f"Movebank Data Repository ({MDR}), all data packages, accessed {acc_d}. Cite each "
                         f"package used by its DOI; see packages.parquet for the citations."),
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
            *[{"rel": "license", "href": LICENCES[l][1], "type": "text/html", "title": f"{LICENCES[l][0]} ({l})"}
              for l, _, _ in lic_rows],
            {"rel": "about", "href": MDR, "type": "text/html", "title": "Movebank Data Repository"},
            {"rel": "via", "href": MDR, "type": "text/html", "title": "Movebank Data Repository"},
            {"rel": "source", "href": MDR_SEARCH, "type": "text/html", "title": "Movebank Data Repository packages"},
            {"rel": "related", "href": DICTIONARY, "type": "text/html", "title": "Movebank Attribute Dictionary"},
            {"rel": "pmtiles", "href": pm_href, "type": "application/vnd.pmtiles",
             "title": "Animal tracks (map tiles)", "pmtiles:layers": [TR]},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            f"{DS}-parquet": {
                "href": f"{PUB}/{DS}.parquet", "type": "application/vnd.apache.parquet",
                "title": "Location records (GeoParquet)",
                "description": f"One row per location record, {n:,} rows, with a point geometry.",
                "roles": ["data"], "table:columns": cl(pcols), **sized(f"{DS}.parquet"),
            },
            f"{DS}-hex": {
                "href": f"{PUB}/{DS}/hex/h0=*/data_0.parquet", "type": "application/vnd.apache.parquet",
                "title": "Location records by H3 cell (resolution 10)",
                "description": (f"One row per location record ({nhex:,} rows), with all its attributes and the "
                                f"H3 cells that hold it at resolutions 10, 9, 8 and 0. Each location lies in "
                                f"exactly one cell, so count(*) counts locations and count(DISTINCT (package, "
                                f"individual_local_identifier)) counts animals, at any resolution."),
                "roles": ["data"], "h3:native_resolution": 10, "h3:parent_resolutions": [9, 8, 0],
                "storage:refs": ["nrp"], "table:columns": cl(hcols),
                "created": max(sums[k]["created"] for k in hexfiles),
            },
            f"{TR}-parquet": {
                "href": f"{PUB}/{TR}.parquet", "type": "application/vnd.apache.parquet",
                "title": "Animal tracks (GeoParquet)",
                "description": (f"One row per animal with a track ({ntr:,} rows): its locations joined as "
                                f"lines in time order ({npieces:,} lines, {ntrloc:,} locations in all), with the "
                                f"package, study, taxon, sensors and time span."),
                "roles": ["data"], "table:columns": cl(tcols), **sized(f"{TR}.parquet"),
            },
            f"{TR}-pmtiles": {
                "href": pm_href, "type": "application/vnd.pmtiles",
                "title": "Animal tracks (map tiles)",
                "description": f"The {ntr:,} animal tracks as lines in the layer '{TR}', to zoom level 11.",
                "roles": ["data", "visual"], "vector:layers": [TR], "table:columns": tile_cols,
                **sized(f"{TR}.pmtiles"),
            },
            f"{DS}-packages": {
                "href": f"{PUB}/{DS}/packages.parquet", "type": "application/vnd.apache.parquet",
                "title": "Data packages",
                "description": (f"One row per data package the repository listed on {acc_d} ({npkg_all} rows): "
                                f"DOI, title, citation, licence, the counts the repository states, the counts in "
                                f"these tables, and every file with its size, MD5 checksum and download link. "
                                f"Joins to the other tables on package."),
                "roles": ["metadata"], "table:columns": cl(kcols), "created": now, **local(pk_path),
            },
            "style-sensor": {
                "href": f"{PUB}/{DS}/{STYLE_REL}", "type": "application/vnd.mapbox.style+json",
                "title": "Animal tracks by sensor",
                "description": ("Tracks coloured by the sensor that recorded them. GPS tracks follow the animal "
                                "closely; Argos and light-level geolocator tracks join fixes that can be tens to "
                                "hundreds of kilometres off."),
                "roles": ["style", "default"], **local(style_path),
            },
            "thumbnail": {
                "href": f"{PUB}/{DS}/thumbnail.png", "type": "image/png", "title": "Thumbnail",
                "description": "Preview of the animal tracks, drawn with the default style.",
                "roles": ["thumbnail"], **local(D / "thumbnail.png"),
            },
        },
    }

    lic_table = "".join(f"| {LICENCES[l][0]} | `{l}` | {k} | {c:,} |\n" for l, c, k in lic_rows)
    sensor_table = "".join(f"| {s or '(not given)'} | {c:,} | {k} |\n" for s, c, k in sensors)
    readme = f"""# {title}

{description}

## Licences

| Licence | `license` | Packages | Records |
|---|---|---:|---:|
{lic_table}
## Sensors

| `sensor_type` | Records | Packages |
|---|---:|---:|
{sensor_table}
## MapLibre GL JS

The track layer (`source-layer`) is `{TR}`.

```js
import {{ Protocol }} from 'pmtiles';
maplibregl.addProtocol('pmtiles', new Protocol().tile);
map.addSource('movebank-tracks', {{ type: 'vector', url: 'pmtiles://{pm_href}' }});
map.addLayer({{
  id: 'movebank-tracks', type: 'line', source: 'movebank-tracks', 'source-layer': '{TR}',
  paint: {{ 'line-color': '#1565c0', 'line-width': 1 }}
}});
```

## DuckDB

```sql
-- locations and animals per taxon
SELECT individual_taxon_canonical_name AS taxon, count(*) AS locations,
       count(DISTINCT (package, individual_local_identifier)) AS animals
FROM read_parquet('{PUB}/{DS}.parquet')
GROUP BY 1 ORDER BY locations DESC;

-- one animal's track, with its package citation
SELECT t.individual_local_identifier, t.first_timestamp, t.last_timestamp, p.citation
FROM read_parquet('{PUB}/{TR}.parquet') t
JOIN read_parquet('{PUB}/{DS}/packages.parquet') p USING (package)
WHERE t.package = 'move.258' LIMIT 5;

-- locations per resolution-8 cell, to join with other H3 layers on h8 and h0
SELECT h8, h0, count(*) AS locations
FROM read_parquet('s3://{BUCKET}/{DS}/hex/h0=*/data_0.parquet')
WHERE visible IS NOT false
GROUP BY h8, h0;
```

## Source

Movebank Data Repository, {MDR}. Movebank Attribute Dictionary: {DICTIONARY}.
"""

    # ---- bucket node -------------------------------------------------------------------------
    node = json.loads((W / "catalog.json").read_text())
    node["description"] = (
        "Animal tracking studies from Movebank (movebank.org), the global database of animal movement data, "
        "taken from the curated, openly licensed Movebank Data Repository: every study's location records in "
        "one table, with their tracks as lines, and single studies as published.")
    href = f"./{DS}/collection.json"
    if not any(l.get("href") == href for l in node["links"]):
        i = max(k for k, l in enumerate(node["links"]) if l["rel"] == "child") + 1
        node["links"].insert(i, {"rel": "child", "href": href, "type": "application/json", "title": title})
    row = (f"| [{title}](./{DS}/collection.json) | {n:,} location records of {nanimal:,} animals from "
           f"{npk} packages, as GeoParquet and H3 hex, with tracks as GeoParquet and PMTiles |\n")
    old = (W / "README.md").read_text()
    lines = old.splitlines(keepends=True)
    lines = [l for l in lines if f"./{DS}/collection.json" not in l]
    text = "".join(lines)
    text = re.sub(r"\A# .*?\n\n.*?\n\n", f"# Movebank animal tracking\n\n{node['description']}\n\n", text, count=1, flags=re.S)
    node_readme = text.rstrip("\n") + "\n" + row

    (D / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (D / "README.md").write_text(readme)
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    (O / "README.md").write_text(node_readme)
    print(json.dumps({"records": n, "packages": npk, "animals": nanimal, "taxa": ntaxa, "hex_rows": nhex,
                      "tracks": ntr, "pieces": npieces, "track_locations": ntrloc, "hex_files": len(hexfiles),
                      "packages_listed": npkg_all, "packages_empty": len(empty), "unlicensed": unlicensed,
                      "future": nfuture, "no_timestamp": nnots, "invisible": ninvis, "time": [str(t0), str(tmax), str(tlast)],
                      "track_bbox": [tx0, ty0, tx1, ty1]}, indent=1, default=str))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
