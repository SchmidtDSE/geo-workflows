#!/usr/bin/env python3
"""Merge the staged Movebank Data Repository location rows into one table (#1223).

Usage: merge.py MANIFEST.json OUT.parquet

Reads every s3://public-movebank/raw/mdr/<key>/parts/*.parquet written by stage_extract.py over the
internal endpoint, adds each package's DOI, title, citation and licence from the manifest, and
writes one GeoParquet, grouped by package in file order, with a point geometry (geom) beside the
longitude and latitude columns.
cng-datasets then builds the GeoParquet and hex from it.

Rows whose coordinates are outside -180..180 / -90..90 cannot be placed and are left out; their
count is printed. Everything else is kept, including rows Movebank marks visible = false.
"""
import json
import os
import sys

import duckdb

LICENCE = {  # dc.rights as the repository writes it -> SPDX
    "CC0 1.0 Universal": "CC0-1.0",
    "Attribution 4.0 International": "CC-BY-4.0",
    "Attribution-NonCommercial 4.0 International": "CC-BY-NC-4.0",
}


def main(manifest, out):
    m = json.load(open(manifest))
    pk = []
    for p in m["packages"]:
        key = p["handle"].split("/")[-1]
        pk.append({"package": key, "package_doi": p["doi"], "package_title": p["title"],
                   "license": LICENCE.get(p["rights"]), "rights": p["rights"],
                   "citation": p["citation"], "package_study_id": p["study_id"]})
    unknown = sorted({p["rights"] for p in pk if p["license"] is None})
    print("licence not mapped:", unknown, [p["package"] for p in pk if p["license"] is None])

    con = duckdb.connect()
    con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY_LIMIT', '12GB')}'")
    con.execute(f"SET temp_directory='{os.environ.get('DUCKDB_TEMP', '/tmp/duck')}'")
    # No global sort: sorting ~490 million rows with their geometry outgrew a 16 GiB pod. Rows
    # keep the order of the part files (grouped by package, then in each file's own order).
    con.execute("SET preserve_insertion_order=true")
    con.execute("INSTALL spatial; LOAD spatial")
    if "AWS_ACCESS_KEY_ID" in os.environ:
        con.execute(f"""CREATE SECRET nrp (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', ENDPOINT 'rook-ceph-rgw-nautiluss3.rook',
            USE_SSL false, URL_STYLE 'path')""")
    json.dump(pk, open("/tmp/packages.json", "w"))
    con.execute("CREATE TABLE packages AS SELECT * FROM read_json('/tmp/packages.json')")

    glob = os.environ.get("MDR_PARTS", "s3://public-movebank/raw/mdr/*/parts/*.parquet")
    src = f"read_parquet('{glob}', filename=true, union_by_name=true)"
    con.execute(f"CREATE VIEW parts AS SELECT *, regexp_extract(filename, 'raw/mdr/([^/]+)/parts/', 1) AS package FROM {src}")
    n_all, n_bad = con.execute("""SELECT count(*), count(*) FILTER (WHERE abs(location_long) > 180
        OR abs(location_lat) > 90) FROM parts""").fetchone()
    print(f"rows {n_all:,}; outside the coordinate range, left out: {n_bad:,}")

    con.execute(f"""COPY (
        SELECT r.package, k.package_doi, k.package_title, k.license, r.study_id,
               coalesce(r.study_name, k.package_title) AS study_name,
               r.individual_local_identifier, r.tag_local_identifier, r.individual_taxon_canonical_name,
               nullif(trim(r.sensor_type, '"'), '') AS sensor_type,
               r.timestamp, r.location_long, r.location_lat, r.visible, r.event_id, r.source_file,
               ST_Point(r.location_long, r.location_lat) AS geom
        FROM parts r JOIN packages k USING (package)
        WHERE abs(r.location_long) <= 180 AND abs(r.location_lat) <= 90
    ) TO '{out}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")

    s = con.execute(f"""SELECT count(*), count(DISTINCT package), count(DISTINCT (package, individual_local_identifier)),
        count(DISTINCT individual_taxon_canonical_name), min(timestamp), max(timestamp) FROM '{out}'""").fetchone()
    print(f"written {s[0]:,} rows, {s[1]} packages, {s[2]:,} animals, {s[3]} taxa, {s[4]} to {s[5]}")
    assert s[0] == n_all - n_bad, (s[0], n_all, n_bad)
    for row in con.execute(f"SELECT license, count(*), count(DISTINCT package) FROM '{out}' GROUP BY 1 ORDER BY 2 DESC").fetchall():
        print("  licence", row)
    for row in con.execute(f"SELECT sensor_type, count(*) FROM '{out}' GROUP BY 1 ORDER BY 2 DESC").fetchall():
        print("  sensor", row)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
