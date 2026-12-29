#!/usr/bin/env python3
"""Merge the Movebank Data Repository location rows into one table (#1223).

Usage: merge.py MANIFEST.json OUT.parquet

Reads every package's published location table, s3://public-movebank/repository-packages/<key>/
locations.parquet (written by repository-packages/package_tables.py), over the internal endpoint,
keeps the columns common to every study under the combined table's names, parsed as staging parsed
them (timestamp, visible and event-id with TRY_CAST, identifiers as text), adds each package's DOI, title, citation and licence from the manifest, and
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
    if os.environ.get("DUCKDB_THREADS"):  # DuckDB sizes itself to the node's cores, not the pod's
        con.execute(f"SET threads={int(os.environ['DUCKDB_THREADS'])}")
    # No global sort: sorting ~490 million rows with their geometry outgrew a 16 GiB pod. Rows
    # keep the order of the part files (grouped by package, then in each file's own order).
    con.execute("SET preserve_insertion_order=true")
    con.execute("INSTALL spatial; LOAD spatial")
    if os.environ.get("MDR_S3_PUBLIC"):  # off NRP (cirrus): read the public bucket anonymously over HTTPS
        con.execute(f"""CREATE SECRET nrp_public (TYPE s3, PROVIDER config, ENDPOINT '{os.environ["MDR_S3_PUBLIC"]}',
            USE_SSL true, URL_STYLE 'path', SCOPE 's3://public-movebank')""")
    elif "AWS_ACCESS_KEY_ID" in os.environ:
        con.execute(f"""CREATE SECRET nrp (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', ENDPOINT 'rook-ceph-rgw-nautiluss3.rook',
            USE_SSL false, URL_STYLE 'path')""")
    json.dump(pk, open("/tmp/packages.json", "w"))
    con.execute("CREATE TABLE packages AS SELECT * FROM read_json('/tmp/packages.json')")

    glob = os.environ.get("MDR_TABLES", "s3://public-movebank/repository-packages/*/locations.parquet")
    src = f"read_parquet('{glob}', filename=true, union_by_name=true)"
    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
    col = lambda c: f'"{c}"' if c in cols else "NULL"  # a column no package has
    con.execute(f"""CREATE VIEW parts AS SELECT *,
        regexp_extract(filename, 'repository-packages/([^/]+)/locations', 1) AS package FROM {src}""")
    n_all, n_bad = con.execute("""SELECT count(*), count(*) FILTER (WHERE NOT (abs("location-long") <= 180
        AND abs("location-lat") <= 90)) FROM parts""").fetchone()
    print(f"rows {n_all:,}; outside the coordinate range, left out: {n_bad:,}")

    # study_id comes from the manifest, as in staging: a package with no single study id has none.
    con.execute(f"""COPY (
        SELECT r.package, k.package_doi, k.package_title, k.license,
               TRY_CAST(k.package_study_id AS BIGINT) AS study_id,
               coalesce(CAST({col('study-name')} AS VARCHAR), k.package_title) AS study_name,
               CAST({col('individual-local-identifier')} AS VARCHAR) AS individual_local_identifier,
               CAST({col('tag-local-identifier')} AS VARCHAR) AS tag_local_identifier,
               CAST({col('individual-taxon-canonical-name')} AS VARCHAR) AS individual_taxon_canonical_name,
               nullif(trim(CAST({col('sensor-type')} AS VARCHAR), '"'), '') AS sensor_type,
               TRY_CAST(CAST({col('timestamp')} AS VARCHAR) AS TIMESTAMP) AS timestamp,
               "location-long" AS location_long, "location-lat" AS location_lat,
               TRY_CAST(CAST({col('visible')} AS VARCHAR) AS BOOLEAN) AS visible,
               TRY_CAST({col('event-id')} AS BIGINT) AS event_id, r.source_file,
               ST_Point("location-long", "location-lat") AS geom
        FROM parts r JOIN packages k USING (package)
        WHERE abs("location-long") <= 180 AND abs("location-lat") <= 90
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
