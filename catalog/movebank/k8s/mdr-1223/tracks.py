"""Build one track line per animal from the combined Movebank location table (#1223).

Usage: tracks.py SRC.parquet OUT_DIR

For each data package, every animal's locations (visible, with a timestamp) are put in time
order and joined into a MultiLineString, broken where consecutive fixes are more than 30 days
apart or the longitude jumps by more than 180 degrees (the antimeridian). Pieces with fewer than
two distinct positions (no movement) are dropped, and n_locations counts the fixes in the kept
pieces. Each package is written to OUT_DIR/<package>.parquet; a package whose file already
exists is skipped, so a preempted run resumes where it stopped. With PARTS_REMOTE set, each
file is also copied there with rclone (the job copies it back before starting).
"""
import os
import pathlib
import subprocess
import sys

import duckdb

src, out = sys.argv[1], pathlib.Path(sys.argv[2])
con = duckdb.connect()
con.execute("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs")
con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY_LIMIT', '8GB')}'")
if os.environ.get("DUCKDB_TEMP"):
    con.execute(f"SET temp_directory='{os.environ['DUCKDB_TEMP']}'")
if os.environ.get("AWS_ACCESS_KEY_ID"):
    con.execute(f"""CREATE SECRET (TYPE S3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
        SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', ENDPOINT '{os.environ["AWS_S3_ENDPOINT"]}',
        USE_SSL false, URL_STYLE 'path')""")

done = {p.stem for p in out.glob("*.parquet")}
packages = [r[0] for r in con.execute(
    f"SELECT DISTINCT package FROM read_parquet('{src}') ORDER BY 1").fetchall()]
print(f"packages {len(packages)}, already built {len(done & set(packages))}", flush=True)

SQL = """
COPY (
WITH p AS (
  SELECT individual_local_identifier AS animal, timestamp AS t, location_long AS x,
         location_lat AS y, sensor_type, individual_taxon_canonical_name AS taxon,
         package_doi, package_title, license, study_id, study_name
  FROM read_parquet('{src}')
  WHERE package = '{pkg}' AND visible IS NOT false AND timestamp IS NOT NULL),
o AS (
  SELECT *, lag(x) OVER w AS px, lag(t) OVER w AS pt
  FROM p WINDOW w AS (PARTITION BY animal ORDER BY t, x, y)),
s AS (
  SELECT *, sum(CASE WHEN px IS NULL OR abs(x - px) > 180 OR t - pt > INTERVAL 30 DAY
                     THEN 1 ELSE 0 END)
              OVER (PARTITION BY animal ORDER BY t, x, y ROWS UNBOUNDED PRECEDING) AS piece
  FROM o),
pieces AS (
  SELECT animal, piece, count(*) AS n, ST_MakeLine(list(ST_Point(x, y) ORDER BY t, x, y)) AS g
  FROM s GROUP BY animal, piece
  HAVING count(*) >= 2 AND (max(x) > min(x) OR max(y) > min(y))),
attrs AS (
  SELECT animal, any_value(package_doi) AS package_doi, any_value(package_title) AS package_title,
         any_value(license) AS license, any_value(study_id) AS study_id,
         any_value(study_name) AS study_name, mode(taxon) AS individual_taxon_canonical_name,
         string_agg(DISTINCT sensor_type, ', ' ORDER BY sensor_type) AS sensor_types,
         min(t) AS first_timestamp, max(t) AS last_timestamp
  FROM p GROUP BY animal)
SELECT '{pkg}' AS package, a.package_doi, a.package_title, a.license, a.study_id, a.study_name,
       a.animal AS individual_local_identifier, a.individual_taxon_canonical_name,
       a.sensor_types, sum(n)::BIGINT AS n_locations, a.first_timestamp, a.last_timestamp,
       count(*)::INTEGER AS n_pieces, ST_Multi(ST_Collect(list(g))) AS geom
FROM pieces JOIN attrs a USING (animal)
GROUP BY ALL
) TO '{dst}' (FORMAT parquet, COMPRESSION zstd)
"""

for i, pkg in enumerate(packages):
    if pkg in done:
        continue
    tmp = out / f".{pkg}.tmp"
    con.execute(SQL.format(src=src, pkg=pkg, dst=tmp))
    n = con.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
    tmp.rename(out / f"{pkg}.parquet")
    if os.environ.get("PARTS_REMOTE"):
        subprocess.run(["rclone", "copyto", str(out / f"{pkg}.parquet"),
                        f"{os.environ['PARTS_REMOTE']}/{pkg}.parquet"], check=True)
    print(f"{i + 1}/{len(packages)} {pkg}: {n} animals", flush=True)
