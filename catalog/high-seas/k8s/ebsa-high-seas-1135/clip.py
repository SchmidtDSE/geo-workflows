"""Clip each EBSA that reaches the high seas to the IHO high-seas polygon (#1135).

Writes the source GeoParquet for the ebsa-2023-high-seas workflow to /tmp/out.parquet.
Checks: a site wholly in the high seas keeps its published area (within 3%), and the
clipped total agrees with the resolution 8 high_seas_km2 total (within 2%).
"""
import os

import duckdb

con = duckdb.connect()
con.execute("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs;")
con.execute("SET geometry_always_xy = true")  # data are lon/lat; checked by the area test below
con.execute(f"""CREATE SECRET (TYPE S3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
    SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', ENDPOINT 'rook-ceph-rgw-nautiluss3.rook',
    URL_STYLE 'path', USE_SSL false)""")
con.execute("CREATE TABLE hs AS SELECT geom FROM read_parquet('s3://public-high-seas/iho/high-seas.parquet')")
con.execute("""CREATE TABLE e AS SELECT GLOBAL_ID, NAME, Workshop, EBSA_ID, AREA_MW_KM,
    high_seas_share, high_seas_km2, ST_MakeValid(geom) AS geom
    FROM read_parquet('s3://public-high-seas/ebsa-2023.parquet') WHERE high_seas_share > 0""")
print("sites reaching the high seas:", con.execute("SELECT count(*) FROM e").fetchone()[0], flush=True)
con.execute("""CREATE TABLE c AS
    SELECT GLOBAL_ID, NAME, Workshop, EBSA_ID, AREA_MW_KM, high_seas_share, high_seas_km2,
           ST_CollectionExtract(ST_Intersection(e.geom, hs.geom), 3) AS geom
    FROM e, hs""")
con.execute("DELETE FROM c WHERE geom IS NULL OR ST_IsEmpty(geom)")
con.execute("ALTER TABLE c ADD COLUMN area_km2 DOUBLE")
con.execute("UPDATE c SET area_km2 = ST_Area_Spheroid(geom) / 1e6")
n, a, h = con.execute("SELECT count(*), SUM(area_km2), SUM(high_seas_km2) FROM c").fetchone()
print(f"clipped: {n} sites, {a:,.0f} km2; resolution 8 estimate {h:,.0f} km2", flush=True)
dropped = con.execute("SELECT list(GLOBAL_ID) FROM e WHERE GLOBAL_ID NOT IN (SELECT GLOBAL_ID FROM c)").fetchone()[0]
print("no high seas part after clipping:", dropped, flush=True)
bad = con.execute("""SELECT list(GLOBAL_ID || ' ' || round(area_km2) || '/' || AREA_MW_KM) FROM c
    WHERE high_seas_share >= 0.99 AND abs(area_km2 / AREA_MW_KM - 1) > 0.03""").fetchone()[0]
assert not bad, f"area check failed (axis order?): {bad}"
assert abs(a / h - 1) < 0.02, (a, h)
con.execute("""COPY (SELECT GLOBAL_ID, NAME, Workshop, EBSA_ID, AREA_MW_KM, high_seas_share,
        area_km2, geom FROM c ORDER BY GLOBAL_ID)
    TO '/tmp/out.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2000, COMPRESSION zstd)""")
print("written", flush=True)
