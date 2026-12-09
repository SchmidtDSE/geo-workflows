"""Add high_seas_km2 and high_seas_share per EBSA to the GeoParquet and the hex (#1135).

Usage: add_high_seas.py <flat.parquet> <hex dir with h0=*/data_0.parquet>   (rewritten in place)
Both areas are measured on H3 resolution 8: each site's distinct cells, weighted by the
high-seas fraction LEAST(SUM(cover_frac), 1) of the IHO high-seas hex. Rows, row order,
_cng_fid and the file metadata (GeoParquet `geo` included) are kept; the two columns are
appended, replacing them if present, so a rerun is safe.
"""
import glob
import os
import sys

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

flat, hexdir = sys.argv[1], sys.argv[2]
con = duckdb.connect()
con.execute("INSTALL h3 FROM community; LOAD h3;")
rows = con.execute(f"""
    WITH e AS (SELECT DISTINCT GLOBAL_ID, h8, h0 FROM read_parquet('{hexdir}/h0=*/data_0.parquet')),
    hs AS (SELECT h8, h0, LEAST(SUM(cover_frac), 1) AS f
           FROM read_parquet('/tmp/hs/h0=*/*.parquet') GROUP BY h8, h0)
    SELECT GLOBAL_ID, SUM(COALESCE(f, 0) * h3_cell_area(h8, 'km^2')) AS hs_km2,
           SUM(h3_cell_area(h8, 'km^2')) AS km2
    FROM e LEFT JOIN hs USING (h8, h0) GROUP BY GLOBAL_ID""").fetchall()
km2 = {g: a for g, a, _ in rows}
share = {g: min(a / t, 1.0) for g, a, t in rows}
print(f"{len(rows)} sites; {sum(a > 0 for a in km2.values())} reach the high seas", flush=True)


def add(path, need_all):
    pf = pq.ParquetFile(path)
    meta = pf.schema_arrow.metadata
    t = pf.read()
    for c in ("high_seas_km2", "high_seas_share"):
        if c in t.column_names:
            t = t.drop_columns([c])
    ids = t.column("GLOBAL_ID").to_pylist()
    missing = {g for g in ids if g not in km2}
    assert not (need_all and missing), f"sites with no hex cells: {sorted(missing)}"
    t = t.append_column("high_seas_km2", pa.array([km2.get(g) for g in ids], pa.float64()))
    t = t.append_column("high_seas_share", pa.array([share.get(g) for g in ids], pa.float64()))
    t = t.replace_schema_metadata(meta)
    rg = pf.metadata.row_group(0).num_rows if pf.metadata.num_row_groups else None
    pq.write_table(t, path + ".new", compression="zstd", row_group_size=rg)
    os.replace(path + ".new", path)
    return t.num_rows


n = add(flat, need_all=True)
assert n == 336, n
print(f"flat: {n} rows", flush=True)
total = sum(add(f, need_all=True) for f in sorted(glob.glob(f"{hexdir}/h0=*/data_0.parquet")))
print(f"hex: {total} rows", flush=True)
