#!/usr/bin/env python3
"""Draw a thumbnail of each Movebank package from its location records (#1061, #1223).

Usage: draw_packages.py COUNTRIES.parquet OUT KEY [KEY ...]

Reads s3-hosted repository-packages/<KEY>/locations.parquet and writes OUT/<KEY>.png, 512 x 384: the
location records as points in Web Mercator over Natural Earth land, one colour per animal (the ten
colours repeat). The packages have no map tiles, so there is no style to draw from.

- Records with no geometry or at exactly 0, 0 are left out, and so are those the study owners marked
  `visible = false`, unless a package has no others.
- The frame holds the middle 99.8% of records in each direction, or all of them where that is not
  much wider, so a few stray fixes do not shrink the rest to a dot. Where every record is at one
  place, it shows the region around it.
- Longitudes are unrolled at the widest empty gap, so tracks across the antimeridian stay whole.
"""
import json
import math
import sys
from pathlib import Path

import duckdb
import numpy as np
from osgeo import gdal, ogr

gdal.UseExceptions()
BASE = "s3://public-movebank/repository-packages"
W, H, SS, MARGIN = 512, 384, 2, 0.06      # drawn at SS times the size, then averaged down
WATER, LAND = (232, 238, 242), (250, 249, 245)
PALETTE = ["#4e79a7", "#f28e2b", "#e15759", "#499894", "#59a14f", "#b6992d", "#b07aa1", "#d37295",
           "#9d7660", "#79706e"]
MIN_SPAN = 60.0                            # metres of map across the frame, at least
ONE_PLACE, REGION = 20.0, 600e3            # records all within ONE_PLACE metres: show the REGION around them
BINS = 20000
R = 6378137.0


def rgb(c):
    return tuple(int(c[i:i + 2], 16) for i in (1, 3, 5))


def frame(con):
    """Map bounds in unrolled Mercator metres, and the longitude the unrolling starts at."""
    lons = np.array([r[0] for r in con.execute("SELECT DISTINCT floor(lon)::INT FROM p ORDER BY 1").fetchall()])
    gaps = np.diff(np.append(lons, lons[0] + 360))
    start = float(lons[(int(gaps.argmax()) + 1) % len(lons)])
    xy = {"x": f"radians((lon - {start} + 720) % 360) * {R}",
          "y": f"ln(tan(pi() / 4 + radians(greatest(-85, least(85, lat))) / 2)) * {R}"}
    out = []
    for e in xy.values():
        lo, hi = con.execute(f"SELECT min({e}), max({e}) FROM p").fetchone()
        step = max(hi - lo, 1e-6) / BINS   # a histogram: exact quantiles hold every record in memory
        n = con.execute(f"SELECT least(floor(({e} - {lo}) / {step}), {BINS - 1})::INT AS b, count(*) AS n "
                        f"FROM p GROUP BY 1 ORDER BY 1").fetchnumpy()
        cum = np.cumsum(n["n"]) / n["n"].sum()
        a = lo + step * int(n["b"][np.searchsorted(cum, 0.001)])
        b = lo + step * (int(n["b"][np.searchsorted(cum, 0.999)]) + 1)
        out += [lo, hi] if hi - lo <= 1.5 * max(b - a, MIN_SPAN) else [a, b]
    x0, x1, y0, y1 = out
    least = REGION if max(x1 - x0, y1 - y0) < ONE_PLACE else MIN_SPAN
    res = max((x1 - x0) / W, (y1 - y0) / H, least / W) * (1 + 2 * MARGIN)
    cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
    return start, cx - res * W / 2, cy + res * H / 2, res


def land(countries, start, x0, y0, res):
    """Land mask, drawn at each 360-degree shift the unrolled frame can reach."""
    w, h, r = W * SS, H * SS, res / SS
    mask = np.zeros((h, w), dtype=bool)
    for k in (-1, 0, 1):
        mem = gdal.GetDriverByName("MEM").Create("", w, h, 1, gdal.GDT_Byte)
        shift = math.radians(k * 360 - start) * R
        mem.SetGeoTransform((x0 - shift, r, 0, y0, 0, -r))
        gdal.RasterizeLayer(mem, [1], countries.GetLayer(0), burn_values=[1])
        mask |= mem.ReadAsArray().astype(bool)
    return mask


def land_layer(path):
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    rows = con.execute(f"""SELECT ST_AsWKB(ST_Transform(ST_Intersection(geom,
        ST_MakeEnvelope(-180, -85, 180, 85)), 'EPSG:4326', 'EPSG:3857', true)) FROM '{path}'""").fetchall()
    ds = ogr.GetDriverByName("MEM").CreateDataSource("land")
    lay = ds.CreateLayer("land")
    for (wkb,) in rows:
        f = ogr.Feature(lay.GetLayerDefn())
        f.SetGeometry(ogr.CreateGeometryFromWkb(bytes(wkb)))
        lay.CreateFeature(f)
    return ds


def draw(con, key, countries, out):
    src = f"read_parquet('{BASE}/{key}/locations.parquet')"
    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
    vis = 'AND TRY_CAST("visible" AS BOOLEAN) IS DISTINCT FROM false' if "visible" in cols else ""
    load = lambda vis: con.execute(f"""CREATE OR REPLACE TEMP TABLE p AS
        SELECT "location-long"::DOUBLE AS lon, "location-lat"::DOUBLE AS lat,
               "individual-local-identifier"::VARCHAR AS animal
        FROM {src} WHERE geom IS NOT NULL {vis} AND NOT ("location-long" = 0 AND "location-lat" = 0)""")
    count = lambda: con.execute("SELECT count(*) FROM p").fetchone()[0]
    load(vis)
    if vis and not count():
        load("")
    n = count()
    if not n:
        return {"key": key, "drawn": 0}
    start, x0, y0, res = frame(con)
    w, h, r = W * SS, H * SS, res / SS
    # One row per occupied pixel, coloured by the animal with the most records there (ties: the lower rank).
    px = con.execute(f"""
        WITH rank AS (SELECT animal, row_number() OVER (ORDER BY count(*) DESC, animal) - 1 AS k FROM p GROUP BY 1),
        c AS (SELECT floor((radians((lon - {start} + 720) % 360) * {R} - {x0}) / {r})::BIGINT AS i,
                     floor(({y0} - ln(tan(pi() / 4 + radians(greatest(-85, least(85, lat))) / 2)) * {R}) / {r})::BIGINT AS j,
                     k, count(*) AS n
              FROM p JOIN rank ON p.animal IS NOT DISTINCT FROM rank.animal GROUP BY ALL)
        SELECT i, j, arg_max(k, n * 1000000 - k) FROM c WHERE i BETWEEN 0 AND {w - 1} AND j BETWEEN 0 AND {h - 1}
        GROUP BY 1, 2""").fetchnumpy()
    i, j, k = (np.asarray(v).astype(int) for v in px.values())
    animals = con.execute("SELECT count(DISTINCT animal) FROM p").fetchone()[0]

    img = np.empty((h, w, 3), dtype=np.uint8)
    img[:] = WATER
    img[land(countries, start, x0, y0, res)] = LAND
    # Larger marks where few pixels are occupied, so a small study is still visible.
    rad = 7 if len(i) < 300 else 5 if len(i) < 3000 else 3 if len(i) < 20000 else 2
    d = [(a, b) for a in range(-rad, rad + 1) for b in range(-rad, rad + 1) if a * a + b * b <= rad * rad + 1]
    order = np.argsort(-k, kind="stable")   # the animals with the most records go on top
    i, j, colours = i[order], j[order], np.array([rgb(c) for c in PALETTE], dtype=np.uint8)[k[order] % len(PALETTE)]
    top = np.full((h, w), -1, dtype=np.int64)
    seq = np.arange(len(i))
    for a, b in d:
        x, y = i + a, j + b
        ok = (x >= 0) & (x < w) & (y >= 0) & (y < h)
        np.maximum.at(top, (y[ok], x[ok]), seq[ok])
    hit = top >= 0
    img[hit] = colours[top[hit]]
    small = img.reshape(H, SS, W, SS, 3).mean(axis=(1, 3)).round().astype(np.uint8)
    mem = gdal.GetDriverByName("MEM").Create("", W, H, 3, gdal.GDT_Byte)
    for b in range(3):
        mem.GetRasterBand(b + 1).WriteArray(small[:, :, b])
    gdal.GetDriverByName("PNG").CreateCopy(str(out / f"{key}.png"), mem, options=["ZLEVEL=9"])
    return {"key": key, "drawn": n, "animals": animals, "pixels": int(len(i)), "km_across": round(res * W / 1000, 1)}


def main(countries_path, out, keys):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    countries = land_layer(countries_path)
    con = duckdb.connect("/tmp/draw.duckdb")
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL spatial; LOAD spatial; SET memory_limit='1GB'; SET threads=1")
    con.execute("""CREATE OR REPLACE SECRET (TYPE s3, PROVIDER config, KEY_ID '', SECRET '',
        ENDPOINT 'rook-ceph-rgw-nautiluss3.rook', URL_STYLE 'path', USE_SSL false)""")
    empty = []
    for key in keys:
        r = draw(con, key, countries, out)
        print(json.dumps(r), flush=True)
        if not r["drawn"]:
            empty.append(key)
    if empty:
        sys.exit(f"no record to draw: {empty}")


if __name__ == "__main__":
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2], sys.argv[3:])
