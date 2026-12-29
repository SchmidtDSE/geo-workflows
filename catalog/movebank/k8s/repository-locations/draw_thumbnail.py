#!/usr/bin/env python3
"""Draw the Movebank tracks thumbnail from the default style (#1223).

Usage: draw_thumbnail.py STYLE.json TRACKS.parquet OUT.png

`cng-datasets vector-thumbnail` buffers every line into a polygon before rasterizing, and for
20,540 continent-spanning tracks that ran past 24 GiB even on a 1.7M-vertex copy
(boettiger-lab/datasets#408: one 3.86M-vertex track alone runs past 32 GiB). Lines need no
buffer: this rasterizes them directly in Web Mercator, one colour class at a time, in the style's
order (Other and no data first, so named classes draw on top), with the colours of the style's `line-color`
match expression. Same 800 x 600 frame as cng-datasets, fitted to the data.
"""
import json
import math
import sys

import duckdb
import numpy as np
from osgeo import gdal

W, H, MARGIN, LAT = 800, 600, 20, 85.0511


def merc(lon, lat):
    lat = max(-LAT, min(LAT, lat))
    return lon * 20037508.34 / 180, math.log(math.tan((90 + lat) * math.pi / 360)) * 20037508.34 / math.pi


def hex_rgb(c):
    c = c.lstrip("#")
    return tuple(int(c[i:i + 2], 16) for i in (0, 2, 4))


def main(style_path, parquet, out):
    style = json.load(open(style_path))
    lay = next(l for l in style["layers"] if l.get("type") == "line")
    expr = lay["paint"]["line-color"]
    nodata = None
    if isinstance(expr, list) and expr[0] == "case":  # ["case", ["!", ["has", col]], nodata, ["match", ...]]
        assert len(expr) == 4 and expr[1][0] == "!" and expr[1][1][0] == "has", expr
        nodata, expr = expr[2], expr[3]
    assert isinstance(expr, list) and expr[0] == "match", expr
    column = expr[1][-1][-1] if expr[1][0] == "to-string" else expr[1][-1]
    pairs = list(zip(expr[2:-1:2], expr[3:-1:2]))
    other = expr[-1]

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    src = f"read_parquet('{parquet}')"
    x0, y0, x1, y1 = con.execute(f"SELECT min(ST_XMin(geom)), min(ST_YMin(geom)), max(ST_XMax(geom)), "
                                 f"max(ST_YMax(geom)) FROM {src}").fetchone()
    (mx0, my0), (mx1, my1) = merc(x0, y0), merc(x1, y1)
    span = max((mx1 - mx0) / (W - 2 * MARGIN), (my1 - my0) / (H - 2 * MARGIN))
    cx, cy = (mx0 + mx1) / 2, (my0 + my1) / 2
    gt = (cx - span * W / 2, span, 0, cy + span * H / 2, 0, -span)

    canvas = np.full((H, W, 3), 255, dtype=np.uint8)
    named = [v for v, _ in pairs]
    classes = [("other", f"{column} NOT IN ({', '.join(repr(v) for v in named)})", other),
               ("no data", f"{column} IS NULL", nodata or other)]
    classes += [(v, f"{column} = {v!r}", c) for v, c in pairs]
    masks = []
    for name, where, colour in classes:
        fgb = f"/tmp/thumb-{len(classes)}-{classes.index((name, where, colour))}.parquet"
        clip = f"ST_CollectionExtract(ST_Intersection(geom, ST_MakeEnvelope(-180, -{LAT}, 180, {LAT})), 2)"
        con.execute(f"""COPY (SELECT ST_Transform({clip}, 'EPSG:4326', 'EPSG:3857', true) AS geom
                              FROM {src} WHERE {where}) TO '{fgb}' (FORMAT parquet)""")
        mem = gdal.GetDriverByName("MEM").Create("", W, H, 1, gdal.GDT_Byte)
        mem.SetGeoTransform(gt)
        gdal.Rasterize(mem, fgb, burnValues=[1], allTouched=True)
        masks.append((name, colour, mem.GetRasterBand(1).ReadAsArray().astype(bool)))
    # Grey classes go underneath; the named classes are painted from the largest footprint to the
    # smallest, so a few far-reaching tracks (light-level geolocators) do not hide the precise ones.
    named_masks = sorted(masks[2:], key=lambda m: -int(m[2].sum()))
    for name, colour, mask in masks[:2] + named_masks:
        canvas[mask] = hex_rgb(colour)
        print(f"{name}: {int(mask.sum())} pixels in {colour}")
    png = gdal.GetDriverByName("MEM").Create("", W, H, 3, gdal.GDT_Byte)
    for b in range(3):
        png.GetRasterBand(b + 1).WriteArray(canvas[:, :, b])
    gdal.GetDriverByName("PNG").CreateCopy(out, png)


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
