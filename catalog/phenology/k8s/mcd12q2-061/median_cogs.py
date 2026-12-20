#!/usr/bin/env python3
"""Median across years of each MCD12Q2 date layer (#1186).

    median_cogs.py        # env: YEARS (e.g. 2001-2025), JOB_COMPLETION_INDEX (one date layer per pod)

Reads the yearly COGs of one layer over HTTPS in strips of 256 rows, so the same code runs on
the global grid, and writes the per-pixel median over the years with a value as an Int16 COG
(rounded half away from zero; nodata 32767 where no year has a value). The day is relative to
1 January, as in the yearly layers, so dates in the previous or following year take part.

Output: nrp:public-phenology/mcd12q2-061/<name>/<name>-median-<first>-<last>-cog.tif
"""
import os
import subprocess

import numpy as np
from osgeo import gdal

gdal.UseExceptions()
NAMES = ["greenup", "midgreenup", "maturity", "peak", "senescence", "midgreendown", "dormancy"]
BASE = "https://s3-west.nrp-nautilus.io/public-phenology/mcd12q2-061"
FILL = 32767
STRIP = 256


def years(spec):
    out = []
    for part in spec.split(","):
        a, _, b = part.partition("-")
        out += range(int(a), int(b or a) + 1)
    return out


ys = years(os.environ["YEARS"])
name = NAMES[int(os.environ["JOB_COMPLETION_INDEX"])]
srcs = [gdal.Open(f"/vsicurl/{BASE}/{name}/{name}-{y}-cog.tif") for y in ys]
w, h = srcs[0].RasterXSize, srcs[0].RasterYSize
for s in srcs:
    assert (s.RasterXSize, s.RasterYSize, s.GetGeoTransform()) == (w, h, srcs[0].GetGeoTransform()), name
tmp = f"/tmp/{name}-median.tif"
dst = gdal.GetDriverByName("GTiff").Create(tmp, w, h, 1, gdal.GDT_Int16,
                                           ["TILED=YES", "COMPRESS=DEFLATE", "PREDICTOR=2", "BIGTIFF=IF_SAFER"])
dst.SetGeoTransform(srcs[0].GetGeoTransform())
dst.SetProjection(srcs[0].GetProjection())
band = dst.GetRasterBand(1)
band.SetNoDataValue(FILL)
for y0 in range(0, h, STRIP):
    n = min(STRIP, h - y0)
    stack = np.stack([s.GetRasterBand(1).ReadAsArray(0, y0, w, n) for s in srcs]).astype(np.float32)
    stack[stack == FILL] = np.nan
    with np.errstate(all="ignore"):
        import warnings
        warnings.simplefilter("ignore", RuntimeWarning)
        med = np.nanmedian(stack, axis=0)
    out = np.where(np.isnan(med), FILL, np.sign(med) * np.floor(np.abs(med) + 0.5)).astype(np.int16)
    band.WriteArray(out, 0, y0)
dst = None
cog = f"/tmp/{name}-median-{ys[0]}-{ys[-1]}-cog.tif"
subprocess.run(["gdal_translate", "-q", "-of", "COG", "-co", "COMPRESS=DEFLATE", "-co", "PREDICTOR=2",
                "-co", "BLOCKSIZE=512", "-co", "OVERVIEW_RESAMPLING=NEAREST", "-co", "NUM_THREADS=ALL_CPUS",
                tmp, cog], check=True)
subprocess.run(["rclone", "copyto", cog, f"nrp:public-phenology/mcd12q2-061/{name}/{os.path.basename(cog)}",
                "--retries", "10"], check=True)
print(f"{name}: median of {len(ys)} years written, {w}x{h}", flush=True)
