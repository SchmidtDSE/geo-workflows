#!/usr/bin/env python3
"""Extract MCD12Q2 v061 layers from HDF4 tiles into small per-tile GeoTIFFs (#1186).

    extract_tiles.py            # env: YEARS, TILES (optional), TILES_PER_POD, JOB_COMPLETION_INDEX

Lists the year's granules in CMR (anonymous), takes this pod's slice of (year, tile) pairs,
and for each tile: downloads the HDF4 with the Earthdata .netrc, records its size and
SHA-256, writes the first vegetation cycle (band 1) of each layer as an Int16 GeoTIFF in the
tile's sinusoidal grid, and deletes the HDF. Nothing raw is staged: the tile is read once in
the pod, which is why the provenance manifest is written here.

Dates are stored upstream as days since 1970-01-01. They are written as the day relative to
1 January of the product year (1 = 1 January); a date in the previous year is 0 or below,
which MCD12Q2 does produce (green-up from 2022-07-08 in the 2023 h09v04 tile). Date pixels
whose QA_Overall (band 1) is 2 (fair) or 3 (poor) are set to nodata. QA_Overall and
NumCycles are written unmasked. Nodata is 32767, as upstream.

Output: nrp:public-phenology/raw/mcd12q2-061/tiles/<year>/<layer>/<tile>.tif and
        nrp:public-phenology/raw/mcd12q2-061/manifest/<year>/<tile>.json
"""
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import urllib.request

import numpy as np
from osgeo import gdal

gdal.UseExceptions()
DATES = ["Greenup", "MidGreenup", "Maturity", "Peak", "Senescence", "MidGreendown", "Dormancy"]
OTHER = ["QA_Overall", "NumCycles"]
FILL = 32767
CMR = "https://cmr.earthdata.nasa.gov/search/granules.json"
REMOTE = "nrp:public-phenology/raw/mcd12q2-061"


def years(spec):
    out = []
    for part in spec.split(","):
        a, _, b = part.partition("-")
        out += range(int(a), int(b or a) + 1)
    return out


def granules(year):
    q = (f"{CMR}?short_name=MCD12Q2&version=061&page_size=2000"
         f"&temporal={year}-01-01T00:00:00Z,{year}-12-31T23:59:59Z")
    feed = json.load(urllib.request.urlopen(q, timeout=120))["feed"]["entry"]
    out = {}
    for g in feed:
        if not g["title"].startswith(f"MCD12Q2.A{year}001."):
            continue
        url = [l["href"] for l in g["links"] if l["href"].startswith("https") and l["href"].endswith(".hdf")]
        out[g["title"].split(".")[2]] = (g["title"], url[0])
    return out


def run(*cmd):
    subprocess.run(cmd, check=True)


def main():
    want = set(filter(None, os.environ.get("TILES", "").split(",")))
    pairs = []
    for y in years(os.environ["YEARS"]):
        g = granules(y)
        assert len(g) == 315 or want, f"{y}: {len(g)} granules, expected 315"
        pairs += [(y, t, *g[t]) for t in sorted(g) if not want or t in want]
    n = int(os.environ.get("TILES_PER_POD", "1"))
    i = int(os.environ["JOB_COMPLETION_INDEX"])
    mine = pairs[i * n:(i + 1) * n]
    print(f"{len(pairs)} tiles in all; index {i} takes {len(mine)}", flush=True)
    for year, tile, title, url in mine:
        do_tile(year, tile, title, url)


def do_tile(year, tile, title, url):
    hdf = f"/tmp/{title}.hdf"
    accessed = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    run("curl", "-fsS", "--retry", "5", "--retry-delay", "20", "-n", "-L",
        "-b", "/tmp/ck", "-c", "/tmp/ck", "-o", hdf, url)
    sha = hashlib.sha256()
    with open(hdf, "rb") as f:
        for block in iter(lambda: f.read(1 << 22), b""):
            sha.update(block)
    jan1 = (dt.date(year, 1, 1) - dt.date(1970, 1, 1)).days

    def band1(layer):
        ds = gdal.Open(f'HDF4_EOS:EOS_GRID:"{hdf}":MCD12Q2:{layer}')
        return ds, ds.GetRasterBand(1).ReadAsArray()

    _, qa = band1("QA_Overall")
    bad = (qa == 2) | (qa == 3) | (qa == FILL)
    out_dir = f"/tmp/out/{year}"
    for layer in DATES + OTHER:
        ds, a = band1(layer)
        if layer in DATES:
            valid = (a != FILL) & ~bad
            a = np.where(valid, a.astype(np.int32) - jan1 + 1, FILL).astype(np.int16)
        os.makedirs(f"{out_dir}/{layer}", exist_ok=True)
        dst = gdal.GetDriverByName("GTiff").Create(
            f"{out_dir}/{layer}/{tile}.tif", ds.RasterXSize, ds.RasterYSize, 1, gdal.GDT_Int16,
            ["COMPRESS=DEFLATE", "PREDICTOR=2", "TILED=YES"])
        dst.SetGeoTransform(ds.GetGeoTransform())
        dst.SetProjection(ds.GetProjection())
        b = dst.GetRasterBand(1)
        b.SetNoDataValue(FILL)
        b.WriteArray(a)
        dst = None
    manifest = {"granule": title, "url": url, "bytes": os.path.getsize(hdf),
                "sha256": sha.hexdigest(), "accessed": accessed}
    os.makedirs(f"/tmp/out/manifest/{year}", exist_ok=True)
    json.dump(manifest, open(f"/tmp/out/manifest/{year}/{tile}.json", "w"))
    os.remove(hdf)
    run("rclone", "copy", out_dir, f"{REMOTE}/tiles/{year}", "--retries", "10", "--low-level-retries", "20")
    run("rclone", "copy", f"/tmp/out/manifest/{year}", f"{REMOTE}/manifest/{year}", "--retries", "10")
    run("rm", "-rf", out_dir)
    print(f"{year} {tile}: done, {manifest['bytes']} bytes, sha256 {manifest['sha256'][:12]}", flush=True)


if __name__ == "__main__":
    sys.exit(main())
