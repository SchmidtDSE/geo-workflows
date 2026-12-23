#!/usr/bin/env python3
"""Mosaic the per-tile MCD12Q2 GeoTIFFs of one year into a WGS84 COG per layer (#1186).

    mosaic_cogs.py        # env: YEARS, JOB_COMPLETION_INDEX (one year per pod), EXTENT

Reads nrp:public-phenology/raw/mcd12q2-061/tiles/<year>/<layer>/*.tif (extract_tiles.py),
warps the sinusoidal tiles to EPSG:4326 at 1/240 degree (about 463 m at the equator, the
MODIS 500 m grid's nominal spacing) with nearest-neighbour resampling, so no date or class is
invented, and writes one Int16 COG per layer. EXTENT is "global" (-180 -90 180 90) or
"xmin ymin xmax ymax".

Output: nrp:public-phenology/mcd12q2-061/<name>/<name>-<year>-cog.tif
"""
import os
import subprocess

LAYERS = {"Greenup": "greenup", "MidGreenup": "midgreenup", "Maturity": "maturity", "Peak": "peak",
          "Senescence": "senescence", "MidGreendown": "midgreendown", "Dormancy": "dormancy",
          "QA_Overall": "qa-overall", "NumCycles": "numcycles"}
RAW = "nrp:public-phenology/raw/mcd12q2-061/tiles"
OUT = "nrp:public-phenology/mcd12q2-061"
RES = str(1 / 240)


def years(spec):
    out = []
    for part in spec.split(","):
        a, _, b = part.partition("-")
        out += range(int(a), int(b or a) + 1)
    return out


def run(*cmd):
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


year = years(os.environ["YEARS"])[int(os.environ["JOB_COMPLETION_INDEX"])]
ext = os.environ.get("EXTENT", "global")
te = ["-180", "-90", "180", "90"] if ext == "global" else ext.split()
for layer, name in LAYERS.items():
    src = f"/tmp/tiles/{layer}"
    run("rclone", "copy", f"{RAW}/{year}/{layer}", src, "--transfers", "16", "--retries", "10")
    tifs = sorted(os.path.join(src, f) for f in os.listdir(src) if f.endswith(".tif"))
    assert tifs, f"no tiles for {year} {layer}"
    run("gdalbuildvrt", "-q", "/tmp/m.vrt", *tifs)
    cog = f"/tmp/{name}-{year}-cog.tif"
    run("gdalwarp", "-q", "-overwrite", "-t_srs", "EPSG:4326", "-tr", RES, RES, "-tap", "-te", *te,
        "-r", "near", "-srcnodata", "32767", "-dstnodata", "32767", "-ot", "Int16",
        "-multi", "-wo", "NUM_THREADS=ALL_CPUS", "-wm", "2048",
        "-of", "COG", "-co", "COMPRESS=DEFLATE", "-co", "PREDICTOR=2", "-co", "BLOCKSIZE=512",
        "-co", "OVERVIEW_RESAMPLING=NEAREST", "-co", "NUM_THREADS=ALL_CPUS", "/tmp/m.vrt", cog)
    run("rclone", "copyto", cog, f"{OUT}/{name}/{name}-{year}-cog.tif", "--retries", "10")
    run("rm", "-rf", src, cog, "/tmp/m.vrt")
print(f"{year}: {len(LAYERS)} COGs written", flush=True)
