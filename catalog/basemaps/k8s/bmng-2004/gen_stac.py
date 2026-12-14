#!/usr/bin/env python3
"""STAC for the Blue Marble Next Generation monthly COGs (#1172).

Run by publish-stac.yaml, which fetches this file at a pinned commit:

    gen_stac.py <build-dir> <objects.json> <root.json> <out-dir>

<build-dir>/MM/provenance.json and build.json are what cogs.yaml wrote to
raw/bmng-2004/MM/; <objects.json> is `rclone lsjson` of public-basemaps/bmng-2004/
(for the created times); <root.json> is the live root catalog. Writes
<out>/bmng-2004/collection.json, <out>/bmng-2004/README.md, <out>/catalog.json (the
new bucket node), <out>/README.md and <out>/root.json (the root with one child added).
"""
import json
import sys
from pathlib import Path

build, objects_json, root_json, out = sys.argv[1:]
out = Path(out)
(out / "bmng-2004").mkdir(parents=True, exist_ok=True)

S3 = "https://s3-west.nrp-nautilus.io"
BUCKET = "public-basemaps"
BASE = f"{S3}/{BUCKET}/bmng-2004"
ROOT = f"{S3}/public-data/stac/catalog.json"
PAGE = "https://science.nasa.gov/earth/earth-observatory/blue-marble-next-generation/base-map/"
METHOD = ("https://assets.science.nasa.gov/content/dam/science/esd/eo/content-feature/"
          "bluemarble/bmng.pdf")
TERMS = "https://www.nasa.gov/nasa-brand-center/images-and-media/"
MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August",
          "September", "October", "November", "December"]
DAYS = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]  # 2004 is a leap year

objects = {o["Path"]: o for o in json.load(open(objects_json))}
prov, builds = {}, {}
for i in range(12):
    mm = f"{i + 1:02d}"
    prov[mm] = json.load(open(Path(build) / mm / "provenance.json"))
    builds[mm] = json.load(open(Path(build) / mm / "build.json"))
    assert len(prov[mm]["files"]) == 8, (mm, len(prov[mm]["files"]))

accessed = sorted(p["accessed"] for p in prov.values())
access_date = accessed[0][:10] if accessed[0][:10] == accessed[-1][:10] else \
    f"{accessed[0][:10]} to {accessed[-1][:10]}"


def multihash(sha256_hex):
    return "1220" + sha256_hex


def created(name):
    t = objects[name]["ModTime"]
    return t[:19] + "Z"


assets, renders = {}, {}
for i, month in enumerate(MONTHS):
    mm = f"{i + 1:02d}"
    key = f"2004-{mm}"
    b = builds[mm]
    assert b["file"] == f"bmng-2004-{mm}-cog.tif", b
    assert objects[b["file"]]["Size"] == b["size"], (b, objects[b["file"]]["Size"])
    assets[key] = {
        "href": f"{BASE}/{b['file']}",
        "type": "image/tiff; application=geotiff; profile=cloud-optimized",
        "title": f"Blue Marble, {month} 2004",
        "description": (
            f"Cloud-free true-colour mosaic of the Earth for {month} 2004, at 15 arc-seconds "
            "(about 500 m). Three 8-bit bands, red, green and blue, ready to display without "
            "rescaling. WGS84 cloud-optimized GeoTIFF with JPEG compression and overviews down to "
            "a single block, for use as a map basemap."),
        "roles": ["data", "visual"],
        "start_datetime": f"2004-{mm}-01T00:00:00Z",
        "end_datetime": f"2004-{mm}-{DAYS[i]}T23:59:59Z",
        "created": created(b["file"]),
        "proj:code": "EPSG:4326",
        "proj:shape": [43200, 86400],
        "proj:transform": [1 / 240, 0, -180, 0, -1 / 240, 90],
        "raster:bands": [
            {"name": c, "data_type": "uint8", "spatial_resolution": 463}
            for c in ("red", "green", "blue")],
        "file:size": b["size"],
        "file:checksum": multihash(b["sha256"]),
    }
    renders[key] = {"title": f"Blue Marble, {month} 2004", "assets": [key],
                    "bidx": [1, 2, 3]}

source_lines = []
for i, month in enumerate(MONTHS):
    mm = f"{i + 1:02d}"
    for f in prov[mm]["files"]:
        source_lines.append(f"| {month} | `{f['file']}` | {f['size']:,} | `{f['sha256']}` |")
raw_total = sum(f["size"] for p in prov.values() for f in p["files"])

description = (
    "NASA's Blue Marble Next Generation: a cloud-free, true-colour mosaic of the whole Earth for "
    "each month of 2004, at about 500 m, built by NASA Earth Observatory from MODIS imagery. The "
    "months show the seasons: snow cover advancing and retreating, vegetation greening and "
    "drying, sea ice growing and shrinking. This is the \"Base Map\" product, without shaded "
    "topography or bathymetry, so a map can draw its own hillshade on top.\n\n"
    "There is one asset per month, keyed `2004-01` to `2004-12`, each carrying its month as "
    "`start_datetime` and `end_datetime`, so a map can pick the basemap for a date by its month "
    "and day of year, whatever the year. The images are display imagery: three 8-bit colour "
    "bands with no per-pixel measurement, and no H3 hexagon table is published.\n\n"
    "NASA asks that anyone using or republishing Blue Marble Next Generation credit "
    "\"NASA Earth Observatory\". As NASA imagery it is not subject to copyright in the United "
    "States.\n\n"
    f"Source: the 96 JPEG tiles of the Base Map (8 tiles of 90 by 90 degrees per month, "
    f"{raw_total:,} bytes in all) listed on NASA's landing page, downloaded {access_date}. "
    "NASA publishes no edition label for these files. Each tile was georeferenced from its tile "
    "name (checked against NASA's own GeoTIFF copies where they exist), mosaicked without "
    "resampling and written as a JPEG-compressed COG; the README lists every source file with "
    "its size and SHA-256.")

coll = {
    "type": "Collection",
    "stac_version": "1.1.0",
    "stac_extensions": [
        "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
        "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
        "https://stac-extensions.github.io/file/v2.1.0/schema.json",
        "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
        "https://stac-extensions.github.io/render/v2.0.0/schema.json",
        "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
    ],
    "id": "basemaps/bmng-2004",
    "title": "Blue Marble Next Generation monthly true-colour Earth, 2004 (500 m)",
    "description": description,
    "license": "public-domain",
    "keywords": ["basemap", "Blue Marble", "true colour", "MODIS", "NASA", "seasonal",
                 "monthly", "global", "imagery"],
    "providers": [
        {"name": "NASA Earth Observatory", "roles": ["producer"],
         "url": PAGE},
        {"name": "Boettiger Lab, UC Berkeley", "roles": ["processor", "host"],
         "url": f"{S3}/{BUCKET}/bmng-2004/"},
    ],
    "extent": {
        "spatial": {"bbox": [[-180, -90, 180, 90]]},
        "temporal": {"interval": [["2004-01-01T00:00:00Z", "2004-12-31T23:59:59Z"]]},
    },
    "sci:citation": (
        "Stöckli, R., Vermote, E., Saleous, N., Simmon, R. and Herring, D. (2005). The Blue "
        "Marble Next Generation: a true color earth dataset including seasonal dynamics from "
        f"MODIS. NASA Earth Observatory. Base Map tiles accessed {access_date} from {PAGE}; "
        "converted to monthly cloud-optimized GeoTIFFs by the Boettiger Lab, UC Berkeley."),
    "created": min(a["created"] for a in assets.values()),
    "updated": max(a["created"] for a in assets.values()),
    "links": [
        {"rel": "self", "href": f"{BASE}/collection.json", "type": "application/json"},
        {"rel": "root", "href": ROOT, "type": "application/json"},
        {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
        {"rel": "license", "href": TERMS, "type": "text/html",
         "title": "NASA images and media usage guidelines"},
        {"rel": "about", "href": PAGE, "type": "text/html",
         "title": "Blue Marble Next Generation Base Map (NASA Earth Observatory)"},
        {"rel": "cite-as", "href": METHOD, "type": "application/pdf",
         "title": "Stöckli et al. (2005), the Blue Marble Next Generation"},
        {"rel": "via", "href": PAGE, "type": "text/html", "title": "Original source"},
        {"rel": "describedby", "href": "./README.md", "type": "text/markdown",
         "title": "README"},
        {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown",
         "title": "Agent guide"},
    ],
    "assets": assets,
    "renders": renders,
}
json.dump(coll, open(out / "bmng-2004" / "collection.json", "w"), indent=2, ensure_ascii=False)

readme = f"""# Blue Marble Next Generation monthly true-colour Earth, 2004 (500 m)

{description}

STAC collection: {BASE}/collection.json

## Files

| month | asset key | COG |
|---|---|---|
""" + "\n".join(
    f"| {m} 2004 | `2004-{i + 1:02d}` | {BASE}/bmng-2004-{i + 1:02d}-cog.tif |"
    for i, m in enumerate(MONTHS)) + f"""

Each COG is 86400 x 43200 pixels in EPSG:4326 (1/240 degree pixels), with red, green and blue
8-bit bands, JPEG compression and overviews.

## Show it on a map

TiTiler serves the COGs as map tiles. In MapLibre GL JS:

```js
const month = "07";  // 01 to 12
const cog = `{BASE}/bmng-2004-${{month}}-cog.tif`;
map.addSource("bluemarble", {{
  type: "raster",
  tiles: [`https://titiler.nrp-nautilus.io/cog/tiles/WebMercatorQuad/{{z}}/{{x}}/{{y}}.png?url=${{encodeURIComponent(cog)}}`],
  tileSize: 256,
  attribution: "NASA Earth Observatory"
}});
map.addLayer({{id: "bluemarble", type: "raster", source: "bluemarble"}});
```

To change with the seasons, add one source per month and crossfade their `raster-opacity`.

## Read it in Python

```python
import rasterio
from rasterio.windows import from_bounds
with rasterio.open("{BASE}/bmng-2004-01-cog.tif") as src:
    rgb = src.read(window=from_bounds(-125, 32, -114, 42, src.transform))  # California, January
```

## Licence and credit

NASA imagery is not subject to copyright in the United States
({TERMS}). NASA asks that anyone using or republishing Blue Marble Next Generation credit
"NASA Earth Observatory". Method: Stöckli et al. (2005), {METHOD}.

## Source files

Downloaded {access_date} from {PAGE}. NASA publishes no edition label for these files.

| month | file | bytes | SHA-256 |
|---|---|---|---|
""" + "\n".join(source_lines) + "\n"
open(out / "bmng-2004" / "README.md", "w").write(readme)

bucket_title = "Basemaps"
bucket = {
    "type": "Catalog",
    "stac_version": "1.1.0",
    "id": "basemaps",
    "title": bucket_title,
    "description": ("Imagery for drawing underneath map layers, such as seasonal satellite "
                    "mosaics. These are display products with no per-cell measurements."),
    "links": [
        {"rel": "self", "href": f"{S3}/{BUCKET}/catalog.json", "type": "application/json"},
        {"rel": "root", "href": ROOT, "type": "application/json"},
        {"rel": "parent", "href": ROOT, "type": "application/json"},
        {"rel": "child", "href": "./bmng-2004/collection.json", "type": "application/json",
         "title": coll["title"]},
        {"rel": "describedby", "href": "./README.md", "type": "text/markdown",
         "title": "README"},
        {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown",
         "title": "Agent guide"},
    ],
}
json.dump(bucket, open(out / "catalog.json", "w"), indent=2, ensure_ascii=False)
open(out / "README.md", "w").write(
    f"# {bucket_title}\n\n{bucket['description']}\n\n"
    f"- [{coll['title']}](./bmng-2004/README.md)\n")

root = json.load(open(root_json))
href = f"{S3}/{BUCKET}/catalog.json"
if not any(l.get("href") == href for l in root["links"]):
    root["links"].append({"rel": "child", "id": "basemaps", "href": href,
                          "type": "application/json", "title": bucket_title})
json.dump(root, open(out / "root.json", "w"), indent=2, ensure_ascii=False)
print("wrote", sorted(str(p.relative_to(out)) for p in out.rglob("*") if p.is_file()))
