#!/usr/bin/env python3
"""STAC for the MCD12Q2 v061 land surface phenology layers in public-phenology (#1186).

Run by publish-stac.yaml, which fetches this file at a pinned commit:

    gen_stac.py <sums-dir> <manifest-dir> <root.json> <out-dir>

<sums-dir>/<layer>.json is `cng-datasets checksums` of s3://public-phenology/mcd12q2-061/<layer>/
(every COG and hex file of the layer, with size, multihash and created time). <manifest-dir> is
raw/mcd12q2-061/manifest/ (one JSON per source granule: URL, bytes, SHA-256, access time), as
extract-wyoming.yaml wrote it. <root.json> is the live root catalog. Writes, under <out-dir>:

    catalog.json, README.md                          bucket node, id `phenology`
    mcd12q2-061/catalog.json, README.md              product node, id `phenology/mcd12q2-061`
    mcd12q2-061/<layer>/collection.json, README.md   one collection per layer
    root.json                                        the root with one child added
    thumbs.json                                      the TiTiler preview URL for each thumbnail
"""
import json
import sys
from pathlib import Path
from urllib.parse import quote

sums_dir, manifest_dir, root_json, out = sys.argv[1:]
out = Path(out)

S3 = "https://s3-west.nrp-nautilus.io"
BUCKET = "public-phenology"
PROD = "mcd12q2-061"
BASE = f"{S3}/{BUCKET}/{PROD}"
ROOT = f"{S3}/public-data/stac/catalog.json"
TITILER = "https://titiler.nrp-nautilus.io"
LANDING = "https://www.earthdata.nasa.gov/data/catalog/lpcloud-mcd12q2-061"
PRODUCT_PAGE = "https://lpdaac.usgs.gov/products/mcd12q2v061/"
DOI = "https://doi.org/10.5067/MODIS/MCD12Q2.061"
TERMS = "https://lpdaac.usgs.gov/data/data-citation-and-policies/"
YEARS = list(range(2001, 2026))
FIRST, LAST = YEARS[0], YEARS[-1]
BBOX = [-112.0, 40.5, -103.5, 45.5]
FILL = 32767
COG_TYPE = "image/tiff; application=geotiff; profile=cloud-optimized"

# Key, folder, value column, plain name, what the date marks, render stretch (2nd to 98th
# percentile of the hex values over all years, measured 2026-12-19, rounded out to 10 days).
DATES = [
    ("greenup", "greenup", "Green-up", "the day vegetation first reaches 15% of its seasonal greenness amplitude", (60, 160)),
    ("midgreenup", "midgreenup", "Mid-green-up", "the day greenness reaches 50% of its seasonal rise", (100, 180)),
    ("maturity", "maturity", "Maturity", "the day greenness reaches 90% of its seasonal rise", (120, 210)),
    ("peak", "peak", "Peak greenness", "the day greenness is at its seasonal maximum", (140, 230)),
    ("senescence", "senescence", "Senescence", "the day greenness has fallen 10% of its seasonal decline", (160, 250)),
    ("midgreendown", "midgreendown", "Mid-green-down", "the day greenness has fallen 50% of its seasonal decline", (180, 300)),
    ("dormancy", "dormancy", "Dormancy", "the day greenness has fallen 85% of its seasonal decline", (210, 340)),
]
QA_CLASSES = [(0, "Best", "1a9641"), (1, "Good", "a6d96a"), (2, "Fair", "fdae61"), (3, "Poor", "d7191c")]
NC_CLASSES = [(1, "One cycle", "4575b4"), (2, "Two cycles", "fdae61"), (3, "Three cycles", "d7191c")]
CATS = [
    ("qa-overall", "qa_overall", "Overall quality", QA_CLASSES,
     "Overall quality of the first vegetation cycle's dates in each pixel, as the producers grade "
     "it: 0 = best, 1 = good, 2 = fair, 3 = poor. The date layers here keep only pixels graded best "
     "or good."),
    ("numcycles", "numcycles", "Number of vegetation cycles", NC_CLASSES,
     "Number of vegetation cycles (green-up to dormancy) detected in the pixel during the year. "
     "The date layers describe the first cycle only."),
]

manifests = sorted((json.load(open(p)) for p in Path(manifest_dir).rglob("*.json")),
                   key=lambda m: m["granule"])
assert len(manifests) == 2 * len(YEARS), len(manifests)
accessed = sorted(m["accessed"] for m in manifests)
access_date = accessed[0][:10] if accessed[0][:10] == accessed[-1][:10] else \
    f"{accessed[0][:10]} to {accessed[-1][:10]}"
raw_total = sum(m["bytes"] for m in manifests)

CITATION = (
    "Friedl, M., Gray, J. and Sulla-Menashe, D. (2022). MODIS/Terra+Aqua Land Cover Dynamics "
    "Yearly L3 Global 500m SIN Grid V061. NASA EOSDIS Land Processes Distributed Active Archive "
    f"Center. {DOI}. Granules for tiles h09v04 and h10v04, {FIRST} to {LAST}, accessed "
    f"{access_date} from NASA Earthdata; reprojected and converted to cloud-optimized GeoTIFFs "
    "and H3 hexagons by the Boettiger Lab, UC Berkeley.")

FOOTPRINT = (
    "Coverage: the box from 112°W to 103.5°W and 40.5°N to 45.5°N, which holds all of Wyoming and "
    "edges of Idaho, Utah, Colorado, Nebraska, South Dakota and Montana. It is not clipped to the "
    "state, so a Wyoming-only statistic needs a Wyoming mask. The upstream product is global; this "
    "box, cut from MODIS tiles h09v04 and h10v04, is the only part published here so far." "\n\n"
    "Where MODIS detects no vegetation cycle in a year, the product leaves the pixel empty in every "
    "layer: it records no cycle count of zero. Sparse arid shrubland, such as the Red Desert, the "
    "Great Divide Basin and the Wind River and Bighorn basins, is mostly empty for that reason, as "
    "are water and bare ground. An empty cell therefore means no detected cycle or no data, and the "
    "two cannot be told apart from this product alone.")

DATE_NOTE = (
    "Each value is a day of the year counted from 1 January of the layer's year (1 = 1 January). "
    "A vegetation cycle can begin before 1 January or end after 31 December, so values of 0 or "
    "below fall in the previous year and values above 365 (366 in a leap year) in the next. "
    "Values describe the first vegetation cycle of the year. Pixels whose overall quality is "
    "graded fair or poor are left empty.")


def sums(layer):
    return json.load(open(Path(sums_dir) / f"{layer}.json"))["files"]


def file_fields(f):
    return {"file:size": f["file:size"], "file:checksum": f["file:checksum"]}


def cog_asset(key, href, title, desc, created, f, band):
    return {
        "href": href, "type": COG_TYPE, "title": title, "description": desc,
        "roles": ["data"], "created": created,
        "proj:code": "EPSG:4326", "proj:shape": [1200, 2040],
        "proj:transform": [1 / 240, 0, BBOX[0], 0, -1 / 240, BBOX[3]],
        "raster:bands": [band], **file_fields(f),
    }


def h3_cols(value_col, vtype, vdesc, values=None):
    v = {"name": value_col, "type": vtype, "description": vdesc}
    if values is not None:
        v["values"] = values
    return v


H8 = {"name": "h8", "type": "uint64",
      "description": "H3 cell at resolution 8 (about 0.7 km²), the native resolution and the catalog's universal join key."}
H0 = {"name": "h0", "type": "int64",
      "description": "H3 cell at resolution 0, the partition key for hive-partitioned reads."}
YEAR = {"name": "year", "type": "int64",
        "description": f"Year the value describes ({FIRST} to {LAST}), the outer hive partition key."}


def collection(key, title, description, assets, renders, columns, extra_ext=()):
    files = sums(key)
    hex_files = [k for k in files if k.startswith(f"{PROD}/{key}/hex/")]
    created = [a["created"] for a in assets.values() if "created" in a]
    return {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
            "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/render/v2.0.0/schema.json",
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/version/v1.2.0/schema.json",
            "https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json",
            "https://stac-extensions.github.io/storage/v2.0.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
            *extra_ext,
        ],
        "id": f"phenology/{PROD}/{key}",
        "title": title,
        "description": description,
        "version": "061",
        "license": "public-domain",
        "keywords": ["phenology", "MODIS", "MCD12Q2", "growing season", "vegetation", "NASA",
                     "Wyoming", "yearly"],
        "providers": [
            {"name": "NASA EOSDIS Land Processes DAAC (LP DAAC)", "roles": ["producer", "licensor"],
             "url": PRODUCT_PAGE},
            {"name": "Boettiger Lab, UC Berkeley", "roles": ["processor", "host"],
             "url": f"{BASE}/{key}/"},
        ],
        "extent": {
            "spatial": {"bbox": [BBOX]},
            "temporal": {"interval": [[f"{FIRST}-01-01T00:00:00Z", f"{LAST}-12-31T23:59:59Z"]]},
        },
        "sci:citation": CITATION,
        "sci:doi": "10.5067/MODIS/MCD12Q2.061",
        "created": min(created),
        "updated": max(created),
        "table:columns": columns,
        "partition:scheme": "hive",
        "partition:strategy": "h3",
        "partition:keys": [
            {"name": "year", "type": "int32", "description": "Year the values describe"},
            {"name": "h0", "type": "int64", "description": "H3 resolution-0 cell id"}],
        "partition:glob": f"s3://{BUCKET}/{PROD}/{key}/hex/year=*/h0=*/data_0.parquet",
        "partition:file_count": len(hex_files),
        "storage:schemes": {"nrp": {"type": "custom-s3", "platform": S3, "bucket": BUCKET}},
        "links": [
            {"rel": "self", "href": f"{BASE}/{key}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": TERMS, "type": "text/html",
             "title": "LP DAAC data citation and policies"},
            {"rel": "about", "href": PRODUCT_PAGE, "type": "text/html",
             "title": "MCD12Q2 v061 product page (LP DAAC)"},
            {"rel": "cite-as", "href": DOI, "type": "text/html", "title": "Friedl et al. (2022), MCD12Q2 v061"},
            {"rel": "via", "href": LANDING, "type": "text/html", "title": "Original source (NASA Earthdata)"},
            {"rel": "source", "href": LANDING, "type": "text/html",
             "title": "Granules read from NASA Earthdata Cloud with an Earthdata login"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": assets,
        "renders": renders,
    }


def hex_asset(key, value_col, title, desc, files, glob, cols, parents):
    hf = {k: v for k, v in files.items() if k.startswith(glob.split("*")[0].split("year=")[0])
          and k.endswith(".parquet") and ("/median/" in glob) == ("/median/" in k)}
    assert hf, glob
    return {
        "href": f"{S3}/{BUCKET}/{glob}", "type": "application/vnd.apache.parquet",
        "title": title, "description": desc, "roles": ["data"],
        "created": max(v["created"] for v in hf.values()),
        "h3:native_resolution": 8, "h3:parent_resolutions": parents,
        **({"table:columns": cols} if cols else {}),
    }


thumbs, params, children = {}, {}, []
for key, col, name, marks, (lo, hi) in DATES:
    files = sums(key)
    assets, renders = {}, {}
    band = {"name": col, "data_type": "int16", "nodata": FILL, "unit": "day of year",
            "spatial_resolution": 463}
    for y in YEARS:
        k = f"{PROD}/{key}/{key}-{y}-cog.tif"
        ak = f"{key}-{y}-cog"
        assets[ak] = cog_asset(
            ak, f"{S3}/{BUCKET}/{k}", f"{name} date, {y} (COG)",
            f"{name} date of {y} at about 500 m, as a day of the year counted from 1 January {y}. "
            f"Empty pixels (value {FILL}) had no cycle or fair or poor quality.",
            files[k]["created"], files[k], band)
        assets[ak]["start_datetime"] = f"{y}-01-01T00:00:00Z"
        assets[ak]["end_datetime"] = f"{y}-12-31T23:59:59Z"
        renders[f"{key}-{y}"] = {"title": f"{name} date, {y}", "assets": [ak],
                                 "colormap_name": "viridis", "rescale": [[lo, hi]], "nodata": FILL}
    mk = f"{PROD}/{key}/{key}-median-{FIRST}-{LAST}-cog.tif"
    mak = f"{key}-median-cog"
    mband = dict(band, name=f"{col}_median")
    assets[mak] = cog_asset(
        mak, f"{S3}/{BUCKET}/{mk}", f"{name} date, median {FIRST} to {LAST} (COG)",
        f"Each pixel's median {name.lower()} date across {FIRST} to {LAST}, over the years with a "
        "good-quality value, as a day of the year counted from 1 January and rounded to the "
        f"nearest day. This is the typical timing; the yearly layers show how it varies.",
        files[mk]["created"], files[mk], mband)
    renders[f"{key}-median"] = {"title": f"{name} date, median {FIRST} to {LAST}", "assets": [mak],
                                "colormap_name": "viridis", "rescale": [[lo, hi]], "nodata": FILL}
    vdesc = (f"{name} date: {marks}, as a day of the year counted from 1 January of the year "
             "(1 = 1 January; 0 or below is in the previous year, above 365 in the next). On the "
             "hexagons it is the mean over the 500 m pixels in the cell.")
    mdesc = (f"Median {name.lower()} date across {FIRST} to {LAST}, as a day of the year counted "
             "from 1 January. On the hexagons it is the mean, over the 500 m pixels in the cell, of "
             "each pixel's median across the years.")
    assets[f"{key}-hex"] = hex_asset(
        key, col, f"{name} date by H3 cell, yearly {FIRST} to {LAST}",
        f"One row per year and H3 resolution-8 cell with at least one good-quality pixel: the mean "
        f"{name.lower()} date of the 500 m pixels in the cell. Cells of fair or poor quality have no "
        "row for that year. Partitioned by year, then by resolution-0 cell. Averaging across cells "
        "gives a typical date; weight by cell area when cells span a wide range of latitude.",
        files, f"{PROD}/{key}/hex/year=*/h0=*/data_0.parquet",
        [{"name": col, "type": "double"}, {"name": "h8", "type": "uint64"},
         {"name": "h0", "type": "int64"}, {"name": "year", "type": "int64"}], [0])
    assets[f"{key}-median-hex"] = hex_asset(
        key, f"{col}_median", f"{name} date by H3 cell, median {FIRST} to {LAST}",
        f"One row per H3 resolution-8 cell: the median {name.lower()} date across {FIRST} to "
        f"{LAST}, averaged over the cell's 500 m pixels. Partitioned by resolution-0 cell.",
        files, f"{PROD}/{key}/median/hex/h0=*/data_0.parquet",
        [{"name": f"{col}_median", "type": "double"}, {"name": "h8", "type": "uint64"},
         {"name": "h0", "type": "int64"}], [0])
    cols = [h3_cols(col, "double", vdesc), h3_cols(f"{col}_median", "double", mdesc), H8, H0, YEAR]
    title = f"MODIS {name.lower()} date, yearly {FIRST} to {LAST} (Wyoming and surrounding area, 500 m)"
    description = (
        f"The yearly {name.lower()} date from NASA's MODIS land surface phenology product "
        f"(MCD12Q2, version 6.1): {marks}, mapped at about 500 m for every year from {FIRST} to "
        f"{LAST}. Earlier dates in spring, or later dates in autumn, show where and when the "
        "growing season shifts from year to year. A median across all years gives the typical "
        "date.\n\n"
        f"{FOOTPRINT}\n\n{DATE_NOTE}\n\n"
        "There is one cloud-optimized GeoTIFF per year and one for the median, and the same values "
        "as H3 hexagons at resolution 8 (yearly, and median). The hexagon value is the mean of the "
        "pixels in each cell. The pixel quality grades and the number of cycles per year are the "
        "sibling collections qa-overall and numcycles.\n\n"
        "NASA data distributed by LP DAAC carry no restrictions on reuse, sale or redistribution; "
        "LP DAAC asks that the product be cited by its DOI.\n\n"
        f"Source: {len(manifests)} HDF4 granules ({raw_total:,} bytes in all) for tiles h09v04 and "
        f"h10v04, {FIRST} to {LAST}, read from NASA Earthdata Cloud {access_date}. The version label "
        "is upstream's (collection 061). The README lists every granule with its size and SHA-256.")
    coll = collection(key, title, description, assets, renders, cols)
    children.append((key, title))
    params[key] = f"colormap_name=viridis&rescale={lo},{hi}&nodata={FILL}"
    thumbs[key] = f"{TITILER}/cog/preview.png?url={quote(assets[mak]['href'], safe='')}&{params[key]}&max_size=512"
    (out / PROD / key).mkdir(parents=True, exist_ok=True)
    json.dump(coll, open(out / PROD / key / "collection.json", "w"), indent=2, ensure_ascii=False)

for key, col, name, classes, meaning in CATS:
    files = sums(key)
    assets, renders = {}, {}
    cmap = {str(v): f"#{c}" for v, _, c in classes}
    band = {"name": col, "data_type": "int16", "nodata": FILL, "spatial_resolution": 463,
            "classification:classes": [
                {"value": v, "name": n.lower().replace(" ", "-"), "title": n, "description": n,
                 "color_hint": c}
                for v, n, c in classes]}
    for y in YEARS:
        k = f"{PROD}/{key}/{key}-{y}-cog.tif"
        ak = f"{key}-{y}-cog"
        assets[ak] = cog_asset(ak, f"{S3}/{BUCKET}/{k}", f"{name}, {y} (COG)",
                               f"{name} of each pixel in {y}, at about 500 m. {meaning}",
                               files[k]["created"], files[k], band)
        assets[ak]["start_datetime"] = f"{y}-01-01T00:00:00Z"
        assets[ak]["end_datetime"] = f"{y}-12-31T23:59:59Z"
        renders[f"{key}-{y}"] = {"title": f"{name}, {y}", "assets": [ak], "resampling": "nearest",
                                 "colormap": cmap, "nodata": FILL}
    codes = ", ".join(f"{v}={n}" for v, n, _ in classes)
    assets[f"{key}-hex"] = hex_asset(
        key, col, f"{name} by H3 cell, yearly {FIRST} to {LAST}",
        f"One row per year and H3 resolution-8 cell: the most common value among the 500 m pixels "
        "in the cell. Partitioned by year, then by resolution-0 cell. The value is a code, so count "
        "cells by code rather than averaging it.",
        files, f"{PROD}/{key}/hex/year=*/h0=*/data_0.parquet",
        None, [0])
    cols = [h3_cols(col, "int64", f"{meaning} Values: {codes}. On the hexagons it is the most "
                                   "common value among the cell's pixels.",
                    [v for v, _, _ in classes]), H8, H0, YEAR]
    title = f"MODIS phenology {name.lower()}, yearly {FIRST} to {LAST} (Wyoming and surrounding area, 500 m)"
    description = (
        f"{meaning} From NASA's MODIS land surface phenology product (MCD12Q2, version 6.1), at "
        f"about 500 m for every year from {FIRST} to {LAST}. It accompanies the seven phenology "
        "date collections beside it (green-up to dormancy).\n\n"
        f"{FOOTPRINT}\n\n"
        f"Values: {codes}; pixels with no value hold {FILL}. There is one cloud-optimized GeoTIFF "
        "per year, with its classes and colours, and the same values as H3 hexagons at resolution "
        "8, where each cell holds the most common value among its pixels.\n\n"
        "NASA data distributed by LP DAAC carry no restrictions on reuse, sale or redistribution; "
        "LP DAAC asks that the product be cited by its DOI.\n\n"
        f"Source: {len(manifests)} HDF4 granules ({raw_total:,} bytes in all) for tiles h09v04 and "
        f"h10v04, {FIRST} to {LAST}, read from NASA Earthdata Cloud {access_date}. The version label "
        "is upstream's (collection 061). The README lists every granule with its size and SHA-256.")
    coll = collection(key, title, description, assets, renders, cols,
                      ["https://stac-extensions.github.io/classification/v2.0.0/schema.json"])
    children.append((key, title))
    last = assets[f"{key}-{LAST}-cog"]["href"]
    params[key] = f"colormap={quote(json.dumps(cmap), safe='')}&nodata={FILL}"
    thumbs[key] = f"{TITILER}/cog/preview.png?url={quote(last, safe='')}&{params[key]}&max_size=512"
    (out / PROD / key).mkdir(parents=True, exist_ok=True)
    json.dump(coll, open(out / PROD / key / "collection.json", "w"), indent=2, ensure_ascii=False)

# README per layer.
granule_rows = "\n".join(
    f"| `{m['granule']}` | {m['bytes']:,} | `{m['sha256']}` | {m['accessed'][:10]} |" for m in manifests)
for key, title in children:
    coll = json.load(open(out / PROD / key / "collection.json"))
    col = coll["table:columns"][0]["name"]
    median = f"{key}-median-hex" in coll["assets"]
    src = f"read_parquet('s3://{BUCKET}/{PROD}/{key}/hex/year=*/h0=*/data_0.parquet', hive_partitioning = true)"
    sql = (f"-- the mean date per year over the whole box\nSELECT year, round(avg({col}), 1) AS mean_{col}, "
           f"count(*) AS cells\nFROM {src}\nGROUP BY year ORDER BY year;") if median else (
           f"-- cells per code and year (the value is a code, so count it, do not average it)\n"
           f"SELECT year, {col}, count(*) AS cells\nFROM {src}\nGROUP BY ALL ORDER BY year, {col};")
    readme = f"""# {title}

{coll['description']}

STAC collection: {BASE}/{key}/collection.json

## Files

- Yearly COGs: `{BASE}/{key}/{key}-<year>-cog.tif`, {FIRST} to {LAST}
""" + (f"- Median COG: `{BASE}/{key}/{key}-median-{FIRST}-{LAST}-cog.tif`\n" if median else "") + f"""- Yearly hexagons: `s3://{BUCKET}/{PROD}/{key}/hex/year=<year>/h0=<cell>/data_0.parquet`
""" + (f"- Median hexagons: `s3://{BUCKET}/{PROD}/{key}/median/hex/h0=<cell>/data_0.parquet`\n" if median else "") + f"""
The COGs are 2040 x 1200 pixels in EPSG:4326 (1/240 degree), Int16 with nodata {FILL}, resampled
from the MODIS sinusoidal grid by nearest neighbour so no values are blended.

## Query it with DuckDB

```sql
INSTALL httpfs; LOAD httpfs; INSTALL h3 FROM community; LOAD h3;
SET s3_endpoint = 's3-west.nrp-nautilus.io'; SET s3_url_style = 'path';
{sql}
```

## Show it on a map

TiTiler serves the COGs as map tiles. In MapLibre GL JS:

```js
const cog = "{BASE}/{key}/{key}-{LAST}-cog.tif";
map.addSource("{key}", {{
  type: "raster", tileSize: 256,
  tiles: [`{TITILER}/cog/tiles/WebMercatorQuad/{{z}}/{{x}}/{{y}}.png?url=${{encodeURIComponent(cog)}}&{params[key]}`],
  attribution: "NASA LP DAAC, MCD12Q2 v061"
}});
map.addLayer({{id: "{key}", type: "raster", source: "{key}"}});
```

## Licence and citation

NASA data distributed by LP DAAC carry no restrictions on reuse, sale or redistribution
({TERMS}). Cite as:

{CITATION}

## Source granules

Read from NASA Earthdata Cloud with an Earthdata login. Pixel values are band 1 (the first
vegetation cycle) of each layer; dates are converted from days since 1970-01-01 to days since
1 January of the product year.

| granule | bytes | SHA-256 | accessed |
|---|---|---|---|
{granule_rows}
"""
    open(out / PROD / key / "README.md", "w").write(readme)

prod_title = f"MODIS land surface phenology (MCD12Q2 v061), {FIRST} to {LAST}"
prod_desc = (
    "NASA's MODIS land surface phenology product: for each year and each 500 m pixel, the dates "
    "vegetation greens up, matures, peaks, declines and goes dormant, with a quality grade and the "
    f"number of vegetation cycles. One collection per layer, each with yearly and median maps and "
    f"H3 hexagons at resolution 8.\n\n{FOOTPRINT}")
prod = {
    "type": "Catalog", "stac_version": "1.1.0", "id": f"phenology/{PROD}",
    "title": prod_title, "description": prod_desc,
    "links": [
        {"rel": "self", "href": f"{BASE}/catalog.json", "type": "application/json"},
        {"rel": "root", "href": ROOT, "type": "application/json"},
        {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
        *[{"rel": "child", "href": f"./{k}/collection.json", "type": "application/json", "title": t}
          for k, t in children],
        {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
        {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
    ],
}
json.dump(prod, open(out / PROD / "catalog.json", "w"), indent=2, ensure_ascii=False)
open(out / PROD / "README.md", "w").write(
    f"# {prod_title}\n\n{prod_desc}\n\n" + "\n".join(f"- [{t}](./{k}/README.md)" for k, t in children)
    + f"\n\nCite as: {CITATION}\n")

bucket_title = "Phenology"
bucket = {
    "type": "Catalog", "stac_version": "1.1.0", "id": "phenology", "title": bucket_title,
    "description": "The timing of seasonal vegetation events, such as spring green-up and autumn "
                   "dormancy, mapped from satellite imagery.",
    "links": [
        {"rel": "self", "href": f"{S3}/{BUCKET}/catalog.json", "type": "application/json"},
        {"rel": "root", "href": ROOT, "type": "application/json"},
        {"rel": "parent", "href": ROOT, "type": "application/json"},
        {"rel": "child", "href": f"./{PROD}/catalog.json", "type": "application/json", "title": prod_title},
        {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
        {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
    ],
}
json.dump(bucket, open(out / "catalog.json", "w"), indent=2, ensure_ascii=False)
open(out / "README.md", "w").write(
    f"# {bucket_title}\n\n{bucket['description']}\n\n- [{prod_title}](./{PROD}/README.md)\n")

root = json.load(open(root_json))
href = f"{S3}/{BUCKET}/catalog.json"
if not any(l.get("href") == href for l in root["links"]):
    root["links"].append({"rel": "child", "id": "phenology", "href": href,
                          "type": "application/json", "title": bucket_title})
json.dump(root, open(out / "root.json", "w"), indent=2, ensure_ascii=False)
json.dump(thumbs, open(out / "thumbs.json", "w"), indent=2)
print("wrote", sorted(str(p.relative_to(out)) for p in out.rglob("*") if p.is_file()))
