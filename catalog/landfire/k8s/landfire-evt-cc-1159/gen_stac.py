#!/usr/bin/env python3
"""Write the six landfire-{2016,2022,2023}-{evt,cc} collections, their READMEs, and the
public-landfire catalog with a child link for each (#1159).

    gen_stac.py <measured.json> <cog-info.json> <legends dir> <live catalog.json> <out dir>

measured.json   committed beside this file: provenance of each staged zip and the value set
                measured over each source raster by stage-raw.yaml (fill codes, real codes).
cog-info.json   written by the publish job from the published COGs: {name: {size, sha256, bbox}}.
legends dir     <dir>/<name>.csv, the class table shipped in each zip (copied from raw/ by the job).
live catalog    the bucket's catalog.json as it is now; children are appended, nothing removed.

Same shape as the live landfire-2024-evt and landfire-2024-cc collections. Writes to <out
dir> only; the job guards and uploads (AGENTS.md Hard Boundary 1).
"""
import csv
import json
import pathlib
import re
import sys
import unicodedata
from datetime import datetime, timezone

BUCKET = "public-landfire"
BASE = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
LANDING = "https://landfire.gov/data/FullExtentDownloads"
CITATION = "https://landfire.gov/data/citation"
EXT = [
    "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
    "https://stac-extensions.github.io/table/v1.2.0/schema.json",
    "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
    "https://stac-extensions.github.io/version/v1.2.0/schema.json",
    "https://stac-extensions.github.io/render/v2.0.0/schema.json",
    "https://stac-extensions.github.io/file/v2.1.0/schema.json",
]
CLASSIFICATION = "https://stac-extensions.github.io/classification/v2.0.0/schema.json"
RELEASE = {  # README_LF.txt, shipped in every zip
    2016: "the LF 2016 Remap, version 2.0.0, a new national base map",
    2022: "the LF 2022 Update, version 2.3.0, the third update to the LF 2016 Remap",
    2023: "the LF 2023 Update, version 2.4.0, the fourth update to the LF 2016 Remap",
}
LABEL = {2016: "LANDFIRE 2016 Remap", 2022: "LANDFIRE 2022", 2023: "LANDFIRE 2023"}
NAMES = {"evt": "Existing Vegetation Type", "cc": "Forest Canopy Cover"}


def slug(s):
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode()
    return re.sub(r"[^0-9a-z]+", "-", s.lower()).strip("-")


def codes(vs):
    return ", ".join(str(v) for v in vs)


def classes(legend_csv, present):
    """Classification v2 classes for the codes present in the raster, named from the shipped
    legend; fill codes never appear (they are not in `present`). Same naming rule as
    landfire-2024/make-stac.py: title is the label, name its slug, `-<value>` on a repeat."""
    rows = {int(r["VALUE"]): r for r in csv.DictReader(open(legend_csv, encoding="utf-8-sig"))}
    missing = [v for v in present if v not in rows]
    if missing:
        sys.exit(f"{legend_csv}: codes in the raster but not the legend: {missing[:20]}")
    labels = [rows[v]["EVT_NAME"] for v in present]
    slugs = [slug(x) for x in labels]
    out, taken = [], set()
    for v, label, s in zip(present, labels, slugs):
        if not s or slugs.count(s) > 1 or s in taken:
            s = f"{s}-{v}".strip("-")
        taken.add(s)
        r = rows[v]
        out.append({"value": v, "name": s, "title": label, "description": label,
                    "color_hint": "%02X%02X%02X" % (int(r["R"]), int(r["G"]), int(r["B"]))})
    return out


def h3_columns(first):
    return [
        first,
        {"name": "h10", "type": "uint64", "description": "H3 cell ID at resolution 10 (native resolution)."},
        {"name": "h9", "type": "uint64", "description": "H3 cell ID at resolution 9 (parent)."},
        {"name": "h8", "type": "uint64", "description": "H3 cell ID at resolution 8 (parent; catalog universal join key)."},
        {"name": "h0", "type": "int64", "description": "H3 cell ID at resolution 0 (hive partition key)."},
    ]


def collection(name, m, cog, legend, now):
    y, prod = m["year"], m["product"].lower()
    full = NAMES[prod]
    title = f"{LABEL[y]} {full} (CONUS, 30 m)"
    d = f"{BASE}/{name}"
    fills = m["fill_codes"]
    zipname = m["staged"].rsplit("/", 1)[1]
    prov = (f"Source archive {zipname}, downloaded from the LANDFIRE Full Extent Downloads page on "
            f"{m['accessed'][:10]} (last modified upstream {m['last_modified']}; {m['size']:,} bytes, "
            f"SHA-256 {m['sha256']}).")
    hexpath = f"{d}/hex/h0=*/data_0.parquet"
    if prod == "evt":
        present = m["values"]
        cls = classes(legend, present)
        desc = (
            f"Existing Vegetation Type names the plant community occupying each 30 metre pixel, drawn "
            f"from LANDFIRE's national vocabulary of ecological systems and land use types. "
            f"{len(present)} types occur in this release. The shipped legend also carries lifeform and "
            f"physiognomy groupings (EVT_LF, EVT_PHYS) that roll types up to tree, shrub, herb or "
            f"non-vegetated.\n\n"
            f"This is {RELEASE[y]}, covering the conterminous United States on a NAD83 Albers grid, "
            f"reprojected here to WGS84. Other LANDFIRE releases of this layer are published beside it in "
            f"this catalog, so the vegetation before a given year can be read from the release preceding "
            f"it. Codes share one vocabulary across releases.\n\n"
            f"{prov} Fill codes were measured from the full source raster: this release carries "
            f"{codes(fills)} as fill. They are not listed as classes, so they draw transparent. "
            f"-9999 is the COG's declared NoData.\n\n"
            f"Available as a cloud-optimized GeoTIFF and as an H3 hex table at resolution 10 giving the "
            f"dominant type in each cell.")
        cog_desc = (f"{LABEL[y]} {full}, conterminous United States, 30 metres, reprojected to WGS84 with "
                    f"nearest-neighbour resampling. Fill codes {codes(fills)} are not classes; -9999 is the "
                    f"declared NoData.")
        hex_desc = (
            f"Dominant-class (mode reducer) H3 hex of {LABEL[y]} {full} at resolution 10, one row per "
            f"cell, hive-partitioned by h0. Each cell takes the type covering the largest share of it, so "
            f"the mix within a cell is not kept. A cell holds roughly 17 source pixels, so where stands are "
            f"large relative to the cell the dominant type tracks the true distribution closely; absolute "
            f"acreage of rare or interspersed types needs the COG. Fill codes -9999 and 32767 are excluded, "
            f"and cells with no valid pixel are not written, so partitions are sparse.")
        band = {"name": "evt", "data_type": "int16", "nodata": -9999, "classification:classes": cls}
        col = {"name": "evt", "type": "int16",
               "description": f"{LABEL[y]} Existing Vegetation Type class code. Names and the published colour "
                              f"for every code are in the classification classes on the COG asset of this "
                              f"collection.",
               "values": present}
        render = {"title": title, "assets": ["evt-cog"], "resampling": "nearest", "nodata": -9999,
                  "colormap": {str(c["value"]): "#" + c["color_hint"] for c in cls}}
        hex_title = f"{full} {y}, H3 resolution 10, dominant class"
        keywords = ["LANDFIRE", "vegetation", "fire", "wildfire", "CONUS", full]
    else:
        lo, hi = min(m["values"]), max(m["values"])
        nf = m["nonforest_pct_of_valid"]
        desc = (
            f"Forest Canopy Cover is the percentage of ground covered by the vertical projection of tree "
            f"canopy. The stored value is already in percent. Values run from {lo} to {hi} in steps of 10: "
            f"each is the midpoint of a 10 percent class, so 15 stands for 10 to under 20 percent. There is "
            f"no class below 10 percent, so sparse woodland falls into the non-forested value 0.\n\n"
            f"Pixel value 0 marks land that is not forested, {nf} percent of valid pixels in this release. "
            f"It is a category rather than a measurement, so it is left out of the hex table along with the "
            f"fill codes: every hex cell describes forested ground, and a mean over the hex table is a mean "
            f"over forest, not over all land.\n\n"
            f"This is {RELEASE[y]}, covering the conterminous United States, reprojected from NAD83 Albers "
            f"to WGS84. Other LANDFIRE releases of this layer are published beside it in this catalog, so "
            f"canopy cover before a given year can be read from the release preceding it.\n\n"
            f"{prov} Fill codes measured from the full source raster: {codes(fills)}. -9999 is the COG's "
            f"declared NoData.\n\n"
            f"Available as a cloud-optimized GeoTIFF and as an H3 hex table at resolution 10.")
        cog_desc = (f"{LABEL[y]} {full}, conterminous United States, 30 metres, reprojected to WGS84 with "
                    f"nearest-neighbour resampling. Unlike the hex table this keeps every pixel, including the "
                    f"non-forested value 0 and the fill codes {codes(fills)}, so a reader of the raster must "
                    f"exclude them. Values are in percent.")
        hex_desc = (
            f"Area-weighted mean (mean reducer) H3 hex of {LABEL[y]} {full} at resolution 10, one row per "
            f"cell, hive-partitioned by h0. Each cell carries the mean of the forested source pixels in it, "
            f"in percent, so combining cells means averaging again rather than adding. Cells whose pixels "
            f"are all non-forested or fill are not written, so the table covers forested ground only. The "
            f"non-forested value 0 and fill codes -9999 and 32767 are excluded.")
        band = {"name": "cc", "data_type": "int16", "nodata": -9999, "unit": "percent"}
        col = {"name": "cc", "type": "double",
               "description": f"{LABEL[y]} Forest Canopy Cover as an area-weighted mean of the forested source "
                              f"pixels in the cell, in percent."}
        render = {"title": title, "assets": ["cc-cog"], "colormap_name": "viridis", "rescale": [[0, 100]],
                  "nodata": -9999}
        hex_title = f"{full} {y}, H3 resolution 10, area-weighted mean"
        keywords = ["LANDFIRE", "fuels", "canopy", "fire", "wildfire", "CONUS", full]

    version = m["version"]
    return {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": EXT + ([CLASSIFICATION] if prod == "evt" else []),
        "id": f"landfire/{name}",
        "title": title,
        "version": version,
        "description": desc,
        "license": "public-domain",
        "keywords": keywords,
        "sci:citation": (f"LANDFIRE, {full} Layer, LANDFIRE {version}, U.S. Department of the Interior, "
                         f"Geological Survey, and U.S. Department of Agriculture, Forest Service. Accessed "
                         f"{m['accessed'][:10]} at {LANDING}."),
        "extent": {"spatial": {"bbox": [cog["bbox"]]},
                   "temporal": {"interval": [[f"{y}-01-01T00:00:00Z", f"{y}-12-31T23:59:59Z"]]}},
        "providers": [
            {"name": "LANDFIRE (USGS EROS and USDA Forest Service)", "roles": ["producer", "licensor"],
             "url": "https://landfire.gov"},
            {"name": "Boettiger Lab (cng-datasets H3 processing)", "roles": ["processor", "host"],
             "url": f"{d}/"},
        ],
        "links": [
            {"rel": "self", "href": f"{d}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "about", "href": LANDING, "type": "text/html", "title": "LANDFIRE full-extent downloads"},
            {"rel": "license", "href": CITATION, "type": "text/html", "title": "LANDFIRE data citation and use"},
            {"rel": "via", "href": LANDING, "type": "text/html", "title": "Original source"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            f"{prod}-cog": {
                "href": f"{d}/{name}-cog.tif",
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "title": f"{title} (WGS84 COG)",
                "description": cog_desc,
                "roles": ["data"],
                "raster:bands": [band],
                "file:size": cog["size"],
                "file:checksum": "1220" + cog["sha256"],
            },
            f"{prod}-hex": {
                "href": hexpath,
                "type": "application/x-parquet",
                "title": hex_title,
                "description": hex_desc,
                "roles": ["data"],
                "h3:native_resolution": 10,
                "h3:parent_resolutions": [9, 8, 0],
            },
        },
        "table:columns": h3_columns(col),
        "renders": {prod: render},
        "updated": now,
    }


def readme(c, name, prod):
    hexhref = c["assets"][f"{prod}-hex"]["href"].replace("https://s3-west.nrp-nautilus.io/", "s3://")
    cog = c["assets"][f"{prod}-cog"]["href"]
    rows = "\n".join(f"| {a['title']} | {a['type'].split(';')[0]} | `{a['href'].replace('https://s3-west.nrp-nautilus.io/', 's3://')}` |"
                     for a in c["assets"].values())
    prov = [p for p in c["providers"]]
    return f"""# {c['title']}

{c['description']}

## Files

| Asset | Format | Location |
|---|---|---|
{rows}

## Usage

DuckDB, reading the hex partitions over S3 (anonymous, path-style):

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET nrp (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT * FROM read_parquet('{hexhref}', hive_partitioning = true) LIMIT 10;
```

The COG can be drawn as map tiles by any COG tiler, for example TiTiler:

```
https://titiler.nrp-nautilus.io/cog/tiles/WebMercatorQuad/{{z}}/{{x}}/{{y}}?url={cog}
```

## License

`public-domain`. Terms: {CITATION}

## Source

Cite as: {c['sci:citation']}

{chr(10).join(f"- {p['name']} ({', '.join(p['roles'])}): {p['url']}" for p in prov)}
- about: {LANDING}

## Metadata

STAC: {BASE}/{name}/collection.json
"""


def main():
    measured, coginfo, legends, live_cat, out = sys.argv[1:6]
    measured = json.load(open(measured))
    coginfo = json.load(open(coginfo))
    out = pathlib.Path(out)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cat = json.load(open(live_cat))
    have = {l["href"] for l in cat["links"] if l.get("rel") == "child"}
    for name, m in measured.items():
        prod = m["product"].lower()
        c = collection(name, m, coginfo[name], pathlib.Path(legends) / f"{name}.csv", now)
        (out / name).mkdir(parents=True, exist_ok=True)
        (out / name / "collection.json").write_text(json.dumps(c, indent=2) + "\n")
        (out / name / "README.md").write_text(readme(c, name, prod))
        href = f"./{name}/collection.json"
        if href not in have:
            cat["links"].append({"rel": "child", "id": name, "href": href, "type": "application/json",
                                 "title": c["title"]})
    (out / "catalog.json").write_text(json.dumps(cat, indent=2) + "\n")
    print("wrote", ", ".join(measured))


if __name__ == "__main__":
    main()
