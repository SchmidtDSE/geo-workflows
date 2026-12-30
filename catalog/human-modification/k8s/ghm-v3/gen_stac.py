#!/usr/bin/env python3
"""Write the public-human-modification STAC tree for Global Human Modification v3 (#1178).

    gen_stac.py --out /tmp/out [--measured measured.json]

Writes files under <out>/<bucket key>, for a publish job to guard and upload (AGENTS.md Hard
Boundary 1: this repo holds no STAC JSON or README). Run it inside that job: it reads the live
bucket and each build's <dataset>.checksums.json and <dataset>.render.json over HTTPS.

The bucket root used to BE the 2016 gHM collection. Carl chose (2026-12-16, #1178) to promote it:

    catalog.json                         id human-modification        (new; was collection.json)
    ghm/collection.json                  id human-modification/ghm    (the 2016 collection, moved)
    ghm-v3/catalog.json                  id human-modification/ghm-v3
    ghm-v3/{change,static}/catalog.json  one per series
    ghm-v3/{change,static}/<code>/collection.json   18 leaf collections, one per threat layer

The 2016 collection is fetched and patched (id, self, parent, README path), never rewritten, so
fields this script does not model survive. Its data does not move.
"""
import argparse, json, os, urllib.request

BUCKET = "public-human-modification"
BASE = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
NODE = BUCKET.removeprefix("public-")

ZENODO_CHANGE = "https://doi.org/10.5281/zenodo.14449495"
ZENODO_STATIC = "https://doi.org/10.5281/zenodo.14502573"
PAPER = "https://doi.org/10.1038/s41597-025-04892-2"
CITATION = ("Theobald, D. M., Oakleaf, J. R., Moncrieff, G., Voigt, M., Kiesecker, J., and "
            "Kennedy, C. M. (2025). Global extent and change in human modification of terrestrial "
            "ecosystems from 1990 to 2022. Scientific Data 12, 489. "
            "https://doi.org/10.1038/s41597-025-04892-2")
# When the raw was pulled from Zenodo and staged to raw/ghm-v3/ (#417): unrecoverable later.
ACCESSED = "2026-12-16"
# Upstream's own edition label: every file is named HMv20240801_*.
EDITION = "HMv20240801"

EXT = [
    "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
    "https://stac-extensions.github.io/table/v1.2.0/schema.json",
    "https://stac-extensions.github.io/render/v2.0.0/schema.json",
    "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
    "https://stac-extensions.github.io/version/v1.2.0/schema.json",
    "https://stac-extensions.github.io/file/v2.1.0/schema.json",
    "https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json",
    "https://stac-extensions.github.io/storage/v2.0.0/schema.json",
    "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
]

# (code, hex value column, title, what the layer measures). Classes are the IUCN threat
# taxonomy upstream aggregates its stressors into; names follow the Zenodo record.
LAYERS = [
    ("aa", "ghm", "all threats combined",
     "the overall human modification index, combining every threat class below"),
    ("ag", "agriculture", "agriculture",
     "modification from agriculture: croplands, pasture and livestock"),
    ("bu", "built", "residential, commercial and recreation areas",
     "modification from built-up land: residential, commercial and recreation areas"),
    ("ex", "energy_mining", "energy production and mining",
     "modification from energy production and mining"),
    ("fr", "biological_resource_use", "biological resource use",
     "modification from biological resource use, such as logging and wood harvesting"),
    ("hi", "human_intrusion", "human intrusion",
     "modification from human intrusion and disturbance"),
    ("ns", "natural_systems", "natural systems modification",
     "modification from changes to natural systems, such as dams and water management"),
    ("po", "pollution", "pollution", "modification from pollution"),
    ("ti", "transportation", "transportation and service corridors",
     "modification from transportation and service corridors: roads, railways, power lines and "
     "pipelines"),
]
SERIES = {
    "change": dict(years=[1990, 1995, 2000, 2005, 2010, 2015, 2020], zenodo=ZENODO_CHANGE,
                   title="1990 to 2020", src="HMv20240801_{year}c_{L}.tif"),
    "static": dict(years=[2022], zenodo=ZENODO_STATIC, title="2022 snapshot",
                   src="HMv20240801_{year}s_{L}_300.tif"),
}
MISSING = {("change", "po"): [2015]}  # upstream ships no 2015 pollution layer

COMPARE = (
    "**The 1990 to 2020 series and the 2022 snapshot are different products.** The series was "
    "built with the same inputs and methods for every year, so differences between its years "
    "measure change. The 2022 snapshot uses newer satellite and land-cover inputs, and its "
    "authors advise against comparing it quantitatively with the series: a difference between "
    "2022 and 2020 mixes real change with the change of inputs.")

MEAN_NOTE = (
    "Each cell holds the coverage-weighted mean of the source 300 m pixels it covers. The index "
    "is an intensity between 0 and 1, so combine cells with an average, weighted by area when "
    "the cells differ in size:\n\n"
    "```sql\n"
    "-- mean modification over a set of cells\n"
    "SELECT AVG({col}) FROM read_parquet('{glob}') WHERE year = {year};\n"
    "-- a sum of the index has no meaning\n"
    "```")


def get(url, default=None):
    try:
        with urllib.request.urlopen(url) as r:
            return json.load(r)
    except Exception:
        if default is not None:
            return default
        raise


def link(rel, href, title=None, typ="application/json"):
    out = {"rel": rel, "href": href, "type": typ}
    if title:
        out["title"] = title
    return out


def nav(path, parent="../catalog.json"):
    return [link("self", f"{BASE}/{path}"), link("root", ROOT), link("parent", parent),
            link("describedby", "./README.md", typ="text/markdown"),
            link("agents", "./AGENTS.md", typ="text/markdown")]


def write(out, key, obj):
    p = os.path.join(out, BUCKET, key)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        if isinstance(obj, str):
            f.write(obj)
        else:
            json.dump(obj, f, indent=2, ensure_ascii=False)
            f.write("\n")


def catalog(cid, path, title, desc, children, parent="../catalog.json"):
    return {"type": "Catalog", "stac_version": "1.1.0",
            "stac_extensions": ["https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json"],
            "id": cid, "title": title,
            "description": desc,
            "links": nav(path, parent) + [link("child", h, t) for h, t in children]}


# Top of the colour range where the one cng-datasets measured is far below the data: the 98th
# percentile of the 2020 COG, the widest of the seven years (TiTiler /cog/statistics, 2026-12-29).
RANGE_TOP = {"ghm-v3/change/aa": 0.53, "ghm-v3/change/bu": 0.19,
             "ghm-v3/change/ti": 0.22, "ghm-v3/change/hi": 0.078}


def leaf(series, code, col, name, what, M):
    s = SERIES[series]
    ds = f"ghm-v3/{series}/{code}"
    L = code.upper()
    years = [y for y in s["years"] if y not in MISSING.get((series, code), [])]
    sums = get(f"{BASE}/{ds}.checksums.json")
    rend = get(f"{BASE}/{ds}.render.json")["renders"]
    m = M.get(ds, {})
    glob = f"s3://{BUCKET}/{ds}/hex/year=*/h0=*/data_0.parquet"
    span = f"{years[0]}" if len(years) == 1 else f"{years[0]} to {years[-1]}"

    assets, renders = {}, {}
    top = max((r["rescale"][0][1] for r in rend.values() if r.get("rescale")), default=1.0)
    top = RANGE_TOP.get(ds, top)
    for y in years:
        key = f"ghm-v3/{series}/{code}-{y}-cog.tif"
        f = sums["files"][key]
        akey = f"{code}-{y}-cog"
        assets[akey] = {
            "href": f"{BASE}/{key}",
            "type": "image/tiff; application=geotiff; profile=cloud-optimized",
            "title": f"Human modification, {name}, {y} (Cloud-Optimized GeoTIFF)",
            "description": (f"{what.capitalize()}, {y}, as a 0 to 1 index on the source 300 m "
                            f"grid in EPSG:4326. Pixels with no data, the oceans and "
                            f"Antarctica, are NaN."),
            "roles": ["data"],
            "raster:bands": [{"name": col, "data_type": "float32", "nodata": "nan",
                              "unit": "index (0 to 1)", "spatial_resolution": 300}],
            "file:size": f["file:size"], "file:checksum": f["file:checksum"],
            "created": f["created"],
        }
        r = rend.get(key, {})
        renders[f"{code}-{y}"] = {"title": f"{name.capitalize()}, {y}", "assets": [akey],
                                  "colormap_name": "viridis", "nodata": "nan",
                                  "rescale": [[0, round(top, 3)]]}
    hexp = sums["prefixes"][f"{ds}/hex/"]
    assets[f"{code}-hex"] = {
        "href": f"{BASE}/{ds}/hex/year=*/h0=*/data_0.parquet",
        "type": "application/x-parquet",
        "title": f"Human modification, {name}, {span} (H3 resolution 8, one file per year and "
                 f"resolution 0 cell)",
        "description": (
            f"One row per year and H3 resolution 8 cell over land, {num(m.get('rows'))} rows. "
            + MEAN_NOTE.format(col=col, glob=glob, year=years[-1])),
        "roles": ["data"],
        "h3:native_resolution": 8, "h3:parent_resolutions": [0],
        "table:columns": [{"name": c, "type": t} for c, t in m.get("hex_types", [
            (col, "double"), ("h8", "uint64"), ("h0", "int64"), ("year", "int64")])],
        "storage:refs": ["nrp"],
    }
    newest = f"ghm-v3/{series}/{code}-{years[-1]}-cog.tif"
    thumb = rend.get(newest, {}).get("thumbnail")
    if thumb and thumb in sums["files"]:
        assets["thumbnail"] = {"href": f"{BASE}/{thumb}", "type": "image/png",
                               "roles": ["thumbnail"], "title": "Thumbnail",
                               "description": f"Preview of {years[-1]}.",
                               "file:size": sums["files"][thumb]["file:size"],
                               "file:checksum": sums["files"][thumb]["file:checksum"]}

    missing = MISSING.get((series, code))
    desc = [
        f"Global Human Modification version 3: {what}, on terrestrial land outside Antarctica, "
        f"for {', '.join(map(str, years)) if len(years) > 1 else years[0]}. Each value is an "
        f"index from 0 (no modification) to 1 (fully modified). Upstream maps the human "
        f"stressors it measures into the IUCN threat classes; this collection holds the "
        f"\"{name}\" class.",
        COMPARE,
    ]
    if missing:
        desc.append(f"**No {', '.join(map(str, missing))} layer.** The upstream release ships "
                    f"none for this class, so those years are absent here, not empty.")
    if m.get("note"):
        desc.append(m["note"])
    if m.get("range"):
        desc.append(f"Measured on this build: values range from {m['range'][0]} to "
                    f"{m['range'][1]}. Each threat class has its own upstream no-data mask, so "
                    f"the set of cells differs slightly from one class to another; within this "
                    f"collection every year covers the same cells.")
    desc.append(
        f"Two forms: one Cloud-Optimized GeoTIFF per year at the source 300 m resolution, and an "
        f"H3 table at resolution 8 holding every year, partitioned by year and resolution 0 "
        f"cell. Resolution 8 is the catalog's shared join key, so `h8` joins this layer to "
        f"other datasets cell for cell.")
    desc.append(
        f"Source: upstream edition {EDITION} from Zenodo ({s['zenodo']}), downloaded "
        f"{ACCESSED}. Each file was checked against the md5 Zenodo publishes for it: "
        + "; ".join(f"`{s['src'].format(year=y, L=L)}` {m['raw'][str(y)]['bytes']:,} bytes, "
                    f"md5 {m['raw'][str(y)]['md5']}" for y in years if m.get("raw")) + ".")

    return {
        "type": "Collection", "stac_version": "1.1.0", "stac_extensions": EXT,
        "id": f"{NODE}/{ds}",
        "title": f"Global Human Modification v3: {name}, {s['title']}",
        "description": "\n\n".join(desc),
        "keywords": ["human modification", "human footprint", "land use", "pressures", "gHM",
                     "IUCN threats", "H3"],
        "license": "CC-BY-4.0",
        "version": EDITION,
        "sci:doi": PAPER.removeprefix("https://doi.org/"),
        "sci:citation": f"{CITATION} Data: {s['zenodo']}, accessed {ACCESSED}.",
        "providers": [
            {"name": "The Nature Conservancy and Conservation Planning Technologies (Theobald, "
                     "Oakleaf, Moncrieff, Voigt, Kiesecker and Kennedy)",
             "roles": ["producer", "licensor"], "url": s["zenodo"]},
            # Upstream distributor, not a host: the files are served from NRP (PTL-PRV-002).
            {"name": "Zenodo", "url": s["zenodo"]},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": f"{BASE}/"},
        ],
        "extent": {"spatial": {"bbox": [M.get("_bbox", [-180, -90, 180, 90])]},
                   "temporal": {"interval": [[f"{years[0]}-01-01T00:00:00Z",
                                              f"{years[-1]}-12-31T23:59:59Z"]]}},
        "created": min(a["created"] for a in assets.values() if "created" in a),
        "updated": max(a["created"] for a in assets.values() if "created" in a),
        "table:columns": [
            {"name": col, "type": "double",
             "description": f"Human modification index for {name}, 0 (none) to 1 (fully "
                            f"modified): the coverage-weighted mean of the 300 m source pixels "
                            f"in the cell. Ocean and other no-data pixels are left out of the "
                            f"mean, so a coastal cell averages its land only."},
            {"name": "year", "type": "int64",
             "description": "Year the layer represents, used as a partition key. Filter one year "
                            "with WHERE year = 2020."},
            {"name": "h8", "type": "uint64",
             "description": "H3 cell identifier at resolution 8, the shared join key across the "
                            "catalog."},
            {"name": "h0", "type": "int64",
             "description": "H3 cell identifier at resolution 0, used as the partition key for "
                            "hive-partitioned reads."},
        ],
        "partition:scheme": "hive", "partition:strategy": "h3",
        "partition:keys": [{"name": "year", "type": "int64", "description": "Year"},
                           {"name": "h0", "type": "int64", "description": "H3 resolution-0 cell id"}],
        "partition:glob": glob,
        "partition:file_count": hexp["file_count"],
        "storage:schemes": {"nrp": {"type": "custom-s3",
                                    "platform": "https://s3-west.nrp-nautilus.io",
                                    "bucket": BUCKET}},
        "renders": renders,
        "assets": assets,
        "links": nav(f"{ds}/collection.json") + [
            link("license", "https://creativecommons.org/licenses/by/4.0/", "CC-BY-4.0",
                 "text/html"),
            link("cite-as", PAPER, "Theobald et al. 2025, Scientific Data", "text/html"),
            link("about", PAPER, "Methods paper", "text/html"),
            link("via", s["zenodo"], "Zenodo record", "text/html"),
            link("source", s["zenodo"], "Zenodo record (300 m COGs)", "text/html"),
        ],
    }


def num(v):
    return f"{v:,}" if isinstance(v, int) else "many"


def readme(title, body):
    return f"# {title}\n\n{body}\n"


def leaf_readme(c, code, col, series):
    ds = f"ghm-v3/{series}/{code}"
    y = SERIES[series]["years"][-1]
    return readme(c["title"], c["description"] + f"""

## Query the hex table with DuckDB

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT year, AVG({col}) AS mean_modification
FROM read_parquet('s3://{BUCKET}/{ds}/hex/year=*/h0=*/data_0.parquet', hive_partitioning = true)
GROUP BY year ORDER BY year;
```

## Draw a year on a map

Each COG can be served by TiTiler, for example
`https://titiler.nrp-nautilus.io/cog/tiles/WebMercatorQuad/{{z}}/{{x}}/{{y}}.png?url={BASE}/{ds.rsplit('/', 1)[0]}/{code}-{y}-cog.tif&colormap_name=viridis&rescale=0,1&nodata=nan`. Pixels with no data are NaN, which `nodata=nan` makes transparent.

## Licence and citation

CC-BY-4.0. Cite: {CITATION}
""")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--measured", default=os.path.join(os.path.dirname(__file__), "measured.json"))
    a = ap.parse_args()
    M = json.load(open(a.measured)) if os.path.exists(a.measured) else {}

    # ── The 2016 collection: wherever it lives now, it ends up at ghm/collection.json.
    old = get(f"{BASE}/ghm/collection.json", default={}) or get(f"{BASE}/collection.json")
    old["id"] = f"{NODE}/ghm"
    old["links"] = [l for l in old["links"] if l["rel"] not in ("self", "root", "parent")]
    old["links"] = nav("ghm/collection.json")[:3] + old["links"]
    write(a.out, "ghm/collection.json", old)
    write(a.out, "ghm/README.md", readme(old["title"], old["description"] + f"""

## Query the hex table with DuckDB

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT h0, AVG(ghm) AS mean_modification
FROM read_parquet('s3://{BUCKET}/ghm/hex/h0=*/data_0.parquet', hive_partitioning = true)
GROUP BY h0;
```

## Draw it on a map

The COG can be served by TiTiler, for example
`https://titiler.nrp-nautilus.io/cog/tiles/WebMercatorQuad/{{z}}/{{x}}/{{y}}.png?url={BASE}/ghm-cog.tif&colormap_name=viridis&rescale=0,1`.

## Licence and citation

{old["license"]}. Cite: {old.get("sci:citation", "")}
"""))

    # ── The 18 leaves and their two series catalogs.
    series_children = {}
    for series, s in SERIES.items():
        kids = []
        for code, col, name, what in LAYERS:
            c = leaf(series, code, col, name, what, M)
            ds = f"ghm-v3/{series}/{code}"
            write(a.out, f"{ds}/collection.json", c)
            write(a.out, f"{ds}/README.md", leaf_readme(c, code, col, series))
            kids.append((f"./{code}/collection.json", c["title"]))
        cid = f"{NODE}/ghm-v3/{series}"
        title = f"Global Human Modification v3, {s['title']}"
        desc = (f"Global Human Modification version 3, {s['title']}: nine collections, the "
                f"overall index and each of eight IUCN threat classes, each as yearly 300 m "
                f"Cloud-Optimized GeoTIFFs and an H3 resolution 8 table. {COMPARE}")
        write(a.out, f"ghm-v3/{series}/catalog.json", catalog(cid, f"ghm-v3/{series}/catalog.json",
                                                               title, desc, kids))
        write(a.out, f"ghm-v3/{series}/README.md", readme(title, desc))
        series_children[series] = (f"./{series}/catalog.json", title)

    desc = ("Global Human Modification version 3 (Theobald et al. 2025): how much people have "
            "modified terrestrial land, as an index from 0 to 1 at 300 m, overall and for eight "
            "IUCN threat classes. Two products: a series for 1990, 1995, 2000, 2005, 2010, 2015 "
            "and 2020 built for measuring change, and a separate 2022 snapshot. " + COMPARE)
    title = "Global Human Modification v3"
    write(a.out, "ghm-v3/catalog.json", catalog(f"{NODE}/ghm-v3", "ghm-v3/catalog.json", title,
                                                desc, list(series_children.values())))
    write(a.out, "ghm-v3/README.md", readme(title, desc))

    # ── The bucket node.
    desc = ("Global Human Modification: maps of how much people have modified terrestrial land. "
            "Two editions: the original circa-2016 index at 1 km (Kennedy et al. 2019), and "
            "version 3 at 300 m with a 1990 to 2020 change series, a 2022 snapshot and eight "
            "threat classes (Theobald et al. 2025).")
    write(a.out, "catalog.json", catalog(NODE, "catalog.json", "Global Human Modification", desc,
                                         [("./ghm/collection.json", old.get("title", "gHM 2016")),
                                          ("./ghm-v3/catalog.json", title)], parent=ROOT))
    write(a.out, "README.md", readme("Global Human Modification", desc + """

- `ghm/`: the 2016 index at 1 km.
- `ghm-v3/change/`: version 3, 1990 to 2020, one collection per threat class.
- `ghm-v3/static/`: version 3, 2022 snapshot, one collection per threat class.
"""))

    # ── The root's child link moves from the old collection to the new bucket catalog.
    root = get(ROOT)
    for l in root["links"]:
        if l.get("href") == f"{BASE}/collection.json":
            l["href"] = f"{BASE}/catalog.json"
            l["title"] = "Global Human Modification"
    os.makedirs(os.path.join(a.out, "public-data/stac"), exist_ok=True)
    with open(os.path.join(a.out, "public-data/stac/catalog.json"), "w") as f:
        json.dump(root, f, indent=2, ensure_ascii=False)
        f.write("\n")


if __name__ == "__main__":
    main()
