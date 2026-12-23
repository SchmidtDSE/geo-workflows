#!/usr/bin/env python3
"""STAC for Bio-ORACLE v3.0 surface phytoplankton carbon, maximum (#798): the
bio-oracle/depthsurf/phyc-max collection and its README, plus the public-bio-oracle bucket
node and README with this collection added.

Usage:
  gen_stac.py rescale WORK          print the render's rescale (2nd-98th percentile) as LO,HI
  gen_stac.py build WORK OUT LO HI  write the collection, READMEs and bucket node

WORK holds what the publish job downloaded:
  phyc-max-cog.tif, hex/h0=*/data_0.parquet   the published data
  phyc-max.checksums.json                     written by the generated checksums step
  provenance.json                             written by the stage-raw job
  thumbnail.png                               TiTiler preview drawn with the render
  catalog.json, README.md                     the live bucket node and its README
OUT receives depthsurf/phyc-max/{collection.json, README.md, thumbnail.png} and the bucket's
catalog.json and README.md. Every range, count and size is measured here, never typed in.
"""
import hashlib
import json
import shutil
import sys
from pathlib import Path

import duckdb
import numpy as np
from osgeo import gdal

gdal.UseExceptions()

BUCKET = "public-bio-oracle"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
PATH = "depthsurf/phyc-max"
NAME = "phyc-max"
COL = "phyc_max"
LANDING = "https://bio-oracle.org/"
TERMS = "https://bio-oracle.org/downloads-to-email.php"
ERDDAP = "https://erddap.bio-oracle.org/erddap/griddap/phyc_baseline_2000_2020_depthsurf.html"
UNITS = "millimoles per cubic metre"
TITLE = "Bio-ORACLE v3.0 — Primary Productivity (Phytoplankton Carbon), Maximum (surface)"

CITATION_V3 = ("Assis, J., Fernandez Bejarano, S.J., Salazar, V.W., Schepers, L., Gouvea, L., "
               "Fragkopoulou, E., Leclercq, F., Vanhoorne, B., Tyberghein, L., Serrao, E.A., "
               "Verbruggen, H., De Clerck, O. (2024) Bio-ORACLE v3.0. Pushing marine data layers "
               "to the CMIP6 Earth system models of climate change research. Global Ecology and "
               "Biogeography. https://doi.org/10.1111/geb.13813")
CITATION_V1 = ("Tyberghein, L., Verbruggen, H., Pauly, K., Troupin, C., Mineur, F., De Clerck, O. "
               "(2012) Bio-ORACLE: A global environmental dataset for marine species distribution "
               "modelling. Global Ecology and Biogeography, 21, 272-281. "
               "https://doi.org/10.1111/j.1466-8238.2011.00656.x")

# Shared H3 column text, identical to the depth-mean Bio-ORACLE collections. Types are read from
# the data: this build writes h0 as uint64 and the value as double, where #53's wrote int64 and float32.
H_COLS = {
    "h6": "H3 cell ID at resolution 6 (native resolution; one row per cell).",
    "h5": "H3 cell ID at resolution 5, for joining against coarser datasets.",
    "h0": "H3 cell ID at resolution 0, used as the partition key for hive-partitioned reads.",
}
STAC_TYPE = {"DOUBLE": "float64", "FLOAT": "float32", "UBIGINT": "uint64", "BIGINT": "int64"}

NO_H8 = (
    "This dataset has no h8 column, and that is deliberate rather than a defect. The Bio-ORACLE "
    "source grid is 0.05 degrees, about 5.5 km, so one source pixel covers roughly 31 square "
    "kilometres. An h6 cell is 36.1 square kilometres, which matches the pixel; an h8 cell is 0.74 "
    "square kilometres, which would replicate each measured value across about 42 identical cells "
    "and publish apparent detail the source does not have. To combine this with an h8-native "
    "dataset such as GBIF or OBIS occurrences, roll that dataset up to h6 or h5 with "
    "h3_cell_to_parent, rather than expecting an h8 column here."
)

REDUCER = (
    "Every value is an area-weighted mean of the source pixels falling inside the cell. Combining "
    "cells means averaging again, weighted by cell area, not adding:\n\n"
    "```sql\n"
    "-- correct: the area-weighted mean over a set of cells\n"
    f"SELECT SUM({COL} * h3_cell_area(h6, 'km^2')) / SUM(h3_cell_area(h6, 'km^2')) FROM …\n"
    f"-- wrong: SUM({COL}) adds concentrations and has no physical meaning\n"
    "```"
)

STATISTIC = (
    "The value is Bio-ORACLE's maximum statistic for the period (variable phyc_max, 'Maximum "
    "TotalPhytoplankton'), not its mean. Bio-ORACLE also publishes a long-term maximum (phyc_ltmax), "
    "which its download page describes as the average of the maximum records per year; it does not "
    "define the plain maximum further."
)


def multihash(path):
    return "1220" + hashlib.sha256(Path(path).read_bytes()).hexdigest()


def cog_array(work):
    ds = gdal.Open(str(Path(work) / f"{NAME}-cog.tif"))
    a = ds.GetRasterBand(1).ReadAsArray().astype("float64")
    return ds, a[np.isfinite(a)]


def rescale(work):
    _, v = cog_array(work)
    lo, hi = np.percentile(v, [2, 98])
    # Two significant figures, so the render and the thumbnail read cleanly.
    r = lambda x: float(f"{x:.2g}")
    print(f"{r(lo)},{r(hi)}")


def build(work, out, lo, hi):
    W, O = Path(work), Path(out)
    C = O / PATH
    C.mkdir(parents=True, exist_ok=True)
    prov = json.loads((W / "provenance.json").read_text())
    sums = json.loads((W / f"{NAME}.checksums.json").read_text())["files"]
    accessed = prov["accessed"][:10]

    ds, v = cog_array(W)
    assert (ds.RasterXSize, ds.RasterYSize) == (7200, 3600), (ds.RasterXSize, ds.RasterYSize)
    cog_min, cog_max, cog_mean = float(v.min()), float(v.max()), float(v.mean())
    assert cog_min >= 0, cog_min

    con = duckdb.connect()
    hexg = str(W / "hex" / "h0=*" / "data_0.parquet")
    cols = con.execute(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM "
                   f"read_parquet('{hexg}', hive_partitioning=false))").fetchall()
    assert sorted(c for c, _ in cols) == sorted([COL, *H_COLS]), cols
    types = {c: STAC_TYPE[t] for c, t in cols}
    nrows, ncells, vmin, vmax, vmean, nnan = con.execute(
        f"SELECT count(*), count(DISTINCT h6), min({COL}), max({COL}), avg({COL}), "
        f"count(*) FILTER (WHERE isnan({COL})) FROM read_parquet('{hexg}', hive_partitioning=false)").fetchone()
    assert nrows == ncells, (nrows, ncells)
    assert nnan == 0, nnan
    hexfiles = sorted(k for k in sums if k.startswith(f"{PATH}/hex/"))
    assert hexfiles, sorted(sums)[:5]

    rng = f"Observed range across this dataset: {vmin:.6g} to {vmax:.6g}, mean {vmean:.6g}."
    description = "\n\n".join([
        "Global maximum phytoplankton carbon concentration at the sea surface, the Bio-ORACLE primary "
        "productivity layer, from Bio-ORACLE version 3.0, aggregated to H3 hexagonal cells at resolution 6. "
        "Values are the surface realm, the conditions at the top layer of the ocean.",
        STATISTIC,
        "Baseline experiment, decade 2010 (the 2010 time step of the 2000-2020 baseline, the same step as "
        "the depth-mean layers in this bucket). These are modelled climatological values, not individual "
        "observations.",
        f"Units: {UNITS}. {rng}",
        NO_H8,
        f"Retrieved from the Bio-ORACLE ERDDAP server (dataset phyc_baseline_2000_2020_depthsurf, variable "
        f"phyc_max) on {accessed}. Bio-ORACLE publishes no edition label beyond version 3.0, so the access "
        f"date identifies this copy. The staged NetCDF was {prov['bytes']:,} bytes, sha256 {prov['sha256']}.",
        f"Cite both: {CITATION_V3} And: {CITATION_V1}",
        "Licence: Bio-ORACLE releases its data under the GNU General Public License without naming a "
        "version, which the GPL treats as permission to use any version (SPDX GPL-1.0-or-later). The data "
        "may be used and redistributed under those terms.",
    ])
    col_desc = (f"Area-weighted mean, within the cell, of the maximum phytoplankton carbon concentration at "
                f"the sea surface, in {UNITS}. {rng}")
    hex_desc = "\n\n".join([
        f"One row per H3 cell at resolution 6 over the global ocean ({nrows:,} cells), holding the maximum "
        f"phytoplankton carbon concentration at the sea surface in {UNITS}.",
        REDUCER,
        "Cells are the unit of aggregation and every row is a distinct cell, so no de-duplication is needed "
        "before aggregating. This is a raster reduction rather than a feature conversion, so there is no "
        "_cng_fid column.",
        NO_H8,
    ])

    shutil.copy(W / "thumbnail.png", C / "thumbnail.png")
    cog = W / f"{NAME}-cog.tif"
    hex_created = max(sums[k]["created"] for k in hexfiles)

    collection = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/render/v2.0.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json",
            "https://stac-extensions.github.io/storage/v2.0.0/schema.json",
        ],
        "id": f"bio-oracle/{PATH}",
        "title": TITLE,
        "description": description,
        "license": "GPL-1.0-or-later",
        "sci:citation": f"{CITATION_V3} Retrieved from the Bio-ORACLE ERDDAP server on {accessed}.",
        "sci:doi": "10.1111/geb.13813",
        "sci:publications": [
            {"doi": "10.1111/geb.13813", "citation": CITATION_V3},
            {"doi": "10.1111/j.1466-8238.2011.00656.x", "citation": CITATION_V1},
        ],
        "keywords": ["marine", "ocean", "Bio-ORACLE", "species distribution modelling", "H3",
                     "Primary Productivity (Phytoplankton Carbon)", "sea surface", "maximum"],
        "providers": [
            {"name": "Bio-ORACLE (Ghent University, University of Algarve, VLIZ)",
             "roles": ["producer", "licensor"], "url": LANDING},
            {"name": "Boettiger Lab, UC Berkeley", "roles": ["processor", "host"], "url": f"{PUB}/"},
        ],
        "extent": {
            "spatial": {"bbox": [[-180.0, -90.0, 180.0, 90.0]]},
            "temporal": {"interval": [["2010-01-01T00:00:00Z", "2020-12-31T23:59:59Z"]]},
        },
        "created": prov["accessed"],
        "updated": max([hex_created] + [s["created"] for s in sums.values()]),
        "renders": {NAME: {"title": "Surface Productivity (maximum)", "assets": [f"{NAME}-cog"],
                           "colormap_name": "ylgn", "rescale": [[lo, hi]]}},
        "table:columns": [{"name": COL, "type": types[COL], "description": col_desc}]
                         + [{"name": k, "type": types[k], "description": d} for k, d in H_COLS.items()],
        "partition:scheme": "hive",
        "partition:strategy": "h3",
        "partition:keys": [{"name": "h0", "type": types["h0"], "description": "H3 resolution-0 cell id"}],
        "partition:glob": f"s3://{BUCKET}/{PATH}/hex/h0=*/data_0.parquet",
        "partition:file_count": len(hexfiles),
        "storage:schemes": {"nrp": {"type": "custom-s3", "platform": "https://s3-west.nrp-nautilus.io",
                                    "bucket": BUCKET}},
        "links": [
            {"rel": "self", "href": f"{PUB}/{PATH}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../../catalog.json", "type": "application/json"},
            {"rel": "license", "href": TERMS, "type": "text/html",
             "title": "Bio-ORACLE terms: released under the GNU General Public License"},
            {"rel": "cite-as", "href": "https://doi.org/10.1111/geb.13813", "type": "text/html",
             "title": "Assis et al. 2024, Bio-ORACLE v3.0"},
            {"rel": "about", "href": LANDING, "type": "text/html", "title": "Bio-ORACLE"},
            {"rel": "via", "href": LANDING, "type": "text/html", "title": "Original source"},
            {"rel": "source", "href": ERDDAP, "type": "text/html",
             "title": "Bio-ORACLE ERDDAP: phyc_baseline_2000_2020_depthsurf"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            f"{NAME}-hex": {
                "href": f"{PUB}/{PATH}/hex/h0=*/data_0.parquet", "type": "application/x-parquet",
                "roles": ["data"],
                "title": "Primary Productivity (Phytoplankton Carbon), Maximum (surface) H3 hex at resolution 6",
                "description": hex_desc,
                "h3:native_resolution": 6, "h3:parent_resolutions": [5, 0],
                "storage:refs": ["nrp"],
                "table:columns": [{"name": c, "type": types[c]} for c, _ in cols],
                "created": hex_created,
            },
            f"{NAME}-cog": {
                "href": f"{PUB}/{PATH}/{NAME}-cog.tif",
                "type": "image/tiff; application=geotiff; profile=cloud-optimized", "roles": ["data"],
                "title": "Primary Productivity (Phytoplankton Carbon), Maximum (surface) cloud-optimized GeoTIFF "
                         "(WGS84, 0.05 degrees)",
                "description": (f"Global 7200 x 3600 WGS84 grid at 0.05 degrees, float32, {UNITS}. Converted "
                                "from the Bio-ORACLE NetCDF distribution. No-data is NaN, as in the other "
                                "Bio-ORACLE layers in this bucket."),
                "raster:bands": [{"name": COL, "data_type": "float32", "nodata": "nan", "unit": UNITS,
                                  "statistics": {"minimum": float(f"{cog_min:.6g}"),
                                                 "maximum": float(f"{cog_max:.6g}"),
                                                 "mean": float(f"{cog_mean:.6g}")}}],
                "file:size": cog.stat().st_size, "file:checksum": multihash(cog),
            },
            "thumbnail": {
                "href": f"{PUB}/{PATH}/thumbnail.png", "type": "image/png", "roles": ["thumbnail"],
                "title": "Thumbnail", "description": f"Preview drawn from the collection's render {NAME}.",
                "file:size": (C / "thumbnail.png").stat().st_size,
                "file:checksum": multihash(C / "thumbnail.png"),
            },
        },
    }

    readme = f"""# {TITLE}

{description}

## Files

| Asset | Format | Location |
|---|---|---|
| H3 hex at resolution 6 | application/x-parquet | `s3://{BUCKET}/{PATH}/hex/h0=*/data_0.parquet` |
| Cloud-optimized GeoTIFF (WGS84, 0.05 degrees) | image/tiff | `s3://{BUCKET}/{PATH}/{NAME}-cog.tif` |

## Usage

DuckDB, reading the hex partitions over S3 (anonymous, path-style):

```sql
INSTALL httpfs; LOAD httpfs; INSTALL h3 FROM community; LOAD h3;
CREATE SECRET nrp (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
-- area-weighted mean surface maximum over one resolution-0 cell
SELECT SUM({COL} * h3_cell_area(h6, 'km^2')) / SUM(h3_cell_area(h6, 'km^2')) AS {COL}
FROM read_parquet('s3://{BUCKET}/{PATH}/hex/h0=*/data_0.parquet', hive_partitioning = true)
WHERE h0 = 577199624117288959;
```

The COG is a raster, so it has no vector tile layer (no MapLibre `source-layer`). Draw it as a
MapLibre raster source through TiTiler, with this collection's render:

```js
map.addSource('phyc-max', {{
  type: 'raster', tileSize: 256,
  tiles: ['https://titiler.nrp-nautilus.io/cog/tiles/WebMercatorQuad/{{z}}/{{x}}/{{y}}.png?url={PUB}/{PATH}/{NAME}-cog.tif&colormap_name=ylgn&rescale={lo},{hi}']
}});
map.addLayer({{ id: 'phyc-max', type: 'raster', source: 'phyc-max' }});
```

## License

`GPL-1.0-or-later`. Terms: {TERMS}

## Source

Bio-ORACLE ERDDAP, dataset `phyc_baseline_2000_2020_depthsurf`, variable `phyc_max`: {ERDDAP}
Cite as: {CITATION_V3}

## Metadata

STAC: {PUB}/{PATH}/collection.json
"""

    # The bucket node: one child link added, and the description and README widened to the
    # surface layer. Every edit is checked, so a changed live file fails the job instead of
    # being silently rewritten.
    node = json.loads((W / "catalog.json").read_text())
    href = f"./{PATH}/collection.json"
    if not any(l.get("href") == href for l in node["links"]):
        node["links"].append({"rel": "child", "id": f"bio-oracle/{PATH}", "href": href,
                              "type": "application/json", "title": TITLE})
    old = "This bucket holds the 2010-decade baseline, depth-mean realm:"
    if "surface realm" not in node["description"]:
        assert node["description"].count(old) == 1, "bucket description changed"
        i = node["description"].index("\n\n")
        node["description"] = (node["description"][:i] + " It also holds one surface-realm layer, "
                               "the maximum phytoplankton carbon at the sea surface." + node["description"][i:])
    breadme = (W / "README.md").read_text()
    row_old = "| `depthmean/ph-mean` | `ph_mean` | pH | pH units |\n"
    row_new = (f"| `{PATH}` | `{COL}` | Primary productivity (phytoplankton carbon), maximum, at the sea "
               "surface | mmol/m3 |\n")
    if row_new not in breadme:
        assert breadme.count(row_old) == 1, "bucket README table changed"
        breadme = breadme.replace(row_old, row_old + row_new)
        intro = "experiment, decade 2010. Terrain layers are **benthic** and static.\n"
        assert breadme.count(intro) == 1, "bucket README layers intro changed"
        breadme = breadme.replace(intro, intro + "\n`depthsurf/phyc-max` is the one **surface**-realm "
                                  "layer: the maximum, not the mean, phytoplankton carbon at the top layer "
                                  "of the ocean.\n")

    (C / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (C / "README.md").write_text(readme)
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    (O / "README.md").write_text(breadme)
    print(json.dumps({"hex_rows": nrows, "hex_files": len(hexfiles), "hex_range": [vmin, vmax, vmean],
                      "cog_range": [cog_min, cog_max, cog_mean], "rescale": [lo, hi],
                      "bucket_children": sum(l["rel"] == "child" for l in node["links"])}, indent=1))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "rescale":
        rescale(sys.argv[2])
    elif len(sys.argv) == 6 and sys.argv[1] == "build":
        build(sys.argv[2], sys.argv[3], float(sys.argv[4]), float(sys.argv[5]))
    else:
        sys.exit(__doc__)
