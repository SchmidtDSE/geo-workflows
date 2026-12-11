#!/usr/bin/env python3
"""Write the STAC for the LandGriffon layers in s3://public-commodities/landgriffon/ (#824).

Writes, under OUT:
  landgriffon/catalog.json, landgriffon/README.md        the grouping node
  landgriffon/<layer>/collection.json, .../README.md     one collection per layer (11)

Run inside the publish job (landgriffon-publish-stac.yaml), which supplies:
  objects.json    rclone lsjson -R --files-only of nrp:public-commodities/landgriffon/,
                  paths relative to the bucket; sizes and Last-Modified come from here (#417)
  manifest.tsv    the staged-raw manifest lines (file, bytes, md5, sha256, access date, url)
  checksums.json  {bucket-relative path: {"file:size", "file:checksum"}} for every COG
  partitions.json {layer: number of hex partitions}, from each <dataset>.checksums.json

Value ranges, and the render rescales (about the 98th percentile of the nonzero values), were
measured on the COGs (landgriffon-cogs.yaml) and on the hex; they are in
BUILD.md beside this file.
"""
import json
import os
import sys
from datetime import datetime, timezone

OUT, OBJECTS, MANIFEST, CHECKSUMS, PARTITIONS = sys.argv[1:6]

BUCKET = "public-commodities"
HTTP = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
LANDING = "https://source.coop/vizzuality/lg-land-carbon-data"
ZENODO = "https://doi.org/10.5281/zenodo.10048050"
PAPER = "https://doi.org/10.1101/2023.11.01.565036"
CODE = "https://github.com/Vizzuality/lg-landscape-indicators-processing"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"
CITATION = ("Gassert, F., Stela, B., Palao Martinez, E. and Harfoot, M. 2023. Land, carbon and "
            "biodiversity data for supply chain impact calculations. bioRxiv 2023.11.01.565036. "
            "https://doi.org/10.1101/2023.11.01.565036. Data: Vizzuality (2023), "
            "https://doi.org/10.5281/zenodo.10048050, CC BY 4.0.")

DEFOREST_PERIOD = ["2002-01-01T00:00:00Z", "2022-12-31T23:59:59Z"]
CROP_PERIOD = ["2020-01-01T00:00:00Z", "2022-12-31T23:59:59Z"]

IMPACT_NOTE = (
    "This is one of the six 100 m impact layers of the LandGriffon land, carbon and biodiversity "
    "data (Vizzuality, 2023): where the impact happened, before it is allocated to land use. "
    "Pixels are about 100 m (0.000898 degrees). The raster declares no nodata value: oceans, and "
    "land where nothing happened, are 0, and pixels poleward of 85 degrees north and south are "
    "NaN (not a number), outside the data.")
SLUC_NOTE = (
    "This is one of the five 1 km land-occupation layers of the LandGriffon land, carbon and "
    "biodiversity data (Vizzuality, 2023). They follow the statistical land-use change (sLUC) "
    "method used for commodity emissions accounting, adapted spatially: for each 1 km pixel, the "
    "impact within 50 km is divided by the area of human (non-natural) land use within the same "
    "50 km, so the value is the impact per hectare of land use in the surrounding landscape. "
    "Water and built-up land are left out of the land use. These are landscape-scale values by "
    "design: a pixel's value describes its 50 km neighborhood, not the pixel itself, and it is "
    "meant to be multiplied by the land footprint of production sourced from there (hectares "
    "used to grow a commodity) to give that production's impact. The values are not limited to "
    "places that are farmed today, so a hectare in the middle of remote forest is assigned the "
    "landscape's full ratio, up to the cap. The ratio is capped at 1 hectare of impact per "
    "hectare of land use before it is annualized. The raster declares no nodata value: oceans, "
    "and places with no impact nearby, are 0, and pixels poleward of 85 degrees north and south "
    "are NaN (not a number), outside the data.")

# value column, title, units, what one value means, temporal extent, render
LAYERS = {
    "deforest": dict(
        kind="impact", file="deforest_100m_cog.tif", col="deforest_fraction",
        title="Deforestation 2002-2022 (LandGriffon, 100 m)",
        units="fraction of the pixel (0 to 1)",
        what=("Share of each 100 m pixel that was deforested between 2002 and 2022 (0 to 1). "
              "Deforestation is tree-cover loss from the Global Forest Change data (Hansen et al.), "
              "excluding loss that is unlikely to be a change of land use: outside intact and "
              "primary forest, loss of planted or other non-natural tree cover and loss in "
              "disturbed forest (rotational logging, shifting agriculture, natural disturbance); "
              "and, outside tropical and subtropical biomes, loss that coincides with burned "
              "areas."),
        period=DEFOREST_PERIOD, rescale=[0, 0.15], colormap="reds", keywords=["deforestation", "forest loss"]),
    "deforest-carbon": dict(
        kind="impact", file="deforest_carbon_100m_cog.tif", col="deforest_carbon_tc_ha",
        title="Carbon lost to deforestation 2002-2022 (LandGriffon, 100 m)",
        units="tonnes of carbon per hectare (tC/ha)",
        what=("Carbon lost through deforestation between 2002 and 2022, in tonnes of carbon per "
              "hectare of the pixel. It is the deforested share of the pixel times the vulnerable "
              "carbon (biomass and soil carbon that a land-use change would release) of Noon et "
              "al., gap-filled for forest cleared before 2010. Carbon, not CO2: multiply by 3.66 "
              "for tonnes of CO2. The raster stops at 27.7 degrees south."),
        south=-27.7436, period=DEFOREST_PERIOD, rescale=[0, 15], colormap="oranges", keywords=["deforestation", "carbon", "emissions"]),
    "natcrop-expansion": dict(
        kind="impact", file="natcrop_expansion_100m_cog.tif", col="natcrop_expansion_fraction",
        title="Cropland expansion into natural ecosystems 2020-2022 (LandGriffon, 100 m)",
        units="fraction of the pixel (0 to 1)",
        what=("Share of each 100 m pixel that was natural land in 2020 (SBTN Natural Lands map) "
              "and became cropland by 2022 (Esri 10 m land cover, cropland in any of the three "
              "preceding years counted as cropland)."),
        period=CROP_PERIOD, rescale=[0, 0.03], colormap="purples", keywords=["cropland expansion", "land conversion"]),
    "natcrop-reduction": dict(
        kind="impact", file="natcrop_reduction_100m_cog.tif", col="natcrop_reduction_fraction",
        title="Cropland reduction in natural ecosystems 2020-2022 (LandGriffon, 100 m)",
        units="fraction of the pixel (0 to 1)",
        what=("Share of each 100 m pixel, within natural land as mapped by SBTN Natural Lands, "
              "that was cropland in 2020 and was no longer cropland in 2022. The 1 km net "
              "conversion layer subtracts this from cropland expansion."),
        period=CROP_PERIOD, rescale=[0, 0.015], colormap="greens", keywords=["cropland reduction", "land conversion"]),
    "natcrop-bii": dict(
        kind="impact", file="natcrop_bii_100m_cog.tif", col="natcrop_bii_score",
        title="Biodiversity intactness of natural land converted to cropland 2020-2022 (LandGriffon, 100 m)",
        units="Biodiversity Intactness score times converted fraction (0 to 1)",
        what=("Biodiversity Intactness (2020, 0 to 1, from the Biodiversity Intactness dataset "
              "of Gassert, Mazzarello and Hyde 2022) multiplied by the share of the pixel that "
              "went from natural land to cropland between 2020 and 2022. It is 0 where nothing "
              "was converted, and approaches the intactness score where a whole pixel of intact "
              "land was converted. Upstream file natcrop_bii_100m_cog.tif."),
        period=CROP_PERIOD, rescale=[0, 0.02], colormap="ylorbr", keywords=["biodiversity intactness", "BII", "cropland expansion"]),
    "natcrop-flii": dict(
        kind="impact", file="natcrop_fii_100m_cog.tif", col="natcrop_flii_score",
        title="Forest landscape integrity of natural land converted to cropland 2020-2022 (LandGriffon, 100 m)",
        units="Forest Landscape Integrity Index / 10 times converted fraction (0 to 1)",
        what=("Forest Landscape Integrity Index (Grantham et al. 2020, rescaled from 0-10 to 0-1) "
              "multiplied by the share of the pixel that went from natural land to cropland "
              "between 2020 and 2022. It is 0 where nothing was converted or where the converted "
              "land was not forest. Upstream file natcrop_fii_100m_cog.tif."),
        period=CROP_PERIOD, rescale=[0, 0.004], colormap="ylgn", keywords=["forest integrity", "FLII", "cropland expansion"]),
    "sluc-deforest": dict(
        kind="sluc", file="deforest_by_human_lu_50km_1000m_cog.tif", col="deforest_ha_per_ha_lu_yr",
        title="Deforestation per hectare of land use, 50 km (LandGriffon sLUC, 1 km)",
        units="hectares deforested per year per hectare of land use (ha/yr per ha)",
        what=("Hectares deforested per year, 2002-2022, per hectare of human land use within "
              "50 km. The deforested area within 50 km is divided by the land use within 50 km, "
              "capped at 1, and annualized over 20 years, so the largest possible value is 0.05."),
        period=DEFOREST_PERIOD, rescale=[0, 0.05], colormap="reds", keywords=["deforestation", "sLUC", "land occupation"]),
    "sluc-deforest-carbon": dict(
        kind="sluc", file="deforest_carbon_by_human_lu_50km_1000m_cog.tif", col="deforest_co2_t_per_ha_lu_yr",
        title="Deforestation CO2 emissions per hectare of land use, 50 km (LandGriffon sLUC, 1 km)",
        units="tonnes of CO2 per year per hectare of land use (tCO2/yr per ha)",
        what=("Tonnes of CO2 emitted per year by deforestation, 2002-2022, per hectare of human "
              "land use within 50 km: the carbon lost to deforestation within 50 km, divided by "
              "the land use within 50 km, scaled down where deforestation exceeds the land use "
              "(the same cap as the deforestation layer), annualized over 20 years and converted "
              "from carbon to CO2 (times 3.66)."),
        period=DEFOREST_PERIOD, rescale=[0, 30], colormap="oranges", keywords=["deforestation", "emissions", "CO2", "sLUC"]),
    "sluc-natcrop-net-conversion": dict(
        kind="sluc", file="natural_crop_net_conversion_by_human_lu_50km_1000m_cog.tif",
        col="natcrop_net_conversion_ha_per_ha_lu_yr",
        title="Net cropland expansion into natural ecosystems per hectare of land use, 50 km (LandGriffon sLUC, 1 km)",
        units="hectares converted per year per hectare of land use (ha/yr per ha)",
        what=("Hectares of natural land converted to cropland per year, 2020-2022, per hectare of "
              "human land use within 50 km. Net conversion is cropland expansion into natural "
              "land minus cropland reduction within 50 km (0 where reduction is larger), divided "
              "by the land use within 50 km, capped at 1 and annualized over the two years, so "
              "the largest possible value is 0.5."),
        period=CROP_PERIOD, rescale=[0, 0.5], colormap="purples", keywords=["cropland expansion", "land conversion", "sLUC"]),
    "sluc-natcrop-bii-loss": dict(
        kind="sluc", file="natural_crop_bii_loss_by_human_lu_50km_1000m_cog.tif",
        col="natcrop_bii_loss_per_ha_lu",
        title="Loss of biodiversity intactness to cropland expansion per hectare of land use, 50 km (LandGriffon sLUC, 1 km)",
        units="intactness-weighted hectares converted 2020-2022 per hectare of land use (score per ha)",
        what=("Loss of biodiversity intactness to cropland expansion: the sum, within 50 km, of "
              "the area of natural land converted to cropland between 2020 and 2022 weighted by "
              "its Biodiversity Intactness score, per hectare of human land use within 50 km, "
              "capped at 1. Unlike the other land-occupation layers this one is not annualized: "
              "the processing scripts divide the forest-integrity and net-conversion layers by the "
              "two years 2020-2022 but not this one, so it is the total for the two years. "
              "Divide by 2 for a yearly value comparable to the forest-integrity layer. The "
              "upstream README swaps the labels of this file and the forest-integrity file; this "
              "file holds biodiversity intactness, as its name, the paper and the processing scripts "
              "say. The scores are unitless and best used to compare or rank places."),
        period=CROP_PERIOD, rescale=[0, 1], colormap="ylorbr", keywords=["biodiversity intactness", "BII", "sLUC"]),
    "sluc-natcrop-flii-loss": dict(
        kind="sluc", file="natural_crop_flii_loss_by_human_lu_50km_1000m_cog.tif",
        col="natcrop_flii_loss_per_ha_lu_yr",
        title="Loss of forest landscape integrity to cropland expansion per hectare of land use, 50 km (LandGriffon sLUC, 1 km)",
        units="integrity-weighted hectares converted per year per hectare of land use (score per ha per yr)",
        what=("Loss of forest landscape integrity to cropland expansion: the sum, within 50 km, of "
              "the area of natural land converted to cropland between 2020 and 2022 weighted by "
              "its Forest Landscape Integrity Index (rescaled to 0-1), per hectare of human land "
              "use within 50 km, capped at 1 and annualized over the two years, so the largest "
              "possible value is 0.5. The upstream README swaps the labels of this file and the "
              "biodiversity-intactness file; this file holds forest landscape integrity, as its "
              "name, the paper and the processing scripts say. The scores are unitless and best "
              "used to compare or rank places."),
        period=CROP_PERIOD, rescale=[0, 0.05], colormap="ylgn", keywords=["forest integrity", "FLII", "sLUC"]),
}

objects = {o["Path"]: o for o in json.load(open(OBJECTS))}
checksums = json.load(open(CHECKSUMS))
partitions = json.load(open(PARTITIONS))
manifest = {}
for line in open(MANIFEST):
    if line.strip():
        f, size, md5, sha, accessed, url = line.rstrip("\n").split("\t")
        manifest[f] = dict(size=int(size), md5=md5, sha256=sha, accessed=accessed, url=url)


def iso(t):
    """rclone ModTime (nanoseconds, offset) as RFC 3339 UTC to the second."""
    return datetime.fromisoformat(t[:19] + t[-6:].replace("Z", "+00:00") if not t.endswith("Z")
                                  else t[:19] + "+00:00").astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


H_DESC = {
    "h9": "H3 cell id at resolution 9 (about 0.1 square kilometers).",
    "h8": "H3 cell id at resolution 8 (about 0.74 square kilometers), the catalog's common join resolution.",
    "h0": "H3 cell id at resolution 0, used as the partition key for hive-partitioned reads.",
}

children = []
for layer, L in LAYERS.items():
    ds = f"landgriffon/{layer}"
    cog_key = f"{ds}-cog.tif"
    hex_glob = f"{ds}/hex/h0=*/data_0.parquet"
    raw = manifest[L["file"]]
    native = 9 if L["kind"] == "impact" else 8
    parents = [8, 0] if native == 9 else [0]
    hcols = [f"h{native}"] + [f"h{p}" for p in parents]
    hex_objs = [o for p, o in objects.items() if p.startswith(f"{ds}/hex/") and p.endswith(".parquet")]
    cog_obj = objects[cog_key]
    created = iso(cog_obj["ModTime"])
    hex_created = max(iso(o["ModTime"]) for o in hex_objs)
    updated = max(created, hex_created)
    note = IMPACT_NOTE if L["kind"] == "impact" else SLUC_NOTE
    reso = ("resolution 9 (about 0.1 square kilometers, close to the 100 m pixel), with h8 and h0 "
            "parent columns" if native == 9 else
            "resolution 8 (about 0.74 square kilometers, close to the 1 km pixel), with an h0 parent column")
    col_desc = f"{L['what']} Units: {L['units']}."
    desc = f"""{L['what']}

{note}

Units: {L['units']}. The H3 hex is the area-weighted mean of the pixels in each cell at {reso}. Every cell the data cover is present, including oceans and land with no impact, where the value is 0; cells poleward of 85 degrees, where the source is NaN, are absent. The values are per-area quantities (a share of the cell, a density or a rate), so a sum over cells is not a total: average them over an area, weighting each cell by its area since H3 cells are not all the same size, and multiply that average by the area for a total.

Source: LandGriffon land, carbon and biodiversity data, Vizzuality 2023, CC BY 4.0 ({LANDING}; Zenodo {ZENODO}), method in Gassert et al. 2023 ({PAPER}), processing code {CODE}. Upstream file {L['file']}, published here unchanged as a Cloud-Optimized GeoTIFF. Upstream publishes no edition label: Zenodo record 10048050 (published 2023-10-27) carries no version, and the Source Cooperative files are dated 2023-10-31. Staged {raw['accessed']} from {raw['url']}: {raw['size']} bytes, MD5 {raw['md5']} (matches the MD5 Zenodo publishes), SHA-256 {raw['sha256']}."""
    col = {
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/render/v2.0.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json",
            "https://stac-extensions.github.io/storage/v2.0.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "type": "Collection",
        "id": f"commodities/{ds}",
        "title": L["title"],
        "description": desc,
        "license": "CC-BY-4.0",
        "keywords": ["LandGriffon", "Vizzuality", "supply chains", "commodities"] + L["keywords"] + ["H3"],
        "sci:citation": f"{CITATION} Accessed {raw['accessed']}.",
        "sci:doi": "10.5281/zenodo.10048050",
        "providers": [
            {"name": "Vizzuality", "roles": ["producer", "licensor"], "url": "https://landgriffon.com"},
            {"name": "Source Cooperative", "roles": ["host"], "url": LANDING},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://github.com/boettiger-lab"},
        ],
        "extent": {"spatial": {"bbox": [[-180.0, L.get("south", -85.0), 180.0, 85.0]]},
                   "temporal": {"interval": [L["period"]]}},
        "created": created,
        "updated": updated,
        "partition:scheme": "hive", "partition:strategy": "h3",
        "partition:keys": [{"name": "h0", "type": "int64", "description": "H3 resolution-0 cell id"}],
        "partition:glob": f"s3://{BUCKET}/{hex_glob}",
        "partition:file_count": partitions[layer],
        "storage:schemes": {"nrp": {"type": "custom-s3", "platform": "https://s3-west.nrp-nautilus.io",
                                    "bucket": BUCKET}},
        "table:columns": [{"name": L["col"], "type": "double", "description": col_desc}]
                         + [{"name": h, "type": "uint64" if h != "h0" else "int64",
                             "description": H_DESC[h]} for h in hcols],
        "links": [
            {"rel": "self", "href": f"{HTTP}/{ds}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": LICENSE_URL, "type": "text/html",
             "title": "CC BY 4.0, (c) Vizzuality 2023"},
            {"rel": "about", "href": PAPER, "type": "text/html", "title": "Gassert et al. 2023, bioRxiv"},
            {"rel": "via", "href": LANDING, "type": "text/html",
             "title": "Source Cooperative: vizzuality/lg-land-carbon-data"},
            {"rel": "cite-as", "href": ZENODO, "type": "text/html", "title": "Zenodo record 10048050"},
            {"rel": "source", "href": raw["url"], "type": "image/tiff; application=geotiff; profile=cloud-optimized",
             "title": f"Upstream file {L['file']}"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            f"{layer}-cog": {
                "href": f"{HTTP}/{cog_key}",
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "title": f"{L['title']}: Cloud-Optimized GeoTIFF",
                "description": (f"Single-band Float32 COG in EPSG:4326, the upstream file {L['file']} "
                                f"unchanged. Units: {L['units']}. 0 means no impact; pixels outside the data "
                                f"(poleward of 85 degrees) are NaN, and the header declares no nodata value."),
                "roles": ["data"],
                "created": created,
                "raster:bands": [{"name": L["col"], "data_type": "float32", "nodata": "nan",
                                  "spatial_resolution": 100 if native == 9 else 1000,
                                  "unit": L["units"]}],
                **checksums[cog_key],
            },
            f"{layer}-hex": {
                "href": f"{HTTP}/{hex_glob}",
                "type": "application/x-parquet",
                "title": f"{L['title']}: H3 resolution {native}",
                "description": (f"One row per H3 resolution {native} cell the data cover: "
                                f"{L['col']} is the area-weighted mean of the source pixels in the "
                                f"cell (mean reducer). Average it over cells weighted by cell area; "
                                f"it is a per-area quantity, so a sum over cells is not a total."
                                + ("" if native == 9 else
                                   " The source is 1 km, so the native resolution is 8 and the "
                                   "table has no finer column.")),
                "roles": ["data"],
                "created": hex_created,
                "h3:native_resolution": native,
                "h3:parent_resolutions": parents,
            },
        },
        "renders": {layer: {"title": L["title"], "assets": [f"{layer}-cog"],
                            "colormap_name": L["colormap"], "rescale": [L["rescale"]]}},
    }

    os.makedirs(f"{OUT}/{ds}", exist_ok=True)
    json.dump(col, open(f"{OUT}/{ds}/collection.json", "w"), indent=2, ensure_ascii=False)
    readme = f"""# {L['title']}

{desc}

## Files

| Asset | Location |
|---|---|
| Cloud-Optimized GeoTIFF | `{HTTP}/{cog_key}` |
| H3 hex parquet (resolution {native}) | `s3://{BUCKET}/{hex_glob}` |

## DuckDB

```sql
INSTALL httpfs; LOAD httpfs; INSTALL h3 FROM community; LOAD h3;
CREATE SECRET (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path', REGION 'us-east-1');
SELECT h{native}, {L['col']}
FROM read_parquet('s3://{BUCKET}/{hex_glob}', hive_partitioning = true)
WHERE {L['col']} > 0 LIMIT 10;
```

## Map

The COG can be drawn by any COG tiler, for example TiTiler:

```
https://titiler.nrp-nautilus.io/cog/tiles/WebMercatorQuad/{{z}}/{{x}}/{{y}}?url={HTTP}/{cog_key}&colormap_name={L['colormap']}&rescale={','.join(str(x) for x in col['renders'][layer]['rescale'][0])}
```

## Columns

| Column | Description |
|---|---|
""" + "\n".join(f"| `{c['name']}` | {c['description']} |" for c in col["table:columns"]) + f"""

## License and citation

CC BY 4.0, (c) Vizzuality 2023 ({LICENSE_URL}). Cite as: {CITATION}
"""
    open(f"{OUT}/{ds}/README.md", "w").write(readme)
    children.append({"rel": "child", "href": f"./{layer}/collection.json", "type": "application/json",
                     "title": L["title"]})
    print("wrote", ds, "partitions", partitions[layer], "rescale", col["renders"][layer]["rescale"])

CAT_DESC = f"""Global gridded data for estimating the land-use change impacts of agricultural supply chains, prepared by Vizzuality for the LandGriffon service (Gassert et al. 2023): deforestation, carbon lost to deforestation, conversion of natural ecosystems to cropland, and the biodiversity intactness and forest landscape integrity of the converted land.

Two kinds of layer. Six impact layers at 100 m show where the impact happened (deforestation 2002-2022, deforestation carbon, cropland expansion into and reduction in natural ecosystems 2020-2022, and the intactness and integrity of converted land), hexed to H3 resolution 9. Five land-occupation layers at 1 km follow the statistical land-use change (sLUC) accounting method adapted to a 50 km radius: each pixel holds the impact within 50 km per hectare of human land use within 50 km, to be multiplied by the land footprint of production sourced from there. These are landscape-scale values, hexed to H3 resolution 8, and they are not limited to places that are farmed today.

The upstream README swaps the labels of the two 1 km biodiversity files; the file names, the paper and the processing code agree that natural_crop_bii_loss is biodiversity intactness and natural_crop_flii_loss is forest landscape integrity, and the collections here are labeled that way. The biodiversity-intactness 1 km layer is a two-year total, while the other four 1 km layers are yearly rates.

Source: {LANDING} (Zenodo {ZENODO}), CC BY 4.0, (c) Vizzuality 2023. Method: {PAPER}. Code: {CODE}."""
catalog = {
    "stac_version": "1.1.0",
    "type": "Catalog",
    "id": "commodities/landgriffon",
    "title": "LandGriffon land, carbon and biodiversity impact layers (Vizzuality 2023)",
    "description": CAT_DESC,
    "links": [
        {"rel": "self", "href": f"{HTTP}/landgriffon/catalog.json", "type": "application/json"},
        {"rel": "root", "href": ROOT, "type": "application/json"},
        {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
        {"rel": "license", "href": LICENSE_URL, "type": "text/html", "title": "CC BY 4.0, (c) Vizzuality 2023"},
        {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
        {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
    ] + children,
}
json.dump(catalog, open(f"{OUT}/landgriffon/catalog.json", "w"), indent=2, ensure_ascii=False)
open(f"{OUT}/landgriffon/README.md", "w").write(
    f"# {catalog['title']}\n\n{CAT_DESC}\n\n## Layers\n\n| Collection | Title |\n|---|---|\n"
    + "\n".join(f"| [{c['href'][2:].split('/')[0]}]({c['href']}) | {c['title']} |" for c in children)
    + f"\n\n## License and citation\n\nCC BY 4.0, (c) Vizzuality 2023. Cite as: {CITATION}\n")
print("wrote landgriffon/catalog.json with", len(children), "children")
