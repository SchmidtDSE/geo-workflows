#!/usr/bin/env python3
"""Wallacea comparison baselines for Peru (#1236): the table nature-policy published at a pinned commit
of SchmidtDSE/nature-policy, copied unchanged, with the collection nature-policy/wallacea-baselines,
its README, and the public-nature-policy node with one child link and one README row added.

Usage: build.py WORK OUT

WORK holds baselines.parquet (sha256-checked by the publish job), provenance.json (source URL, commit,
access time, size, sha256) and the live node files catalog.json and README.md.
OUT receives wallacea-baselines/{baselines.parquet, collection.json, README.md}, catalog.json and README.md.

Counts, ranges and coded values are read from the data here, never typed in.
"""
import datetime as dt
import hashlib
import json
import shutil
import sys
from pathlib import Path

import duckdb

BUCKET = "public-nature-policy"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
NAME = "wallacea-baselines"
S3W = "https://s3-west.nrp-nautilus.io"

# Every input, as its collection in this catalog records it (licences read from the live STAC, #1236).
SOURCES = {
    "globio": ("GLOBIO 4 mean species abundance 2015", f"{S3W}/public-globio/globio-msa-2015-overall/collection.json"),
    "ghm": ("Global Human Modification", f"{S3W}/public-human-modification/ghm/collection.json"),
    "cgls": ("Copernicus Global Land Cover 2019 (CGLS-LC100)", f"{S3W}/public-land-cover/cgls-lc100-2019/collection.json"),
    "canopy": ("ETH global canopy height 2020", f"{S3W}/public-land-cover/canopy-height-2020/collection.json"),
    "iucn": ("IUCN Red List species richness 2025", f"{S3W}/public-iucn/collection.json"),
    "kba": ("Key Biodiversity Areas, March 2026", f"{S3W}/public-kba/kba-2026-03/sites/collection.json"),
    "ncp": ("Nature's contributions to people, biodiversity indicators", f"{S3W}/public-ncp/biodiversity-indicators/collection.json"),
    "carbon": ("Irrecoverable and vulnerable carbon (Conservation International)", f"{S3W}/public-carbon/collection.json"),
    "dem": ("Copernicus DEM GLO-90", f"{S3W}/public-dem/copernicus-glo90/collection.json"),
    "chelsa": ("CHELSA 2.1 bioclimate 1981-2010", f"{S3W}/public-bioclimate/chelsa-2-1/baseline-1981-2010/collection.json"),
    "cocoa": ("Forest Data Partnership cocoa probability, Peru 2024", f"{S3W}/public-commodities/fdap-2025b/cocoa-peru-2024/collection.json"),
    "wdpa": ("World Database on Protected Areas", f"{S3W}/public-wdpa/wdpa/collection.json"),
    "eco": ("WWF terrestrial ecoregions 2017", f"{S3W}/public-ecoregion/wwf-ecoregions-2017/collection.json"),
}
LICENSES = [  # (href, title): the restrictive terms first
    ("https://www.iucnredlist.org/terms/terms-of-use", "IUCN Red List Terms of Use (non-commercial)"),
    ("https://www.keybiodiversityareas.org/termsofservice", "KBA data Terms of Service (non-commercial)"),
    ("https://www.protectedplanet.net/en/legal", "WDPA Terms and Conditions (non-commercial)"),
    ("https://creativecommons.org/licenses/by-nc/4.0/", "CC BY-NC 4.0 (Conservation International vulnerable carbon)"),
    ("https://creativecommons.org/licenses/by/4.0/", "CC BY 4.0 (GLOBIO, gHM, CGLS-LC100, ETH canopy height, NCP, FDAP cocoa, ecoregions)"),
    ("https://spacedata.copernicus.eu/documents/20126/0/CSCDA_ESA_Mission-specific+Annex.pdf", "Copernicus DEM licence"),
    ("https://chelsa-climate.org/terms-of-use/", "CHELSA terms of use (CC0 1.0)"),
]

VARIABLES = {  # variable: (theme, definition)
    "msa": ("condition", "mean species abundance of all species (GLOBIO 4, 2015), 0-1, 1 = intact; from resolution 8 cells"),
    "msa_plants": ("condition", "mean species abundance of plants (GLOBIO 4, 2015), 0-1; from resolution 8 cells"),
    "msa_wbvert": ("condition", "mean species abundance of warm-blooded vertebrates (GLOBIO 4, 2015), 0-1; from resolution 8 cells"),
    "ghm": ("condition", "Global Human Modification index, 0-1, lower is less modified; from resolution 8 cells"),
    "forest_share": ("condition", "share of land in CGLS-LC100 2019 forest classes 111-126, 0-1, from the class fractions of "
                                  "resolution 9 cells weighted by area; land excludes no data (0, 255), permanent water (80) and open sea (200)"),
    "canopy_height": ("condition", "canopy height in metres (ETH 2020), mean per resolution 9 cell; cells without an estimate (built-up, water, snow) are left out"),
    "species_richness": ("context", "number of species whose ranges overlap (IUCN Red List 2025, combined richness); each resolution 5 "
                                    "cell holds the maximum of the 10 km source pixels, so the mean can be fractional"),
    "threatened_richness": ("context", "number of threatened species whose ranges overlap (IUCN Red List 2025), computed as species_richness"),
    "range_weighted_richness": ("context", "range-weighted species richness (IUCN Red List 2025), which rewards species with small ranges, computed as species_richness"),
    "kba_share": ("context", "share of the unit's area inside any Key Biodiversity Area (March 2026 sites, distinct resolution 8 cells), 0-1"),
    "ncp": ("context", "nature's contributions to people, biodiversity and natural habitat score, 0-20 (Chaplin-Kramer et al. 2019); from resolution 7 cells"),
    "vulnerable_carbon": ("carbon", "vulnerable carbon density in Mg C per hectare (Conservation International 2024), from the carbon of resolution 9 cells divided by their area"),
    "elevation": ("covariates", "elevation in metres (Copernicus DEM GLO-90), mean per resolution 9 cell"),
    "mean_temperature": ("covariates", "annual mean air temperature in degrees Celsius, 1981-2010 (CHELSA 2.1 bio1); from resolution 8 cells"),
    "annual_precipitation": ("covariates", "annual precipitation in millimetres, 1981-2010 (CHELSA 2.1 bio12); from resolution 8 cells"),
    "cocoa_probability": ("covariates", "probability of cocoa cultivation in 2024, 0-1 (Forest Data Partnership, Peru only), mean per resolution 9 cell"),
}
THEMES = {"condition": "ecological condition", "context": "biodiversity context", "carbon": "carbon",
          "covariates": "physical and land use covariates"}
ROLES = {"floor": "the low reference: cocoa pseudo-farms", "ceiling": "the high reference: protected areas"}
PRESETS = {"cocoa": "cocoa pseudo-farms, resolution 9 H3 cells with a 2024 cocoa probability of at least 0.5",
           "wdpa": "protected areas in the WDPA, excluding proposed sites and sites mostly at sea"}


def multihash(p):
    return "1220" + hashlib.sha256(Path(p).read_bytes()).hexdigest()


def main(work, out):
    W, O = Path(work), Path(out)
    D = O / NAME
    D.mkdir(parents=True, exist_ok=True)
    prov = json.loads((W / "provenance.json").read_text())
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    pq = D / "baselines.parquet"
    shutil.copyfile(W / "baselines.parquet", pq)
    con = duckdb.connect()
    q = lambda s: con.sql(s).fetchall()
    T = f"read_parquet('{pq}')"

    schema = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {T})")
    types = {"VARCHAR": "string", "INTEGER": "int32", "DOUBLE": "double", "BIGINT": "int64"}
    assert [c for c, _ in schema] == ["country", "role", "preset", "id", "name", "eco_id", "eco_name", "theme",
                                      "variable", "value", "w"], schema
    nrows = q(f"SELECT count(*) FROM {T}")[0][0]
    distinct = lambda c: [v for (v,) in q(f"SELECT DISTINCT {c} FROM {T} WHERE {c} IS NOT NULL ORDER BY 1")]
    coded = {c: distinct(c) for c in ("country", "role", "preset", "theme", "variable")}
    assert set(coded["variable"]) == set(VARIABLES), set(coded["variable"]) ^ set(VARIABLES)
    assert set(coded["theme"]) <= set(THEMES) and set(coded["role"]) <= set(ROLES) and set(coded["preset"]) <= set(PRESETS)
    bad = q(f"SELECT variable, theme FROM {T} GROUP BY ALL")
    assert all(VARIABLES[v][0] == t for v, t in bad), bad
    assert q(f"SELECT count(*) FROM {T} WHERE value IS NULL OR isnan(value) OR w IS NULL OR w <= 0")[0][0] == 0
    units = dict(q(f"SELECT role, count(DISTINCT id) FROM {T} GROUP BY 1"))
    neco = q(f"SELECT count(DISTINCT eco_id) FROM {T}")[0][0]
    ranges = {v: (lo, hi) for v, lo, hi in q(f"SELECT variable, min(value), max(value) FROM {T} GROUP BY 1")}

    vdesc = "; ".join(f"{v}={VARIABLES[v][1]} (observed {ranges[v][0]:.4g} to {ranges[v][1]:.4g})" for v in coded["variable"])
    DESC = {
        "country": "ISO 3166-1 alpha-2 code of the country the baselines were computed for. Values: PE=Peru.",
        "role": "Which reference the unit belongs to. Values: " + "; ".join(f"{k}={ROLES[k]}" for k in coded["role"]) + ".",
        "preset": "How the comparison units were defined. Values: " + "; ".join(f"{k}={PRESETS[k]}" for k in coded["preset"]) + ".",
        "id": "Identifier of the unit: the WDPA site id (WDPAID) for protected areas, the H3 resolution 9 cell id for cocoa pseudo-farms.",
        "name": "Name of the unit: the protected area's name in the WDPA, or the cell id again for a cocoa pseudo-farm.",
        "eco_id": "Ecoregion identifier (ECO_ID) in the WWF terrestrial ecoregions of 2017. A unit spanning several ecoregions has one row per ecoregion and variable.",
        "eco_name": "Ecoregion name (ECO_NAME) in the WWF terrestrial ecoregions of 2017.",
        "theme": "Group the variable belongs to. Values: " + "; ".join(f"{k}={THEMES[k]}" for k in coded["theme"]) + ".",
        "variable": "Metric the row reports. Values: " + vdesc + ".",
        "value": "The variable's area-weighted mean over the unit's H3 cells inside that ecoregion, rounded to 6 significant digits, in the variable's own units.",
        "w": "Area in square kilometres of the unit's cells in that ecoregion that have data for the variable: the weight to use when combining rows.",
    }
    dictionary = []
    for c, t in schema:
        e = {"name": c, "type": types[t], "description": DESC[c]}
        if c in coded:
            e["values"] = coded[c]
        dictionary.append(e)

    title = "Wallacea comparison baselines for Peru"
    description = (
        "Reference values the Wallacea comparison explorer ranks a plot against, for Peru. For every comparison unit, "
        "ecoregion and metric, the table gives the metric's area-weighted mean over the unit's H3 cells in that "
        "ecoregion. There are two sets of units: the floor, "
        f"{units.get('floor', 0):,} cocoa pseudo-farms (resolution 9 H3 cells where the Forest Data Partnership's 2024 "
        f"cocoa probability is at least 0.5), and the ceiling, {units.get('ceiling', 0):,} protected areas in the WDPA "
        f"(excluding proposed sites and sites mostly at sea). They span {neco} WWF ecoregions and "
        f"{len(coded['variable'])} metrics in four themes: ecological condition, biodiversity context, carbon, and "
        "physical and land use covariates. The table is long, one row per unit, ecoregion and variable, "
        f"{nrows:,} rows.\n\n"
        "To place a plot between the floor and the ceiling, compare its value with the distribution of each reference "
        "within the plot's ecoregion, weighting rows by w:\n\n"
        "```sql\nSELECT role, SUM(value * w) / SUM(w) AS weighted_mean,\n"
        "       quantile_cont(value, [0.1, 0.5, 0.9]) AS p10_p50_p90\n"
        f"FROM read_parquet('{PUB}/{NAME}/baselines.parquet')\n"
        "WHERE variable = 'msa' AND eco_id = 460\nGROUP BY role;\n```\n\n"
        "Every value was computed from public datasets in this catalog, listed as related links. A species theme the "
        "explorer also uses (area of habitat) is not included.\n\n"
        f"Computed by the Wallacea explorer's precompute step on 2026-10-29 and published by the nature-policy project "
        f"at commit {prov['commit']} of SchmidtDSE/nature-policy ({prov['url']}), {prov['size']:,} bytes, sha256 "
        f"{prov['sha256']}, retrieved {prov['accessed'][:10]}. The file is published unchanged.\n\n"
        "Licence: for non-commercial use only. The metrics derive from IUCN Red List data, Key Biodiversity Areas and "
        "the WDPA, each under non-commercial terms of use, and from Conservation International's vulnerable carbon "
        "(CC BY-NC 4.0); the other inputs are CC BY 4.0, CC0 or under the Copernicus DEM licence. Each source's terms "
        "are linked from this collection and must be followed, including attribution."
    )
    collection = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": f"nature-policy/{NAME}",
        "title": title,
        "description": description,
        "license": "other",
        "providers": [
            {"name": "Wallacea explorer (SchmidtDSE)", "roles": ["producer"], "url": "https://github.com/SchmidtDSE"},
            # Upstream distributor, not a host: the files are served from NRP (PTL-PRV-002).
            {"name": "nature-policy (SchmidtDSE)", "url": "https://github.com/SchmidtDSE/nature-policy"},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
        ],
        "keywords": ["Wallacea", "EUDR", "cocoa", "protected areas", "baselines", "Peru", "ecoregions",
                     "mean species abundance", "biodiversity"],
        "extent": {"spatial": {"bbox": [[-81.33, -18.35, -68.65, -0.04]]},
                   "temporal": {"interval": [["2026-10-29T00:00:00Z", "2026-10-29T00:00:00Z"]]}},
        "created": prov["accessed"],
        "updated": now,
        "sci:citation": (f"Wallacea comparison baselines for Peru (2026). SchmidtDSE/nature-policy, commit "
                         f"{prov['commit'][:12]}, {prov['page']}. Accessed {prov['accessed'][:10]}."),
        "table:columns": dictionary,
        "links": [
            {"rel": "self", "href": f"{PUB}/{NAME}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            *[{"rel": "license", "href": h, "type": "text/html", "title": t} for h, t in LICENSES],
            {"rel": "about", "href": prov["page"], "type": "text/html", "title": "Source in SchmidtDSE/nature-policy"},
            {"rel": "via", "href": prov["page"], "type": "text/html", "title": "Source in SchmidtDSE/nature-policy"},
            {"rel": "source", "href": prov["url"], "type": "application/vnd.apache.parquet", "title": "baselines.parquet at the pinned commit"},
            *[{"rel": "related", "href": h, "type": "application/json", "title": t} for t, h in SOURCES.values()],
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            "wallacea-baselines-parquet": {
                "href": f"{PUB}/{NAME}/baselines.parquet", "type": "application/vnd.apache.parquet",
                "title": "Baselines table",
                "description": f"{nrows:,} rows, one per comparison unit, ecoregion and variable.",
                "roles": ["data"], "created": now, "file:size": pq.stat().st_size, "file:checksum": multihash(pq),
                "table:row_count": nrows,
            },
        },
    }
    vrows = "".join(f"| `{v}` | {VARIABLES[v][0]} | {VARIABLES[v][1]} |\n" for v in coded["variable"])
    readme = (f"# {title}\n\n{description}\n\n## Variables\n\n| Variable | Theme | Definition |\n|---|---|---|\n{vrows}\n"
              f"The file is `{PUB}/{NAME}/baselines.parquet`. It is a table with no geometry, so there are no map tiles "
              "or H3 cells.\n")
    (D / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (D / "README.md").write_text(readme)

    # The bucket node: add one child link and one README row to the live files; change nothing else.
    node = json.loads((W / "catalog.json").read_text())
    child = {"rel": "child", "href": f"./{NAME}/collection.json", "type": "application/json", "title": title}
    if not any(l.get("href") == child["href"] for l in node["links"]):
        i = max(k for k, l in enumerate(node["links"]) if l["rel"] in ("child", "parent")) + 1
        node["links"].insert(i, child)
    old = ("and the GLAM land use characterization factors the app uses for biodiversity footprints.")
    new = ("the GLAM land use characterization factors the app uses for biodiversity footprints, and the Wallacea "
           "comparison baselines for Peru.")
    assert old in node["description"], node["description"]
    node["description"] = node["description"].replace(old, new)
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    nreadme = (W / "README.md").read_text().replace(old, new)
    if f"./{NAME}/collection.json" not in nreadme:
        nreadme = nreadme.rstrip("\n") + "\n" + (
            f"| [Wallacea comparison baselines](./{NAME}/collection.json) | {len(coded['variable'])} metrics for "
            f"{units.get('floor', 0):,} cocoa pseudo-farms and {units.get('ceiling', 0):,} protected areas in Peru, "
            f"by ecoregion |\n")
    (O / "README.md").write_text(nreadme)
    print(json.dumps({"rows": nrows, "units": units, "ecoregions": neco, "coded": coded}, indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
