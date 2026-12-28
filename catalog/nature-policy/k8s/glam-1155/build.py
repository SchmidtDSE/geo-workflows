#!/usr/bin/env python3
"""GLAM 1.0 land use characterization factors (#1155): the nine factor tables of Zenodo record
10114493 as parquet, the collection nature-policy/glam-1.0, its README, and the public-nature-policy
node with one child link and one README row added.

Usage: build.py WORK OUT

WORK holds the nine CSVs as downloaded from Zenodo (MD5-checked by the publish job), provenance.json
(access time, sizes, md5, sha256) and the live node files catalog.json and README.md.
OUT receives glam-1.0/{<table>.parquet, collection.json, README.md}, catalog.json and README.md.

The CSVs are Latin-1 and use the string NA for missing values. NA is also the realm code for the
Nearctic, so realm is never read as missing. Every column keeps its CSV name. Counts, values and
types are read from the data here, never typed in.
"""
import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

import duckdb

BUCKET = "public-nature-policy"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
NAME = "glam-1.0"
DOI = "https://doi.org/10.5281/zenodo.10114493"
PAPER = "https://doi.org/10.1021/acs.est.3c04191"
LIFECYCLE = "https://www.lifecycleinitiative.org/activities/life-cycle-assessment-data-and-methods/global-guidance-for-life-cycle-impact-assessment-indicators-and-methods-glam/"
CC_BY = "https://creativecommons.org/licenses/by/4.0/"

TABLES = {  # file stem: (title, what one row is)
    "CF": ("Ecoregions by species group", "ecoregion, land use class and species group (plants, amphibians, birds, mammals, reptiles)"),
    "CF_kingdom": ("Ecoregions by kingdom", "ecoregion, land use class and kingdom (plants, animals)"),
    "CF_domain": ("Ecoregions, all species", "ecoregion and land use class, for all species groups together (domain Eukaryota)"),
    "CF_country": ("Countries by species group", "country, land use class and species group"),
    "CF_kingdom_country": ("Countries by kingdom", "country, land use class and kingdom"),
    "CF_domain_country": ("Countries, all species", "country and land use class, for all species groups together"),
    "CF_global": ("Global by species group", "land use class, species group and weighting"),
    "CF_kingdom_global": ("Global by kingdom", "land use class, kingdom and weighting"),
    "CF_domain_global": ("Global, all species", "land use class and weighting, for all species groups together"),
}
SORT = ["eco_name", "romnam", "habitat", "species_group", "kingdom", "weighting"]

REALMS = {"AA": "Australasia", "AN": "Antarctic", "AT": "Afrotropic", "IM": "Indomalaya", "NA": "Nearctic",
          "NT": "Neotropic", "OC": "Oceania", "PA": "Palearctic"}
BIOMES = {1: "Tropical and subtropical moist broadleaf forests", 2: "Tropical and subtropical dry broadleaf forests",
          3: "Tropical and subtropical coniferous forests", 4: "Temperate broadleaf and mixed forests",
          5: "Temperate conifer forests", 6: "Boreal forests and taiga",
          7: "Tropical and subtropical grasslands, savannas and shrublands",
          8: "Temperate grasslands, savannas and shrublands", 9: "Flooded grasslands and savannas",
          10: "Montane grasslands and shrublands", 11: "Tundra", 12: "Mediterranean forests, woodlands and scrub",
          13: "Deserts and xeric shrublands", 14: "Mangroves"}
QUALITY = {
    "original": "original estimate (for globally aggregated factors: mostly original, with proxies only where there is current land use)",
    "proxy_intensity": "the intensity level was missing; derived from a factor of the same ecoregion and land use type at another intensity, rescaled",
    "proxy_type": "the land use type was missing; derived from the biome's average regional factor for light use and the ecoregion's global extinction probability, rescaled to the intensity",
    "proxy_gep": "the global extinction probability was missing (global factors only); estimated from the biome's average per unit area and the ecoregion's area",
    "proxy_partial": "some but not all species groups were missing (aggregated factors only); aggregated from partly original and partly proxy values",
    "proxy_neighbours": "the country was missing (country factors only); the average of the three nearest neighbouring countries",
    "proxy": "proxies were used even where there is no current land use (global factors only)",
}

APPROACH = {"avg": "average approach", "mar": "marginal approach"}
SCALE = {"reg": "regional relative species loss (share of the ecoregion's or region's species lost)",
         "glo": "global relative species loss (regional loss weighted by global extinction probability)"}
KIND = {"occ": ("Land occupation", "PDF/m²"), "tra": ("Land transformation", "PDF·yr/m²")}


def cf_desc(c):
    p = c.split("_")  # CF, occ|tra, avg|mar, reg|glo [, rsd]
    kind, unit = KIND[p[1]]
    base = (f"{kind} characterization factor, {APPROACH[p[2]]}, {SCALE[p[3]]}, in {unit} "
            "(potentially disappeared fraction of species per square metre).")
    if len(p) == 5:
        return (f"Relative standard deviation of the matching {c[:-4]} value, a measure of the spatial uncertainty "
                "introduced by aggregating ecoregions to a country or the globe.")
    return base + " Empty where GLAM gives no factor."


DESC = {
    "realm": "Biogeographic realm of the ecoregion (WWF codes, Olson et al. 2001). Values: "
             + ", ".join(f"{k}={v}" for k, v in REALMS.items()) + ". NA is the Nearctic, not a missing value.",
    "biome": "Biome of the ecoregion (WWF numbers, Olson et al. 2001). Values: "
             + ", ".join(f"{k}={v}" for k, v in BIOMES.items()) + ".",
    "eco_id": "Ecoregion identifier in the WWF terrestrial ecoregions of Olson et al. (2001), combining the realm, "
              "biome and ecoregion numbers, for example 10101. These are not the identifiers of the 2017 ecoregions.",
    "eco_name": "Ecoregion name (Olson et al. 2001).",
    "species_group": "Species group the factor covers: one of the five groups, or in the aggregated tables the kingdom (Animalia, Plantae) or the domain (Eukaryota, all species together).",
    "kingdom": "Kingdom the factor or its species group belongs to. Empty in the tables for all species together (domain Eukaryota).",
    "habitat_id": "Identifier of the land use class, as used in GLAM's land_use.tif. A value ending in .5 is a merged "
                  "class combining the two classes with the identifiers either side of it.",
    "habitat": "Land use type and intensity, for example Cropland_Intense. Types: cropland, pasture, plantation, "
               "managed forest, urban; intensities: minimal, light, intense. Some intensities were merged where the "
               "data could not tell them apart.",
    "objectid": "Object identifier of the country in GLAM's country boundaries.",
    "iso3cd": "ISO 3166-1 alpha-3 code of the country.",
    "romnam": "Romanized name of the country.",
    "m49code": "UN M49 country code (3 digits), stored as a number without its leading zeros, so 4 is 004, Afghanistan. It names the same country as iso3cd and romnam.",
    "weighting": "What the ecoregion factors were weighted by when aggregated to the globe: the area of current "
                 "land use of the class (land_use) or the ecoregion's area (ecoregion_area).",
    "quality": "Data quality of the globally aggregated factors. Values: original=mostly original estimates, with "
               "proxies only where there is current land use; proxy=proxies used even where there is no current "
               "land use.",
    "quality_reg": "Data quality of the regional factors. Values: " + "; ".join(f"{k}={v}" for k, v in QUALITY.items()) + ".",
    "quality_glo": "Data quality of the global factors. Values: " + "; ".join(f"{k}={v}" for k, v in QUALITY.items()) + ".",
}


def stac_type(t):
    return {"BIGINT": "int64", "INTEGER": "int32", "DOUBLE": "double", "VARCHAR": "string",
            "BOOLEAN": "boolean"}[t]


def multihash(p):
    return "1220" + hashlib.sha256(Path(p).read_bytes()).hexdigest()


def main(work, out):
    W, O = Path(work), Path(out)
    D = O / NAME
    D.mkdir(parents=True, exist_ok=True)
    prov = json.loads((W / "provenance.json").read_text())
    accessed = prov["accessed"][:10]
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    con = duckdb.connect()
    q = lambda s: con.sql(s).fetchall()

    # Pass 1: decode to UTF-8 and detect each table's column types.
    detected = {}
    for stem in TABLES:
        raw = (W / f"{stem}.csv").read_bytes()
        if not raw.isascii():  # Latin-1 as the record says: such bytes are not also valid UTF-8
            try:
                raw.decode("utf-8")
                sys.exit(f"{stem}.csv decodes as UTF-8; it is not the Latin-1 file expected")
            except UnicodeDecodeError:
                pass
        utf8 = W / f"{stem}.utf8.csv"
        utf8.write_text(raw.decode("latin-1"), encoding="utf-8")
        # Types as DuckDB detects them with NA read as missing; then read every column as text and
        # apply NA -> NULL and the cast to every column but realm, where NA is the Nearctic.
        # (force_not_null cannot do this: it turns a matched NA into an empty string.)
        detected[stem] = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM "
                           f"read_csv('{utf8}', header=true, nullstr='NA'))")
    # One type per column name across the nine tables: a column that is whole numbers in one table
    # and decimals in another (habitat_id, whose merged classes end in .5) is DOUBLE in all of them.
    unified = {}
    for stem in TABLES:
        for c, t in detected[stem]:
            u = unified.setdefault(c, t)
            if u != t:
                assert {u, t} <= {"BIGINT", "DOUBLE"}, (c, u, t, stem)
                unified[c] = "DOUBLE"

    # Pass 2: convert.
    schemas, counts = {}, {}
    for stem in TABLES:
        utf8 = W / f"{stem}.utf8.csv"
        types = [(c, unified[c]) for c, _ in detected[stem]]
        cols = [c for c, _ in types]
        sel = ", ".join('"realm"' if c == "realm" else f"CAST(NULLIF(\"{c}\", 'NA') AS {t}) AS \"{c}\""
                        for c, t in types)
        rel = f"(SELECT {sel} FROM read_csv('{utf8}', header=true, all_varchar=true))"
        order = ", ".join(f'"{c}"' for c in SORT if c in cols)
        con.sql(f"COPY (SELECT * FROM {rel} ORDER BY {order}) TO '{D / (stem + '.parquet')}' "
                f"(FORMAT parquet, COMPRESSION zstd)")
        pq = f"read_parquet('{D / (stem + '.parquet')}')"
        schemas[stem] = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {pq})")
        assert [c for c, _ in schemas[stem]] == cols, (stem, "column order changed")
        n = q(f"SELECT count(*) FROM {pq}")[0][0]
        nraw = sum(1 for _ in open(utf8, encoding="utf-8")) - 1
        assert n == nraw, (stem, n, nraw)
        if "realm" in cols:
            assert q(f"SELECT count(*) FROM {pq} WHERE realm IS NULL")[0][0] == 0, (stem, "realm read as null")
            assert set(r for (r,) in q(f"SELECT DISTINCT realm FROM {pq}")) <= set(REALMS), stem
        counts[stem] = n

    allcols = {}
    for stem in TABLES:
        for c, t in schemas[stem]:
            st = stac_type(t)
            if c in allcols:
                assert allcols[c] == st, (c, allcols[c], st, stem)
            allcols[c] = st
    for c in allcols:
        if c.startswith("CF_"):
            DESC.setdefault(c, cf_desc(c))
    missing = set(allcols) - set(DESC)
    assert not missing, f"undocumented columns: {missing}"

    def distinct(c):
        vals = set()
        for stem in TABLES:
            if c in dict(schemas[stem]):
                vals |= {v for (v,) in q(f"SELECT DISTINCT \"{c}\" FROM read_parquet('{D / (stem + '.parquet')}') "
                                         f"WHERE \"{c}\" IS NOT NULL")}
        return sorted(vals)

    coded = {c: distinct(c) for c in ("realm", "biome", "species_group", "kingdom", "habitat", "weighting",
                                      "quality", "quality_reg", "quality_glo") if c in allcols}
    assert set(coded["quality"]) <= {"original", "proxy"}, coded["quality"]
    assert set(coded["weighting"]) <= {"land_use", "ecoregion_area"}, coded["weighting"]
    assert set(coded.get("biome", [])) <= set(BIOMES), coded.get("biome")
    for c in ("quality_reg", "quality_glo"):
        assert set(coded[c]) <= set(QUALITY), (c, coded[c])
    DESC["species_group"] += " Values: " + ", ".join(coded["species_group"]) + "."
    DESC["kingdom"] += " Values: " + ", ".join(coded["kingdom"]) + "."

    dictionary = []
    for c, st in allcols.items():
        e = {"name": c, "type": st, "description": DESC[c]}
        if c in coded:
            e["values"] = coded[c]
        dictionary.append(e)

    neco = q(f"SELECT count(DISTINCT eco_id) FROM read_parquet('{D / 'CF_domain.parquet'}')")[0][0]
    nctry = q(f"SELECT count(DISTINCT iso3cd) FROM read_parquet('{D / 'CF_domain_country.parquet'}')")[0][0]
    nhab = len(coded["habitat"])
    files = prov["files"]

    assets = {}
    for stem, (ttl, row) in TABLES.items():
        p = D / f"{stem}.parquet"
        key = "glam-" + stem.lower().replace("_", "-") + "-parquet"
        assets[key] = {
            "href": f"{PUB}/{NAME}/{stem}.parquet", "type": "application/vnd.apache.parquet",
            "title": f"{ttl} ({stem})",
            "description": f"{counts[stem]:,} rows, one per {row}. Converted unchanged from {stem}.csv.",
            "roles": ["data"], "created": now, "file:size": p.stat().st_size, "file:checksum": multihash(p),
            "table:row_count": counts[stem],
            "table:columns": [{"name": c, "type": stac_type(t)} for c, t in schemas[stem]],
        }

    staged = "; ".join(f"{f}, {v['size']:,} bytes, sha256 {v['sha256']}" for f, v in sorted(files.items()))
    title = "GLAM 1.0 land use characterization factors for biodiversity"
    description = (
        "Characterization factors from the UNEP Life Cycle Initiative's Global Guidance for Life Cycle Impact "
        "Assessment (GLAM) 1.0, which turn an area of land use into a potential loss of species. Each factor gives the "
        "potentially disappeared fraction of species (PDF) per square metre of land occupied (PDF/m²) or transformed "
        "(PDF·yr/m²) for a land use type and intensity in a place. They cover plants, amphibians, birds, mammals and "
        f"reptiles, five land use types (cropland, pasture, plantations, managed forests, urban) at up to three "
        f"intensities ({nhab} classes), and {neco} terrestrial ecoregions (Olson et al. 2001), aggregated also to "
        f"{nctry} countries and to the globe (Scherer et al. 2023).\n\n"
        "The nine tables are the nine CSV files of the Zenodo record, converted to parquet with every column and "
        "column name kept: three spatial levels (ecoregion, country, global), each by species group, by kingdom "
        "(plants, animals), and for all species together (domain Eukaryota). Each factor comes in eight variants: "
        "occupation or transformation (occ, tra), average or marginal approach (avg, mar), and regional or global "
        "species loss (reg, glo). Country and global tables add a relative standard deviation (_rsd) for each. "
        "quality_reg and quality_glo say whether a factor is an original estimate or a proxy.\n\n"
        "Text was converted from Latin-1 to UTF-8, and the string NA was read as a missing value except in realm, "
        "where NA is the code for the Nearctic. Rows are sorted by ecoregion or country name, then land use class, "
        "so a filter on both reads little of the file:\n\n"
        "```sql\nSELECT eco_name, habitat, CF_occ_avg_reg, CF_occ_avg_glo, quality_reg\n"
        f"FROM read_parquet('{PUB}/{NAME}/CF_domain.parquet')\n"
        "WHERE eco_name = 'Admiralty Islands lowland rain forests' AND habitat = 'Cropland_Intense';\n```\n\n"
        "The ecoregions are the 2001 WWF ecoregions, whose identifiers (eco_id) differ from those of the 2017 "
        "ecoregions elsewhere in this catalog, so join on eco_id only to 2001 data.\n\n"
        f"Downloaded from Zenodo record 10114493 ({DOI}), version 1.0.0 of 2023-11-11, on {accessed}. Files as "
        f"staged: {staged}.\n\n"
        "Licence: CC BY 4.0. Cite the Zenodo record and Scherer et al. (2023), Environmental Science & Technology, "
        f"{PAPER}."
    )
    collection = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/version/v1.2.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": f"nature-policy/{NAME}",
        "title": title,
        "description": description,
        "version": "1.0.0",
        "license": "CC-BY-4.0",
        "providers": [
            {"name": "Laura Scherer, Francesca Rosa, Zhongxiao Sun, Ottar Michelsen, Valeria De Laurentiis, "
                     "Alexandra Marques, Stephan Pfister, Francesca Verones", "roles": ["producer", "licensor"],
             "url": DOI},
            {"name": "UNEP Life Cycle Initiative (GLAM)", "roles": ["producer"], "url": LIFECYCLE},
            # Upstream distributor, not a host: the files are served from NRP (PTL-PRV-002).
            {"name": "Zenodo", "url": DOI},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
        ],
        "keywords": ["GLAM", "life cycle assessment", "LCA", "characterization factors", "land use",
                     "biodiversity footprint", "species loss", "PDF", "ecoregions", "UNEP Life Cycle Initiative"],
        "extent": {"spatial": {"bbox": [[-180, -90, 180, 90]]},
                   "temporal": {"interval": [["2023-11-11T00:00:00Z", "2023-11-11T00:00:00Z"]]}},
        "created": prov["accessed"],
        "updated": now,
        "sci:doi": "10.5281/zenodo.10114493",
        "sci:citation": ("Scherer L, Rosa F, Sun Z, Michelsen O, De Laurentiis V, Marques A, Pfister S, Verones F "
                         "(2023) Biodiversity impact assessment considering land use intensities and fragmentation "
                         f"[data set], version 1.0.0. Zenodo. {DOI}. Accessed {accessed}."),
        "sci:publications": [{"doi": "10.1021/acs.est.3c04191",
                              "citation": ("Scherer L, Rosa F, Sun Z, Michelsen O, De Laurentiis V, Marques A, "
                                           "Pfister S, Verones F (2023) Biodiversity impact assessment considering "
                                           "land use intensities and fragmentation. Environmental Science & "
                                           "Technology 57(48):19612-19623.")}],
        "table:columns": dictionary,
        "links": [
            {"rel": "self", "href": f"{PUB}/{NAME}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": CC_BY, "type": "text/html", "title": "CC BY 4.0"},
            {"rel": "about", "href": DOI, "type": "text/html", "title": "Zenodo record 10114493"},
            {"rel": "via", "href": DOI, "type": "text/html", "title": "Zenodo record 10114493"},
            {"rel": "source", "href": DOI, "type": "text/html", "title": "Zenodo record 10114493"},
            {"rel": "cite-as", "href": DOI, "type": "text/html"},
            {"rel": "related", "href": PAPER, "type": "text/html", "title": "Scherer et al. 2023"},
            {"rel": "related", "href": LIFECYCLE, "type": "text/html", "title": "GLAM, UNEP Life Cycle Initiative"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": assets,
    }
    rows = "".join(f"| `{s}.parquet` | {TABLES[s][0]} | {counts[s]:,} |\n" for s in TABLES)
    readme = (f"# {title}\n\n{description}\n\n## Tables\n\n| File | Contents | Rows |\n|---|---|---:|\n{rows}\n"
              f"Each file is at `{PUB}/{NAME}/<file>`. These are tables with no geometry, so there are no map tiles "
              "or H3 cells.\n")
    (D / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (D / "README.md").write_text(readme)

    # The bucket node: add one child link and one README row to the live files; change nothing else.
    node = json.loads((W / "catalog.json").read_text())
    child = {"rel": "child", "href": f"./{NAME}/collection.json", "type": "application/json", "title": title}
    if not any(l.get("href") == child["href"] for l in node["links"]):
        i = max(k for k, l in enumerate(node["links"]) if l["rel"] in ("child", "parent")) + 1
        node["links"].insert(i, child)
    node["description"] = ("Data published for the nature-policy app, which helps companies work through "
                           "nature-related regulation and disclosure (EUDR, ESRS, TNFD). It holds a text corpus of the "
                           "regulations and guidance the app's chat quotes, and the GLAM land use characterization "
                           "factors the app uses for biodiversity footprints.")
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    nreadme = (W / "README.md").read_text()
    row = (f"| [GLAM 1.0 land use factors](./{NAME}/collection.json) | Land use characterization factors for "
           f"{neco} ecoregions, {nctry} countries and the globe, in nine tables |\n")
    if f"./{NAME}/collection.json" not in nreadme:
        nreadme = nreadme.rstrip("\n") + "\n" + row
    nreadme = nreadme.replace(
        "It holds a text corpus of the regulations and guidance the app's chat quotes.",
        "It holds a text corpus of the regulations and guidance the app's chat quotes, and the GLAM land use "
        "characterization factors the app uses for biodiversity footprints.")
    (O / "README.md").write_text(nreadme)
    print(json.dumps({"rows": counts, "ecoregions": neco, "countries": nctry, "habitats": nhab,
                      "coded": {k: v for k, v in coded.items() if k != "habitat"}}, indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
