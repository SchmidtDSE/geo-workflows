#!/usr/bin/env python3
"""STAC for the CCGP BioSample locations (#1175): the ccgp/biosamples collection, the new
public-ccgp bucket node, their READMEs, and the root catalog with one child link added.

Usage: gen_stac.py WORK OUT

WORK holds what the publish job downloaded:
  biosamples.parquet, hex/h0=*/data_0.parquet   the published data
  biosamples.checksums.json                     written by the generated checksums step
  provenance.json                               written by the stage job (harvest_biosamples.py)
  style.json, thumbnail.png                     drawn by cng-datasets style / vector-thumbnail
  root.json                                     the live root catalog
OUT receives catalog.json, README.md, root.json and biosamples/{collection.json, README.md,
styles/biosamples-taxon-group.json, thumbnail.png}. Every count, range and extent is measured
from the data here, never typed in.
"""
import hashlib
import json
import shutil
import sys
from pathlib import Path

import duckdb

BUCKET = "public-ccgp"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
NCBI_PROJECT = "https://www.ncbi.nlm.nih.gov/bioproject/720569"
CCGP = "https://www.ccgproject.org/"
CCGP_DATA = "https://www.ccgproject.org/data"
SPECIES_LIST = "https://www.ccgproject.org/s/CCGP_FullSpeciesList.xlsx"
POLICY = "https://www.ccgproject.org/s/CCGP-Spatial-Metadata-Policy.pdf"
NCBI_TERMS = "https://www.ncbi.nlm.nih.gov/home/about/policies/"
STYLE_REL = "styles/biosamples-taxon-group.json"

GROUPS = {"plant": "Plants and algae", "invert": "Invertebrates", "bird": "Birds",
          "mammal": "Mammals", "fish": "Fishes", "herp": "Reptiles and amphibians",
          "other": "Not on the CCGP species list and not matched to a group by genus"}

DESC = {
    "_cng_fid": "Feature id assigned at conversion, one per BioSample. It joins the GeoParquet, the PMTiles and the hex.",
    "taxon": "Taxon name as on the CCGP species list (genus and species). NCBI names that differ from the list's are matched through seven known synonyms. Taxa not on the list keep NCBI's organism name.",
    "common_name": "Common name from the CCGP species list. Empty for taxa not on the list or without a common name there.",
    "taxon_group": "Taxonomic group of the taxon, from the CCGP species list's group code. Values: "
                   + ", ".join(f"{k}={v}" for k, v in GROUPS.items()) + ".",
    "listing_status": "Conservation status as written in the CCGP species list: the state and federal listing, "
                      "using the California Natural Diversity Database abbreviations (FE federally endangered, "
                      "FT federally threatened, SE state endangered, ST state threatened, SR state rare), with a "
                      "subspecies name before the code where only a subspecies is listed. Unlisted plants carry "
                      "their NatureServe heritage rank and California Rare Plant Rank instead, for example "
                      "'G1/S1; 1B.1'. Empty for taxa with no status on the list. This is free text, not a coded "
                      "list: match with LIKE, for example listing_status LIKE '%FE%'.",
    "pis": "Principal investigators for the taxon, from the CCGP species list.",
    "in_ccgp_list": "True when the taxon is on the CCGP species list; false for the few NCBI organisms that are not.",
    "organism": "Organism name as recorded on the NCBI BioSample.",
    "taxid": "NCBI Taxonomy id of the organism.",
    "biosample": "NCBI BioSample accession, for example SAMN32619994. Unique per row.",
    "bioproject": "Accession of the CCGP BioProject the sample is linked to, for example PRJNA919087.",
    "bioproject_uid": "Numeric NCBI id of the same BioProject.",
    "collection_date": "Collection date as submitted to NCBI: a full date, a year and month, or a year. Empty where NCBI has none.",
    "geo_loc_name": "Place name as submitted to NCBI, usually country, state and locality.",
    "lat": "Latitude in decimal degrees, from the BioSample's lat_lon attribute. Empty where NCBI has no coordinates.",
    "lon": "Longitude in decimal degrees, from the BioSample's lat_lon attribute. Empty where NCBI has no coordinates.",
    "lat_lon_raw": "The lat_lon attribute exactly as on NCBI, including values such as 'not provided' and 'not collected'.",
    "tissue": "Tissue sampled, as submitted to NCBI.",
    "sex": "Sex of the sampled individual, as submitted to NCBI. Empty where not recorded.",
    "isolate": "Isolate or sample name given by the submitter.",
    "publication_date": "Date NCBI first made the BioSample public.",
    "geom": "Sample location as a point in longitude and latitude (OGC:CRS84). Null for samples without coordinates.",
    "bbox": "Bounding box of the point, for row-group filtering.",
    "h10": "H3 cell id at resolution 10, the cell holding the sample's point.",
    "h9": "H3 cell id at resolution 9.",
    "h8": "H3 cell id at resolution 8.",
    "h0": "H3 cell id at resolution 0, the partition key for hive-partitioned reads.",
}

STAC_TYPE = {"BIGINT": "int64", "UBIGINT": "uint64", "INTEGER": "int32", "VARCHAR": "string",
             "BOOLEAN": "boolean", "DOUBLE": "double", "DATE": "date"}
TILE_TYPE = {"int64": "Number", "uint64": "Number", "int32": "Number", "double": "Number",
             "string": "String", "boolean": "Boolean", "date": "String"}


def stac_type(t):
    if t.startswith("GEOMETRY"):
        return "geometry"
    if t.startswith("STRUCT"):
        return "struct"
    return STAC_TYPE[t]


def multihash(path):
    return "1220" + hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main(work, out):
    W, O = Path(work), Path(out)
    (O / "biosamples" / "styles").mkdir(parents=True, exist_ok=True)
    prov = json.loads((W / "provenance.json").read_text())
    sums = json.loads((W / "biosamples.checksums.json").read_text())["files"]
    root = json.loads((W / "root.json").read_text())
    accessed = prov["accessed"][:10]

    con = duckdb.connect()
    con.sql("INSTALL spatial; LOAD spatial;")
    gpq = str(W / "biosamples.parquet")
    hexg = str(W / "hex" / "h0=*" / "data_0.parquet")
    q = lambda s: con.sql(s).fetchall()
    cols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{gpq}'))")
    hcols = q(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{hexg}', hive_partitioning=false))")
    unknown = {c for c, _ in cols + hcols} - DESC.keys()
    assert not unknown, f"undocumented columns: {unknown}"

    n, npt, ntaxa, nlisted, xmin, ymin, xmax, ymax, y0, y1, p0, p1 = q(f"""
        SELECT count(*), count(geom), count(DISTINCT taxon),
               count(DISTINCT taxon) FILTER (WHERE listing_status IS NOT NULL),
               min(ST_X(geom)), min(ST_Y(geom)), max(ST_X(geom)), max(ST_Y(geom)),
               min(TRY_CAST(left(collection_date, 4) AS INT)), max(TRY_CAST(left(collection_date, 4) AS INT)),
               min(publication_date), max(publication_date)
        FROM read_parquet('{gpq}')""")[0]
    nhex, nhexfid, nh10 = q(f"SELECT count(*), count(DISTINCT _cng_fid), count(DISTINCT h10) FROM read_parquet('{hexg}')")[0]
    assert nhex == npt == nhexfid, (nhex, npt, nhexfid)
    assert n == prov["biosamples"], (n, prov["biosamples"])
    groups = dict(q(f"SELECT taxon_group, count(*) FROM read_parquet('{gpq}') GROUP BY 1"))
    assert set(groups) <= GROUPS.keys(), groups
    nmissing = n - npt
    outside = q(f"""SELECT geo_loc_name, biosample, taxon FROM read_parquet('{gpq}')
                    WHERE ST_X(geom) > -100""")
    assert len(outside) == 1 and outside[0][1] == "SAMN32619994", outside
    # Points whose NCBI place name is a state or country other than California.
    elsewhere = q(f"""
        SELECT CASE WHEN geo_loc_name LIKE 'Mexico%' THEN 'Baja California'
                    ELSE trim(split_part(split_part(geo_loc_name, ':', 2), ',', 1)) END AS place, count(*)
        FROM read_parquet('{gpq}')
        WHERE geom IS NOT NULL AND (geo_loc_name LIKE 'Mexico%'
              OR trim(split_part(split_part(geo_loc_name, ':', 2), ',', 1))
                 IN ('Oregon', 'Washington', 'Nevada', 'Utah', 'Arizona', 'Idaho'))
        GROUP BY 1 ORDER BY 2 DESC""")
    elsewhere_txt = ", ".join(f"{c} in {pl}" for pl, c in elsewhere)
    outside_ca = sum(c for _, c in elsewhere)
    hexfiles = sorted(k for k in sums if k.startswith("biosamples/hex/"))

    title = "California Conservation Genomics Project sample locations"
    description = (
        f"Where the tissue samples behind the California Conservation Genomics Project (CCGP) were collected. "
        f"Each row is one NCBI BioSample released under the CCGP umbrella BioProject PRJNA720569: "
        f"{n:,} samples of {ntaxa} taxa, {npt:,} of them with coordinates. "
        f"Each sample carries its taxon, common name, taxonomic group, conservation listing status and the "
        f"project's principal investigators, joined from the CCGP species list, along with NCBI's own "
        f"organism, accession, collection date, place name, tissue and sex.\n\n"
        f"The coordinates are as published on NCBI. CCGP's spatial data policy lets federally or state-listed "
        f"taxa withhold locality data, so some listed taxa have samples without coordinates, or are absent. "
        f"The {nmissing:,} samples without coordinates are kept with an empty geometry, so counts per taxon "
        f"are complete in the GeoParquet; they are not in the map tiles or the hex. "
        f"Nothing is clipped: most samples are in California, and NCBI's place names put {elsewhere_txt}. One sample is in France: a stinkwort "
        f"(Dittrichia graveolens) collected near Salon-de-Provence, where the plant is native; it is invasive "
        f"in California. Its coordinates match NCBI's place name and are not an error.\n\n"
        f"Each point was assigned to the one H3 cell at resolution 10 that holds it (cells of about 15,000 m²), "
        f"with parent cells at resolutions 9, 8 and 0. Samples in the same cell are not merged, so the hex has "
        f"one row per sample and counts of samples and taxa per cell are correct:\n\n"
        f"```sql\nSELECT h8, count(*) AS samples, count(DISTINCT taxon) AS taxa\n"
        f"FROM read_parquet('s3://{BUCKET}/biosamples/hex/h0=*/data_0.parquet')\nGROUP BY h8;\n```\n\n"
        f"Harvested from NCBI E-utilities on {accessed} by walking PRJNA720569 to its {prov['bioprojects']:,} "
        f"BioProjects and their BioSamples; {prov['endosymbiont_dropped']} BioSamples of bacterial "
        f"endosymbionts (Wolbachia, Blochmannia) were left out. "
        f"NCBI has no edition label for this metadata, and CCGP is still releasing samples, so the access date "
        f"identifies this version. The CCGP species list ({SPECIES_LIST}, {prov['species_list']['taxa']} taxa) was "
        f"fetched the same day: {prov['species_list']['bytes']:,} bytes, sha256 {prov['species_list']['sha256']}. "
        f"The joined table staged for conversion was {prov['csv']['bytes']:,} bytes, sha256 {prov['csv']['sha256']}.\n\n"
        f"Licence: NCBI places no restrictions on the use or distribution of the BioSample metadata it holds "
        f"({NCBI_TERMS}). The CCGP species list carries no stated licence; this collection uses only its "
        f"names, groups, listing status and investigator names. Cite the CCGP and the BioSample accessions."
    )

    # Columns: one dictionary on the collection; assets list name and type where they differ.
    dict_cols, seen = [], set()
    for c, t in cols + hcols:
        if c in seen:
            continue
        seen.add(c)
        e = {"name": c, "type": stac_type(t), "description": DESC[c]}
        if c == "taxon_group":
            e["values"] = [k for k in GROUPS if k in groups]
        if c == "sex":
            e["values"] = [v for (v,) in
                           q(f"SELECT DISTINCT sex FROM read_parquet('{gpq}') WHERE sex IS NOT NULL ORDER BY 1")]
        dict_cols.append(e)
    gpq_cols = [{"name": c, "type": stac_type(t)} for c, t in cols]
    hex_cols = [{"name": c, "type": stac_type(t)} for c, t in hcols]
    tile_cols = [{"name": c, "type": TILE_TYPE[stac_type(t)]} for c, t in cols if c not in ("geom", "bbox")]

    style = json.loads((W / "style.json").read_text())
    style["sources"]["data"]["url"] = "pmtiles://../../biosamples.pmtiles"
    style_path = O / "biosamples" / STYLE_REL
    style_path.write_text(json.dumps(style, indent=1, ensure_ascii=False) + "\n")
    shutil.copy(W / "thumbnail.png", O / "biosamples" / "thumbnail.png")

    def sized(key):
        s = sums[key]
        return {"created": s["created"], "file:size": s["file:size"], "file:checksum": s["file:checksum"]}

    def local(p):
        return {"file:size": p.stat().st_size, "file:checksum": multihash(p)}

    pm_href = f"{PUB}/biosamples.pmtiles"
    collection = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json",
            "https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json",
            "https://stac-extensions.github.io/storage/v2.0.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": "ccgp/biosamples",
        "title": title,
        "description": description,
        "license": "other",
        "providers": [
            {"name": "California Conservation Genomics Project", "roles": ["producer"], "url": CCGP},
            # Upstream distributor, not a host: the files are served from NRP (PTL-PRV-002).
            {"name": "National Center for Biotechnology Information (NCBI)", "url": NCBI_PROJECT},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
        ],
        "keywords": ["CCGP", "conservation genomics", "genetic samples", "BioSample", "NCBI",
                     "California", "biodiversity", "endangered species", "occurrences"],
        "extent": {
            "spatial": {"bbox": [[xmin, ymin, xmax, ymax]]},
            "temporal": {"interval": [[f"{y0}-01-01T00:00:00Z", f"{y1}-12-31T23:59:59Z"]]},
        },
        "created": prov["accessed"],
        "updated": max(sums[k]["created"] for k in sums),
        "sci:citation": (f"California Conservation Genomics Project. BioSample metadata of NCBI BioProject "
                         f"PRJNA720569 and its child BioProjects, retrieved through NCBI E-utilities on {accessed}. "
                         f"{NCBI_PROJECT}"),
        "table:columns": dict_cols,
        "partition:scheme": "hive",
        "partition:strategy": "h3",
        "partition:keys": [{"name": "h0", "type": "int64", "description": "H3 resolution-0 cell id"}],
        "partition:glob": f"s3://{BUCKET}/biosamples/hex/h0=*/data_0.parquet",
        "partition:file_count": len(hexfiles),
        "storage:schemes": {"nrp": {"type": "custom-s3", "platform": "https://s3-west.nrp-nautilus.io",
                                    "bucket": BUCKET}},
        "links": [
            {"rel": "self", "href": f"{PUB}/biosamples/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": NCBI_TERMS, "type": "text/html", "title": "NCBI policies: data use"},
            {"rel": "about", "href": CCGP_DATA, "type": "text/html", "title": "CCGP data"},
            {"rel": "via", "href": NCBI_PROJECT, "type": "text/html", "title": "NCBI BioProject PRJNA720569"},
            {"rel": "source", "href": NCBI_PROJECT, "type": "text/html", "title": "NCBI BioProject PRJNA720569"},
            {"rel": "related", "href": SPECIES_LIST,
             "type": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "title": "CCGP species list"},
            {"rel": "related", "href": POLICY, "type": "application/pdf", "title": "CCGP spatial metadata policy"},
            {"rel": "pmtiles", "href": pm_href, "type": "application/vnd.pmtiles",
             "title": "Sample locations (map tiles)", "pmtiles:layers": ["biosamples"]},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": {
            "biosamples-parquet": {
                "href": f"{PUB}/biosamples.parquet", "type": "application/vnd.apache.parquet",
                "title": "Sample table (GeoParquet)",
                "description": f"One row per BioSample, {n:,} rows; the {nmissing:,} without coordinates have an empty geometry.",
                "roles": ["data"], "table:columns": gpq_cols, **sized("biosamples.parquet"),
            },
            "biosamples-pmtiles": {
                "href": pm_href, "type": "application/vnd.pmtiles",
                "title": "Sample locations (map tiles)",
                "description": f"The {npt:,} samples with coordinates as points, in the layer 'biosamples'.",
                "roles": ["data", "visual"], "vector:layers": ["biosamples"], "table:columns": tile_cols,
                **sized("biosamples.pmtiles"),
            },
            "biosamples-hex": {
                "href": f"{PUB}/biosamples/hex/h0=*/data_0.parquet", "type": "application/vnd.apache.parquet",
                "title": "Samples by H3 cell (resolution 10)",
                "description": (f"One row per sample with coordinates ({nhex:,} rows in {nh10:,} cells at resolution 10), "
                                f"carrying all the sample's attributes. Each point lies in exactly one cell, so "
                                f"count(*) counts samples and count(DISTINCT taxon) counts taxa, at any resolution. "
                                f"The {nmissing:,} samples without coordinates have no hex cell, so they are "
                                f"only in the GeoParquet."),
                "roles": ["data"], "h3:native_resolution": 10, "h3:parent_resolutions": [9, 8, 0],
                "storage:refs": ["nrp"], "table:columns": hex_cols,
                "created": max(sums[k]["created"] for k in hexfiles),
            },
            "style-taxon-group": {
                "href": f"{PUB}/biosamples/{STYLE_REL}", "type": "application/vnd.mapbox.style+json",
                "title": "Samples by taxonomic group",
                "description": "Sample points coloured by taxonomic group: plants green, invertebrates purple, "
                               "birds blue, mammals brown, fishes teal, reptiles and amphibians orange.",
                "roles": ["style", "default"], **local(style_path),
            },
            "thumbnail": {
                "href": f"{PUB}/biosamples/thumbnail.png", "type": "image/png",
                "title": "Thumbnail",
                "description": "Preview of the samples in North America, drawn with the default style.",
                "roles": ["thumbnail"], **local(O / "biosamples" / "thumbnail.png"),
            },
        },
    }

    group_rows = "".join(f"| {GROUPS[g]} | {c:,} |\n" for g, c in sorted(groups.items(), key=lambda x: -x[1]))
    readme = f"""# {title}

{description}

## Contents

| Group | Samples |
|---|---:|
{group_rows}
## MapLibre GL JS

The PMTiles layer (`source-layer`) is `biosamples`.

```js
import {{ Protocol }} from 'pmtiles';
maplibregl.addProtocol('pmtiles', new Protocol().tile);
map.addSource('ccgp', {{ type: 'vector', url: 'pmtiles://{pm_href}' }});
map.addLayer({{
  id: 'ccgp-samples', type: 'circle', source: 'ccgp', 'source-layer': 'biosamples',
  paint: {{ 'circle-radius': 4, 'circle-color': ['match', ['get', 'taxon_group'],
    'plant', '#2e7d32', 'invert', '#7b1fa2', 'bird', '#1565c0', 'mammal', '#6d4c41',
    'fish', '#00838f', 'herp', '#ef6c00', '#9e9e9e'] }}
}});
```

## DuckDB

```sql
-- samples and taxa per listing status, from the full table
SELECT listing_status, count(*) AS samples, count(DISTINCT taxon) AS taxa
FROM read_parquet('{PUB}/biosamples.parquet')
GROUP BY 1 ORDER BY samples DESC;

-- samples per resolution-8 cell, to join with other H3 layers on h8 and h0
SELECT h8, h0, count(*) AS samples, count(DISTINCT taxon) AS taxa
FROM read_parquet('s3://{BUCKET}/biosamples/hex/h0=*/data_0.parquet')
GROUP BY h8, h0;
```

## Source

NCBI BioProject PRJNA720569 and its child BioProjects ({NCBI_PROJECT}); CCGP species list ({SPECIES_LIST}).
CCGP: {CCGP}. Spatial data policy: {POLICY}.
"""

    node = {
        "type": "Catalog",
        "stac_version": "1.1.0",
        "id": "ccgp",
        "title": "California Conservation Genomics Project",
        "description": ("Data from the California Conservation Genomics Project (CCGP), which is sequencing "
                        "genomes of species across California to inform conservation. Holds the locations "
                        "and metadata of the project's samples published on NCBI."),
        "links": [
            {"rel": "self", "href": f"{PUB}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": ROOT, "type": "application/json"},
            {"rel": "child", "href": "./biosamples/collection.json", "type": "application/json", "title": title},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
    }
    node_readme = f"""# California Conservation Genomics Project

{node['description']}

| Collection | Description |
|---|---|
| [{title}](./biosamples/collection.json) | {n:,} NCBI BioSamples of {ntaxa} taxa, as GeoParquet, PMTiles and H3 hex |
"""
    href = f"{PUB}/catalog.json"
    if not any(l.get("href") == href for l in root["links"]):
        root["links"].append({"rel": "child", "id": "ccgp", "href": href, "type": "application/json",
                              "title": node["title"]})

    (O / "biosamples" / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (O / "biosamples" / "README.md").write_text(readme)
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    (O / "README.md").write_text(node_readme)
    (O / "root.json").write_text(json.dumps(root, indent=1, ensure_ascii=False) + "\n")
    print(json.dumps({"samples": n, "with_coordinates": npt, "taxa": ntaxa, "listed_taxa": nlisted,
                      "hex_rows": nhex, "h10_cells": nh10, "hex_files": len(hexfiles),
                      "groups": groups, "outside_california": outside_ca,
                      "collection_years": [y0, y1], "published": [str(p0), str(p1)]}, indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
