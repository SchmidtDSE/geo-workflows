#!/usr/bin/env python3
"""STAC for the Movebank Data Repository per-package tables (#1223): one collection per package,
movebank/repository-packages/<package>, under the grouping catalog movebank/repository-packages, and
the public-movebank bucket node with one child link added.

Usage: gen_stac.py WORK OUT

WORK holds what the publish job prepared:
  manifest.json            the repository snapshot staged by mdr-1223/stage.yaml
  tables/<package>.json    written by package_tables.py beside each package's staged files
  mvb.json                 the Movebank Attribute Dictionary (NERC vocabulary MVB, JSON-LD)
  catalog.json, README.md  the live bucket node and its README
OUT receives catalog.json and README.md (the bucket node) and repository-packages/{catalog.json,
README.md, <package>/collection.json, <package>/README.md}. Counts, types, extents, sizes and
checksums come from tables/*.json, which package_tables.py measured on the files it wrote.
"""
import json
import re
import sys
from pathlib import Path

BUCKET = "public-movebank"
DS = "repository-packages"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
MDR = "https://www.movebank.org/cms/movebank-content/data-repository"
DICTIONARY = "https://www.movebank.org/cms/movebank-content/movebank-attribute-dictionary"
LICENCES = {
    "CC0-1.0": ("CC0 1.0 Universal", "https://creativecommons.org/publicdomain/zero/1.0/"),
    "CC-BY-4.0": ("Creative Commons Attribution 4.0 International", "https://creativecommons.org/licenses/by/4.0/"),
    "CC-BY-NC-4.0": ("Creative Commons Attribution-NonCommercial 4.0 International",
                     "https://creativecommons.org/licenses/by-nc/4.0/"),
}
RIGHTS = {"CC0 1.0 Universal": "CC0-1.0", "Attribution 4.0 International": "CC-BY-4.0",
          "Attribution-NonCommercial 4.0 International": "CC-BY-NC-4.0"}
STAC_TYPE = {"BIGINT": "int64", "DOUBLE": "double", "BOOLEAN": "boolean", "TIMESTAMP": "timestamp",
             "VARCHAR": "string", "GEOMETRY": "geometry"}
OURS = {
    "_cng_fid": "Row id assigned at conversion, numbering this package's location records from 0 in file order.",
    "source_file": "Name of the package file the row was read from (for a file inside a zip, the zip name and the file name).",
    "geom": "The location as a point (longitude and latitude, OGC:CRS84). Empty where the longitude or latitude is outside the valid range.",
}
# Notes added to the dictionary's definitions where it leaves a reader guessing what the values are.
NOTES = {
    "habitat": "Free text as the study owners wrote it.",
    "habitat-according-to": "Free text as the study owners wrote it.",
    "behavior-according-to": "Free text as the study owners wrote it.",
    "data-decoding-software": "Free text as the study owners wrote it.",
    "gsm:mcc-mnc": "Each value is a unique identifier of a mobile network operator in the ITU-T E.212 numbering plan.",
    "sigfox:country": "The values are ISO 3166-1 numeric country codes (for example 276 = Germany, 250 = France).",
}
CODED = re.compile(r"\bcategor|class code\b|code\b", re.I)  # as lint-stac-categorical.py reads a description
NOT_IN_DICTIONARY = ("A column the study owners named themselves; it is not in the Movebank Attribute Dictionary. "
                     "The package's README file, at its DOI, may explain it.")


def norm(s):
    return re.sub(r"[\s:_\-]+", " ", s.strip().lower())


def vocabulary(path):
    def val(x):
        if isinstance(x, dict):
            return x.get("@value")
        if isinstance(x, list):
            return val(x[0]) if x else None
        return x
    voc = {}
    for e in json.loads(Path(path).read_text())["@graph"]:
        label, d = val(e.get("skos:prefLabel")), val(e.get("skos:definition"))
        if label and d:
            # "...; Entity described: event" is bookkeeping, not meaning
            d = re.sub(r"\s*;?\s*Entity described:.*$", "", d.strip()).rstrip(" ;")
            voc[norm(label)] = d
    return voc


def describe(col, voc):
    if col in OURS:
        return OURS[col]
    for k in (norm(col), norm(col.split(":", 1)[-1]), norm(col.replace("-date", "-timestamp"))):
        if k in voc:
            return voc[k] + (" " + NOTES[col] if col in NOTES else "")
    return NOT_IN_DICTIONARY


def typed(v, ty):
    return int(v) if ty == "BIGINT" else float(v) if ty == "DOUBLE" else (v == "true") if ty == "BOOLEAN" else v


def strip_html(s):
    return re.sub(r"<[^>]+>", "", s or "").strip()


def bare_doi(doi):
    return re.sub(r"^(doi:|https?://(dx\.)?doi\.org/)", "", doi.strip())


def rfc3339(t):
    return f"{t[:10]}T{t[11:19] or '00:00:00'}Z" if t else None


def human_list(xs):
    xs = list(xs)
    return xs[0] if len(xs) == 1 else ", ".join(xs[:-1]) + " and " + xs[-1]


def collection(p, t, voc, accessed):
    key = p["handle"].split("/")[-1]
    spdx = RIGHTS[p["rights"]]
    doi = bare_doi(p["doi"])
    doi_url = f"https://doi.org/{doi}"
    loc, ref = t["locations.parquet"], t.get("reference-data.parquet")
    n, ngeom = loc["rows"], loc["rows_with_geometry"]
    stated = int(str(p["locations"]).replace(",", "")) if p["locations"] else None
    citation = strip_html(p["citation"])
    span = loc.get("time")
    d0, d1 = (span[0][:10], span[1][:10]) if span else (None, None)

    desc = [f"{p['title']}. Animal tracking data from the Movebank Data Repository, package {key}: {n:,} location "
            f"records" + (f" of {p['taxa'][0]}" if len(p["taxa"]) == 1 else
                          f" of {len(p['taxa'])} taxa ({human_list(p['taxa'])})" if p["taxa"] else "")
            + (f", recorded between {d0} and {d1}" if span else "") + "."]
    desc.append("The location table keeps every column the study owners published, under its Movebank name, with "
                "a point geometry; columns differ between studies with the tags and sensors used. "
                + ("The reference table describes the animals, tags and deployments, one row per deployment."
                   if ref else "The package publishes no reference data."))
    if ngeom < n:
        desc.append(f"{n - ngeom:,} records have a longitude or latitude outside the valid range; they are kept, "
                    f"with no geometry.")
    if stated is not None and stated != n:
        desc.append(f"The repository states {stated:,} location records for the package; the table has every "
                    f"row of its event files with both coordinates.")
    desc.append("For questions across studies, the same locations with the columns common to every study are in "
                "the collection movebank/repository-locations, with H3 hex cells and track lines:\n\n"
                f"```sql\nSELECT \"individual-local-identifier\", count(*) AS locations,\n"
                f"       min(\"timestamp\") AS first, max(\"timestamp\") AS last\n"
                f"FROM read_parquet('{PUB}/{DS}/{key}/locations.parquet')\nGROUP BY 1 ORDER BY locations DESC;\n```")
    desc.append(f"Licence: {LICENCES[spdx][0]} ({spdx}). Cite the data as: {citation}")
    files = "; ".join(f"{f['name']} ({f['size']:,} bytes, MD5 {f['md5']})" for f in p["files"])
    desc.append(f"Downloaded from the Movebank Data Repository on {accessed[:10]}; the repository publishes no "
                f"edition label. Package files: {files}.")

    cols, measured = {}, {}
    for c in loc["columns"] + (ref["columns"] if ref else []):
        cols.setdefault(c["name"], c["type"])
        if "values" in c:
            measured.setdefault(c["name"], set()).update(typed(v, c["type"]) for v in c["values"])
    dict_cols = []
    for c, ty in cols.items():
        e = {"name": c, "type": STAC_TYPE[ty], "description": describe(c, voc)}
        # A coded column carries its values, as measured; a controlled-list column with no value
        # in this package carries an empty list.
        free_text = NOTES.get(c, "").startswith("Free text")
        if c not in OURS and not free_text and (CODED.search(e["description"]) or re.search(r"(num|code|class)$", c, re.I)):
            if c in measured:
                e["values"] = sorted(measured[c], key=str)
            elif "controlled list" in e["description"]:
                e["values"] = []
        dict_cols.append(e)
    asset_cols = lambda info: [{"name": c["name"], "type": STAC_TYPE[c["type"]]} for c in info["columns"]]

    assets = {
        f"{key}-parquet": {
            "href": f"{PUB}/{DS}/{key}/locations.parquet", "type": "application/vnd.apache.parquet",
            "title": "Location records (GeoParquet)",
            "description": f"One row per location record, {n:,} rows, with every original column and a point geometry.",
            "roles": ["data"], "table:columns": asset_cols(loc),
            "created": loc["created"], "file:size": loc["file:size"], "file:checksum": loc["file:checksum"],
        },
    }
    if ref:
        assets[f"{key}-reference-data-parquet"] = {
            "href": f"{PUB}/{DS}/{key}/reference-data.parquet", "type": "application/vnd.apache.parquet",
            "title": "Reference data: animals, tags and deployments",
            "description": f"One row per tag deployment as the study owners give it, {ref['rows']:,} rows, every original column.",
            "roles": ["data"], "table:columns": asset_cols(ref),
            "created": ref["created"], "file:size": ref["file:size"], "file:checksum": ref["file:checksum"],
        }
    bbox = loc["bbox"] if ngeom else [-180, -90, 180, 90]
    updated = max(a["created"] for a in assets.values())
    c = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": f"movebank/{DS}/{key}",
        "title": p["title"],
        "description": "\n\n".join(desc),
        "license": spdx,
        "providers": [
            {"name": "Study owners (the authors named in the citation)", "roles": ["producer", "licensor"], "url": doi_url},
            {"name": "Movebank Data Repository", "url": MDR},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
        ],
        "keywords": ["Movebank", "animal movement", "animal tracking", "biologging", *p["taxa"]],
        "extent": {"spatial": {"bbox": [bbox]},
                   "temporal": {"interval": [[rfc3339(span[0]) if span else None, rfc3339(span[1]) if span else None]]}},
        "created": accessed,
        "updated": updated,
        "sci:doi": doi,
        "sci:citation": citation + f" Accessed {accessed[:10]}.",
        "table:columns": dict_cols,
        "links": [
            {"rel": "self", "href": f"{PUB}/{DS}/{key}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": LICENCES[spdx][1], "type": "text/html", "title": f"{LICENCES[spdx][0]} ({spdx})"},
            {"rel": "cite-as", "href": doi_url, "type": "text/html", "title": "Data package DOI"},
            {"rel": "about", "href": doi_url, "type": "text/html", "title": "Data package in the Movebank Data Repository"},
            {"rel": "via", "href": doi_url, "type": "text/html", "title": "Data package in the Movebank Data Repository"},
            {"rel": "source", "href": doi_url, "type": "text/html", "title": "Package files"},
            {"rel": "related", "href": "../../repository-locations/collection.json", "type": "application/json",
             "title": "All Movebank Data Repository locations, combined"},
            {"rel": "related", "href": DICTIONARY, "type": "text/html", "title": "Movebank Attribute Dictionary"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": assets,
    }
    readme = (f"# {p['title']}\n\n" + "\n\n".join(desc) + "\n\n## DuckDB\n\n```sql\n"
              f"-- locations with their deployment\nSELECT *\nFROM read_parquet('{PUB}/{DS}/{key}/locations.parquet')\nLIMIT 10;\n"
              + (f"\nSELECT *\nFROM read_parquet('{PUB}/{DS}/{key}/reference-data.parquet');\n" if ref else "")
              + f"```\n\nColumn names hold hyphens and colons, so quote them: `\"location-long\"`, `\"gps:hdop\"`.\n"
              f"Column definitions: the Movebank Attribute Dictionary, {DICTIONARY}.\n\n"
              f"## Source\n\n{citation}\n\nMovebank Data Repository, {MDR}.\n")
    summary = {"key": key, "rows": n, "stated": stated, "licence": spdx,
               "undocumented": [d["name"] for d in dict_cols if d["description"] == NOT_IN_DICTIONARY]}
    return c, readme, summary


def main(work, out):
    W, O = Path(work), Path(out)
    man = json.loads((W / "manifest.json").read_text())
    accessed = man["accessed"]
    voc = vocabulary(W / "mvb.json")
    built, summaries = [], []
    for p in sorted(man["packages"], key=lambda p: p["handle"]):
        key = p["handle"].split("/")[-1]
        tf = W / "tables" / f"{key}.json"
        if not tf.exists():
            continue
        t = json.loads(tf.read_text())
        if "locations.parquet" not in t:
            continue
        assert p["rights"] in RIGHTS, (key, p["rights"])
        c, readme, s = collection(p, t, voc, accessed)
        d = O / DS / key
        d.mkdir(parents=True, exist_ok=True)
        (d / "collection.json").write_text(json.dumps(c, indent=1, ensure_ascii=False) + "\n")
        (d / "README.md").write_text(readme)
        built.append((key, p["title"], s["rows"], c["license"]))
        summaries.append(s)

    total = sum(r for _, _, r, _ in built)
    lic = {}
    for _, _, r, l in built:
        lic.setdefault(l, [0, 0])
        lic[l][0] += 1
        lic[l][1] += r
    title = "Movebank Data Repository packages"
    cat_desc = (f"Each data package of the Movebank Data Repository as its own collection, {len(built)} in all: "
                f"its location records with every column the study owners published, and its reference data on "
                f"the animals, tags and deployments. {total:,} location records in all. Each collection carries "
                f"its package's licence, DOI and citation. For questions across studies, use the combined "
                f"collection movebank/repository-locations, which has the columns common to every study, H3 hex "
                f"cells and track lines.")
    cat = {
        "type": "Catalog", "stac_version": "1.1.0",
        "stac_extensions": ["https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json"],
        "id": f"movebank/{DS}", "title": title,
        "description": cat_desc,
        "links": [
            {"rel": "self", "href": f"{PUB}/{DS}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
            *[{"rel": "child", "href": f"./{k}/collection.json", "type": "application/json", "title": ti}
              for k, ti, _, _ in built],
        ],
    }
    lic_txt = "\n".join(f"| {LICENCES[l][0]} | `{l}` | {k} | {r:,} |" for l, (k, r) in sorted(lic.items()))
    rows = "\n".join(f"| [{k}](./{k}/collection.json) | {ti} | {r:,} | `{l}` |" for k, ti, r, l in built)
    (O / DS).mkdir(parents=True, exist_ok=True)
    (O / DS / "catalog.json").write_text(json.dumps(cat, indent=1, ensure_ascii=False) + "\n")
    (O / DS / "README.md").write_text(
        f"# {title}\n\n{cat_desc}\n\n## Licences\n\n| Licence | SPDX | Packages | Location records |\n"
        f"|---|---|---:|---:|\n{lic_txt}\n\n## Packages\n\n| Package | Title | Location records | Licence |\n"
        f"|---|---|---:|---|\n{rows}\n")

    node = json.loads((W / "catalog.json").read_text())
    href = f"./{DS}/catalog.json"
    if not any(l.get("href") == href for l in node["links"]):
        i = max(k for k, l in enumerate(node["links"]) if l["rel"] == "child") + 1
        node["links"].insert(i, {"rel": "child", "href": href, "type": "application/json", "title": title})
    old = [l for l in (W / "README.md").read_text().splitlines(keepends=True) if href not in l]
    node_readme = ("".join(old).rstrip("\n") + "\n" + f"| [{title}]({href}) | {len(built)} data packages, each "
                   f"with its location records (all original columns) and reference data, as GeoParquet |\n")
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    (O / "README.md").write_text(node_readme)

    und = {}
    for s in summaries:
        for c in s["undocumented"]:
            und[c] = und.get(c, 0) + 1
    print(json.dumps({"collections": len(built), "location_records": total, "licences": lic,
                      "differs_from_stated": [(s["key"], s["rows"], s["stated"]) for s in summaries
                                              if s["stated"] is not None and s["stated"] != s["rows"]],
                      "undocumented_columns": sorted(und.items(), key=lambda kv: -kv[1])}, indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
