#!/usr/bin/env python3
"""Small corrections to live STAC records and READMEs left on the Portolan tracker (#1061).

    fix_records.py OUT     # needs gen_readme.py and make_thumbnails.py beside it

Writes only the files that change, under OUT/<bucket>/<path>/, from the live copies:
  * mcd12q2-061 qa-overall and numcycles: each raster class gets a `title` (PTL-CLS-002);
  * kelp-zones-eger-2026: STAC 1.1.0 (PTL-STR-001) and a thumbnail description (PTL-AST-010);
  * three CPAD/CCED and three LandMark collections: a README.md in their own folder, linked
    (PTL-FIL-001/003). They shared one folder until #1060;
  * public-indigenous: README and catalog give the licence its collections carry, CC BY-SA 4.0,
    and the README covers indicative-pt and the hex files as published;
  * williamson-act 2021 to 2025: thumbnails drawn without the parcel outlines, which cover the
    fill colours at state scale (as #1251 did for all-years).
A record already corrected is not written again, except the thumbnails, which are redrawn.
"""
import hashlib
import json
import os
import re
import sys

import gen_readme
import make_thumbnails as mt

NRP = "https://s3-west.nrp-nautilus.io"
BY, BYSA = (f"https://creativecommons.org/licenses/{k}/4.0/" for k in ("by", "by-sa"))
YEARS = range(2021, 2026)
README_FOR = ["public-cpad/cpad-holdings", "public-cpad/cpad-units", "public-cpad/cced",
              "public-indigenous/landmark/iplc-poly", "public-indigenous/landmark/iplc-pt",
              "public-indigenous/landmark/indicative-poly"]
OUT = sys.argv[1] if len(sys.argv) > 1 else "."


def live(path):
    return mt.get(f"{NRP}/{path}")


def write(path, data):
    p = f"{OUT}/{path}"
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "wb") as f:
        f.write(data if isinstance(data, bytes) else data.encode())


def dump(path, doc):
    write(path, json.dumps(doc, indent=2, ensure_ascii=False) + "\n")


def once(text, old, new):
    assert text.count(old) == 1, f"expected once, found {text.count(old)}: {old[:60]!r}"
    return text.replace(old, new)


def class_titles(doc):
    n = 0
    for a in doc["assets"].values():
        for b in a.get("raster:bands") or []:
            for i, c in enumerate(b.get("classification:classes") or []):
                if not c.get("title"):
                    # beside `name`; here the description already is the label
                    b["classification:classes"][i] = {
                        "value": c["value"], "name": c["name"], "title": c["description"],
                        **{k: v for k, v in c.items() if k not in ("value", "name", "title")}}
                    n += 1
    return n


def kelp(doc):
    t = doc["assets"]["thumbnail"]
    if doc["stac_version"] == "1.1.0" and t.get("description"):
        return False
    doc["stac_version"] = "1.1.0"
    t.setdefault("description", "Preview of the coastline segments, coloured by kelp type.")
    return True


def indigenous_readme(t):
    t = once(t, f"**License:** [CC BY 4.0]({BY})",
             f"**License:** [CC BY-SA 4.0]({BYSA}), under LandMark's "
             "[Terms of Service](https://landmark.wridata.org/LandMark/LandMark_Terms_of_Service_202408.pdf)")
    t = once(t, "| IPLC Point | 2,646 | Point | GeoParquet, PMTiles |",
             "| IPLC Point | 2,646 | Point | GeoParquet, PMTiles, H3 hex |")
    row = "| Indicative Polygon | 17,539 | Polygon | GeoParquet, PMTiles, H3 hex |"
    t = once(t, row, row + "\n| Indicative Point | 2,062 | Point | GeoParquet, PMTiles |")
    end = "**PMTiles source-layer:** `indicative-poly`\n"
    base = f"{NRP}/public-indigenous/landmark/indicative-pt"
    t = once(t, end, end + f"""
### Indicative Areas Point (`indicative-pt`)
Point locations of Indigenous communities and peoples in South America whose land boundaries LandMark does not map. The map tiles leave out the locations of peoples living in isolation. See [its README](./landmark/indicative-pt/README.md).

```
{base}.parquet
{base}.pmtiles
```

**PMTiles source-layer:** `indicative-pt`
""")
    t = once(t, "All polygon and point layers share the same schema:",
             "The layers share these fields. In `indicative-pt` most names are capitalized, as in the source "
             "(`Name`, `Country`):")
    t, n = re.subn(r"-- Query H3 hex index at resolution 8\n.*?```", """-- Areas reaching each H3 resolution-8 cell. Hex files are read over S3 (anonymous).
CREATE SECRET nrp (TYPE s3, ENDPOINT 's3-west.nrp-nautilus.io', URL_STYLE 'path');
SELECT h8, COUNT(DISTINCT _cng_fid) AS n_areas
FROM read_parquet('s3://public-indigenous/landmark/iplc-poly/hex/h0=*/data_0.parquet',
                  hive_partitioning = true)
GROUP BY h8
LIMIT 10;
```""", t, flags=re.S)
    assert n == 1
    t = once(t, "- Raw source files archived at `s3://public-indigenous/raw/`\n", "")
    t = once(t, "- H3 hex tiling at resolution 10 with parent resolutions 9, 8, 0\n",
             "- H3 hex: `iplc-poly` and `iplc-pt` at resolution 10 with parent resolutions 9, 8, 0; "
             "`indicative-poly` at resolution 8 with parent resolution 0\n")
    return re.sub(r"- `indicative-pt` \(point layer\) processing pending[^\n]*\n?",
                  "- `indicative-pt` has no H3 hex files\n", t)


def indigenous_catalog(doc):
    hit = [l for l in doc["links"] if l["rel"] == "license" and l["href"] == BY]
    for l in hit:
        l.update(href=BYSA, title="Creative Commons Attribution-ShareAlike 4.0 International")
    return bool(hit)


def edit(path, fn):
    doc = json.loads(live(path))
    if fn(doc):
        dump(path, doc)


def williamson(year):
    p = f"public-ca30x30/williamson-act/{year}"
    doc = json.loads(live(f"{p}/collection.json"))
    tmp = f"{OUT}/.tmp/{year}.parquet"
    os.makedirs(os.path.dirname(tmp), exist_ok=True)
    with open(tmp, "wb") as f:
        f.write(live(f"{p}.parquet"))
    key = next(k for k, a in doc["assets"].items() if {"style", "default"} <= set(a["roles"]))
    style = json.loads(mt.get(doc["assets"][key]["href"]))
    style["layers"] = [dict(l, paint=dict(l["paint"], **{"fill-opacity": 1}))
                       for l in style["layers"] if l["type"] == "fill"]
    png = mt.draw(style, tmp)
    os.remove(tmp)
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    sha = hashlib.sha256(png).hexdigest()
    doc["assets"]["thumbnail"].update({
        "description": f"Preview of the {year} parcels coloured by contract type: prime dark green, nonprime "
                       "light green, Farmland Security Zone orange, nonrenewal red, mixed purple, other gray.",
        "file:size": len(png), "file:checksum": "1220" + sha})
    write(f"{p}/thumbnail.png", png)
    dump(f"{p}/collection.json", doc)


def main():
    for v in ("qa-overall", "numcycles"):
        edit(f"public-phenology/mcd12q2-061/{v}/collection.json", class_titles)
    edit("public-coastal/kelp-zones-eger-2026/collection.json", kelp)
    edit("public-indigenous/catalog.json", indigenous_catalog)
    old = live("public-indigenous/README.md").decode()
    if BYSA not in old:
        write("public-indigenous/README.md", indigenous_readme(old))
    for p in README_FOR:
        doc = json.loads(live(f"{p}/collection.json"))
        url = f"{NRP}/{p}/collection.json"
        if any(l["rel"] == "describedby" for l in doc["links"]):
            continue
        text = gen_readme.readme(doc, url)
        if p.endswith("-pt"):  # points
            text = once(text, "type: 'fill'", "type: 'circle'").replace("  // 'line' or 'circle' for lines and points", "")
        write(f"{p}/README.md", text)
        doc["links"].append(dict(gen_readme.LINK))
        dump(f"{p}/collection.json", doc)
    for y in YEARS:
        williamson(y)


if __name__ == "__main__":
    main()
