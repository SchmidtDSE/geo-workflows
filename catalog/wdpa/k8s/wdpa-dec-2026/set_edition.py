#!/usr/bin/env python3
"""Turn the live June 2026 WDPA collection, README and styles into the December 2026 ones (#542).

  set_edition.py LIVE_DIR OUT_DIR PEOPLE_PARQUET CHECKSUMS_JSON

LIVE_DIR holds collection.json, README.md, wdpa.json and wdpa-iucn-cat.json as published, the bucket's
README as bucket-README.md, and the new thumbnail.png.
Every text edit must match exactly once, so a changed live file stops the job instead of leaving
June's figures in place. Counts were measured on the staged December files (2027-01-01 and 02);
the people figures are read from the staged table, sizes and checksums from hexbuild's file.
"""
import json
import pathlib
import sys
from datetime import datetime, timezone

live, out, people, sums = (pathlib.Path(a) for a in sys.argv[1:5])
out.mkdir(parents=True, exist_ok=True)
NOW = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
PMT = "https://s3-west.nrp-nautilus.io/public-wdpa/wdpa.pmtiles"


def sub(text, pairs, where):
    for old, new in pairs:
        n = text.count(old)
        if n != 1:
            sys.exit(f"{where}: expected one match, found {n}: {old[:90]!r}")
        text = text.replace(old, new)
    return text


import duckdb
w = duckdb.connect().execute(f"SELECT exact_union/1e6, exact_union_pp/1e6, paper_union_pp/1e6 "
               f"FROM read_parquet('{people}') WHERE country = 'WORLD'").fetchone()

c = json.loads((live / "collection.json").read_text())
c["description"] = sub(c["description"], [
    ("**Current edition: June 2026** (Protected Planet `WDPA_poly_Jun2026`): 306,985 parcels belonging to 305,162 protected areas",
     "**Current edition: December 2026** (Protected Planet `WDPA_poly_Dec2026`): 483,211 parcels belonging to 481,736 protected areas"),
    ("**Protected Planet's figures are not a plain union.**",
     "**Changes since June 2026.** India went from 63 parcels to 193,846, mainly reserve and protected forests, which explains "
     "most of the increase in parcels; the area they cover rose from 26,000 to 575,000 km². New Zealand's covered area fell from "
     "1.34 to 0.92 million km², as several benthic protection areas and seamount closures left the database. Germany (162,000 to "
     "84,000 km²) and Poland (130,000 to 68,000 km²) also fell, mainly through landscape protection areas, and Panama rose from "
     "111,000 to 194,000 km². Worldwide the gains and losses nearly cancel, from 56.2 to 56.4 million km². These areas count "
     "overlaps once and leave out proposed sites. A change between editions can be a change in reporting rather than in "
     "protection on the ground.\n\n**Protected Planet's figures are not a plain union.**"),
    ("WHERE trim(NO_TAKE) = 'All';   -- 816 sites (857 parcels)", "WHERE NO_TAKE = 'All';   -- 826 sites (867 parcels)"),
    ("(1,166 parcels in this edition)", "(4,445 parcels in this edition)"),
    ("344 parcels; national", "300 parcels; national"),
    (" This build replaced, in November 2026, an earlier one that assigned a cell to a parcel only when the cell's centre lay inside it and indexed the 1,297 parcels of 5,000 km² or more at resolution 8 only.", ""),
    ("so the two differ by up to about 1.6% on a few large parcels", "so the two differ by up to about 2% on a few large parcels"),
    ("2,179 sites with polygon boundaries in the June 2026 edition", "2,122 sites with polygon boundaries in the December 2026 edition"),
    ("236.0 million inside WDPA or WD-OECM sites, 212.6 million with Protected Planet's filters",
     f"{w[0]:.1f} million inside WDPA (December 2026) or WD-OECM (May 2026) sites, {w[1]:.1f} million with Protected Planet's filters"),
    ("comes out about 6% higher, because", "came out about 6% higher on the June 2026 edition, because"),
    ("that cell rule alone gives 261.4 million on this data", f"that cell rule alone gives {w[2]:.1f} million on this data"),
], "description")
c["description"] += (
    "\n\n**Source and access.** Downloaded on 2027-01-01 from Protected Planet's December 2026 public release "
    "(`WDPA_Dec2026_Public.zip`, posted 2026-12-01). The staged copy, `raw/wdpa-dec-2026/WDPA_Dec2026_Public.gdb`, came from an "
    "archive of 1,937,980,602 bytes with SHA-256 `ebd4c28763d17bc0d9109cf94ac70a6757662147b37fc7e2bf8064baaf5de742`. "
    "Leading and trailing spaces were removed from text values.")
c["summaries"]["wdpa:edition"] = ["Dec2026"]
c["summaries"]["wdpa:source_layer"] = ["WDPA_poly_Dec2026"]
c["extent"]["temporal"]["interval"] = [["1800-01-01T00:00:00Z", "2026-12-31T23:59:59Z"]]
c["sci:citation"] = sub(c["sci:citation"], [("June 2026", "December 2026"),
    ("www.protectedplanet.net.", "www.protectedplanet.net. Accessed 2027-01-01.")], "citation")
c["updated"] = NOW
link = next(l for l in c["links"] if l["rel"] == "pmtiles")
link["href"], link["pmtiles:layers"] = PMT, ["wdpa"]

A = c["assets"]
a = A["wdpa-parquet"]
a["description"] = sub(a["description"], [
    ("The GeoParquet metadata declares the CRS as EPSG:4326, so DuckDB reads `SHAPE` as `GEOMETRY('EPSG:4326')`. Layers declared `OGC:CRS84`, such as `wetlands-ramsar`, hold",
     "The GeoParquet metadata declares the CRS as OGC:CRS84, so DuckDB reads `SHAPE` as `GEOMETRY('OGC:CRS84')`. Layers declared `EPSG:4326` hold"),
    ("306,985 parcels belonging to 305,162", "483,211 parcels belonging to 481,736"),
], "wdpa-parquet")
a = A["wdpa-pmtiles"]
a["href"], a["vector:layers"] = PMT, ["wdpa"]
a["description"] = ("Vector tiles for MapLibre GL JS, zooms 0 to 14. The MapLibre `source-layer` is `wdpa`, also given in "
                    "`vector:layers`. At zooms 0 to 6 the smallest parcels are left out to keep tiles small, so use the "
                    "GeoParquet or hex files, not the tiles, for counts and areas.")
a = A["wdpa-hex"]
a["description"] = sub(a["description"], [
    ("692.2M rows", "696.2M rows"),
    ("by up to about 1.6% on", "by up to about 2% on"),
    (" This build replaced, in November 2026, a centre-of-cell build that indexed the 1,297 parcels of 5,000 km² or more at resolution 8 only.", ""),
    ("STATUS_YR 0 means the year is unknown, so filter STATUS_YR > 0 before comparing years.",
     "STATUS_YR 0 means the year is unknown, so filter STATUS_YR > 0 before comparing years. 138 parcels in India carry years before 1800, which look like years of another calendar."),
], "wdpa-hex")
a = A["wdpa-people-by-country-parquet"]
a["description"] += " Built from WDPA December 2026 and WD-OECM May 2026."
for k in ("wdpa-rollup-h8", "wdpa-rollup-h6"):
    A[k]["created"] = NOW
for k in ("wdpa-parquet", "wdpa-pmtiles", "wdpa-hex", "wdpa-people-by-country-parquet"):
    A[k]["created"] = NOW

cols = {t["name"]: t for t in c["table:columns"]}
def col(name, pairs):
    cols[name]["description"] = sub(cols[name]["description"], pairs, name)
col("_cng_fid", [("1..306985", "1..483211")])
col("SITE_ID", [("306,985 parcels, 305,162 distinct", "483,211 parcels, 481,736 distinct")])
col("SITE_PID", [("306,985 distinct", "483,211 distinct")])
col("NO_TAKE", [(" Upstream WDPA stores the fully-no-take class as 'All ' with a trailing space, so match it whitespace-insensitively, e.g. WHERE trim(NO_TAKE) = 'All'.", "")])
cols["NO_TAKE"]["values"] = ["All", "Part", "None", "Not Reported", "Not Applicable"]
col("STATUS_YR", [("(0 if unknown)", "(0 if unknown). 138 parcels in India carry years before 1800, which look like years of another calendar")])
col("CONS_OBJ", [("Not Applicable where not recorded", "Not Applicable or Not Reported where not recorded")])
cols["CONS_OBJ"]["values"] = ["Not Applicable", "Primary", "Not Reported"]
col("INLND_WTRS", [("Values: Not Applicable, Not Reported.", "Values: Measures in place, No measures in place, Not Applicable, Not Reported. All but two parcels are Not Applicable or Not Reported.")])
cols["INLND_WTRS"]["values"] = ["Not Applicable", "Not Reported", "Measures in place", "No measures in place"]
col("OECM_ASMT", [("'Not Applicable' for these PA records.", "'Not Applicable' for these PA records, apart from one 'Not Reported'.")])

ck = json.loads(sums.read_text())["files"]
byname = {pathlib.PurePosixPath(k).name: v for k, v in ck.items()}
def stamp(asset, entry):
    asset["file:size"], asset["file:checksum"] = entry["file:size"], entry["file:checksum"]
stamp(A["wdpa-parquet"], byname["wdpa.parquet"])
stamp(A["wdpa-pmtiles"], byname["wdpa.pmtiles"])

import hashlib
def local(asset, path):
    b = path.read_bytes()
    asset["file:size"], asset["file:checksum"] = len(b), "1220" + hashlib.sha256(b).hexdigest()
local(A["wdpa-people-by-country-parquet"], people)
for key, f in (("style-wdpa", "wdpa.json"), ("style-wdpa-iucn-cat", "wdpa-iucn-cat.json")):
    s = (live / f).read_text()
    if s.count("wdpa-june-2026") != 5:
        sys.exit(f"{f}: unexpected number of layer names")
    s = s.replace("../../wdpa-june-2026.pmtiles", "../../wdpa.pmtiles").replace("wdpa-june-2026", "wdpa")
    (out / f).write_text(s)
    local(A[key], out / f)

r = (live / "README.md").read_text()
r = sub(r, [
    ("**Current edition: June 2026** (`WDPA_poly_Jun2026`) — **306,985** parcels belonging to\n**305,162** protected areas.",
     "**Current edition: December 2026** (`WDPA_poly_Dec2026`): **483,211** parcels belonging to\n**481,736** protected areas. Most of the increase since June 2026 (306,985 parcels) is\nIndia's reserve and protected forests."),
    ("| PMTiles | `wdpa-june-2026.pmtiles` |", "| PMTiles | `wdpa.pmtiles` |"),
    ("up to ~1.6% on", "up to ~2% on"),
    ("- This build (November 2026) replaced one that assigned cells by their centre point and\n  indexed the 1,297 parcels of 5,000 km² or more at resolution 8 only.\n", ""),
    ("WHERE trim(NO_TAKE) = 'All';   -- 816 protected areas, 857 parcels", "WHERE NO_TAKE = 'All';   -- 826 protected areas, 867 parcels"),
    ("(currently `wdpa-june-2026`) — read it from there rather than\nhard-coding:", "and is `wdpa`:"),
    ("public-wdpa/wdpa-june-2026.pmtiles'", "public-wdpa/wdpa.pmtiles'"),
    ("'source-layer': 'wdpa-june-2026'", "'source-layer': 'wdpa'"),
    ("Protected Areas (WDPA), June 2026*, Cambridge, UK.", "Protected Areas (WDPA), December 2026*, Cambridge, UK, accessed 2027-01-01."),
], "README")
(out / "README.md").write_text(r)

# The bucket README still described the hex builds that were replaced in November 2026.
b = (live / "bucket-README.md").read_text()
i, j = b.index("The two hex layers are at different resolutions."), b.index("## Per-collection details")
b = b[:i] + """Both hex layers are indexed at H3 resolution 9, with `cover_frac` giving the share of each cell inside
the parcel. Take the largest `cover_frac` per cell over both layers, so that overlapping sites count
once, and weight it by the cell's area.

```sql
-- combined PA + OECM area (km²), proposed protected areas left out
-- 58.6 million km² worldwide. The whole world takes a few minutes; add a filter on ISO3 to both
-- parts for one country.
WITH cell AS (
  SELECT h9, cover_frac FROM read_parquet('https://s3-west.nrp-nautilus.io/public-wdpa/wdpa/hex/h0=*/data_0.parquet')
  WHERE STATUS <> 'Proposed'
  UNION ALL
  SELECT h9, cover_frac FROM read_parquet('https://s3-west.nrp-nautilus.io/public-wdpa/wdoecm-may-2026/hex/h0=*/data_0.parquet')
),
best AS (SELECT h9, MAX(cover_frac) AS f FROM cell GROUP BY h9)
SELECT SUM(f * h3_cell_area(h9, 'km^2')) AS pa_plus_oecm_km2 FROM best;
```

WDPA is the December 2026 edition and WD-OECM the May 2026 one, so a combined figure mixes the two.

""" + b[j:]
b = b.replace("stac-collection.json", "collection.json")
(out / "bucket-README.md").write_text(b)
local(A["thumbnail"], live / "thumbnail.png")
text = json.dumps(c, indent=2, ensure_ascii=False)
(out / "collection.json").write_text(text)
for name, t in (("collection", text), ("README", r)):
    for bad in ("wdpa-june-2026", "306,985 distinct", "Jun2026", "trim(NO_TAKE)"):
        if bad in t:
            sys.exit(f"{name} still says {bad}")
print("world people, millions:", [round(x, 1) for x in w])
