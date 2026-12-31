#!/usr/bin/env python3
"""Update the live species-ranges collection and README for the repaired files (#1284).

    patch_stac.py LIVE.json OUT.json LIVE.md OUT.md PARQUET_SHA256 PARQUET_SIZE \\
        PMTILES_SHA256 PMTILES_SIZE TIME

Sizes and checksums are measured on the files by the publish job; nothing else changes except the
file dates and one provenance sentence.
"""
import json
import sys

OLD = "merged into one table and reprojected from NAD83 to WGS84."
NEW = OLD + (" On {day} the polygon of the northern sea otter's Southwest Alaska population (RANGE_ID "
             "74328), which crosses 180 degrees longitude, was corrected in the GeoParquet and the map tiles.")

live, out, live_md, out_md, pq_sha, pq_size, pm_sha, pm_size, time = sys.argv[1:]
doc = json.load(open(live, encoding="utf-8"))
assert doc["id"] == "usfws/species-ranges" and doc["description"].count(OLD) == 1
assert doc["description"].endswith(OLD), "already patched"
doc["description"] = doc["description"].replace(OLD, NEW.format(day=time[:10]))
for key, sha, size in (("species-ranges-parquet", pq_sha, pq_size),
                       ("species-ranges-pmtiles", pm_sha, pm_size)):
    a = doc["assets"][key]
    assert len(sha) == 64
    a.update({"created": time, "file:size": int(size), "file:checksum": "1220" + sha})
doc["updated"] = time
with open(out, "w", encoding="utf-8") as fh:
    fh.write(json.dumps(doc, indent=2, ensure_ascii=False) + "\n")
readme = open(live_md, encoding="utf-8").read()
assert readme.count(OLD) == 1
with open(out_md, "w", encoding="utf-8") as fh:
    fh.write(readme.replace(OLD, NEW.format(day=time[:10])))
