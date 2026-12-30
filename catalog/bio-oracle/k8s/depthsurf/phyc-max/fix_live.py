#!/usr/bin/env python3
"""Correct the published bio-oracle/depthsurf/phyc-max record in place (#1061).

    fix_live.py <collection.json> <README.md>

gen_stac.py cannot rebuild it: its provenance.json went with the raw files. This makes the same two
corrections: the partition key's type is int64 (the partition extension's schema has no unsigned
type, rashid PTL-EXT-001), and the README gives the registered Parquet media type. The `h0` entry in
`table:columns` keeps the file's own type. Rewrites both files; safe to run again.
"""
import json
import sys

coll, readme = sys.argv[1:3]
doc = json.load(open(coll))
key, = doc["partition:keys"]
assert key["name"] == "h0" and key["type"] in ("uint64", "int64"), key
key["type"] = "int64"
with open(coll, "w") as f:
    json.dump(doc, f, indent=2, ensure_ascii=False)
    f.write("\n")
text = open(readme).read().replace("application/x-parquet", "application/vnd.apache.parquet")
with open(readme, "w") as f:
    f.write(text)
