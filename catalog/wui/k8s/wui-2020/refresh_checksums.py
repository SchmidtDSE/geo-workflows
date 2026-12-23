#!/usr/bin/env python3
"""Refresh file:size and file:checksum on a collection's assets from <dataset>.checksums.json.

    refresh_checksums.py COLLECTION.json CHECKSUMS.json BASE_URL

Edits COLLECTION.json in place. An asset is refreshed when its href, with BASE_URL
(e.g. https://s3-west.nrp-nautilus.io/public-wui/) removed, names a file in the
checksums file; every other asset is left as it is. Exits 1 if no asset matched.
"""
import json
import sys

coll_path, sums_path, base = sys.argv[1], sys.argv[2], sys.argv[3].rstrip("/") + "/"
coll = json.load(open(coll_path))
files = json.load(open(sums_path))["files"]

n = 0
for key, asset in coll.get("assets", {}).items():
    href = asset.get("href", "")
    if not href.startswith(base):
        continue
    f = files.get(href[len(base):])
    if f is None:
        continue
    old = (asset.get("file:size"), asset.get("file:checksum"))
    asset["file:size"] = f["file:size"]
    asset["file:checksum"] = f["file:checksum"]
    print(f"{key}: {old[0]} -> {f['file:size']}, checksum {'unchanged' if old[1] == f['file:checksum'] else 'updated'}")
    n += 1

if n == 0:
    sys.exit("no asset href matched a file in the checksums file")
json.dump(coll, open(coll_path, "w"), indent=2, ensure_ascii=False)
