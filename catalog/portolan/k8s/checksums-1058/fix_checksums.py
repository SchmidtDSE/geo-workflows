#!/usr/bin/env python3
"""Add file:size and file:checksum to a collection's single-file assets (#1058).

    fix_checksums.py <live.json> <new.json> <bucket/key of the collection>

Decision on #1058 (Carl, 2026-11-29): every asset carries `file:size` and a multihash
`file:checksum` (Portolan PORTO-CORE-028/029, rashid PTL-AST-003). Not on an asset whose href
is a STAC file, and not on the hex glob (a divergence until portolan-spec#278).

Each asset on NRP that lacks a checksum is read once over the internal endpoint with
cng-datasets' own `compute_checksums` (the code `cng-datasets checksums` runs), which records
the object's LastModified as it lists it. The object is HEADed again afterwards and the asset
is left alone if it changed meanwhile, so a checksum is never of bytes that are already gone.
An asset that already carries a checksum is kept as it is.

Prints one tag per asset (SUM <key> / CHANGED <key> / MISSING <key>). Exit 0 when new.json was
written, 3 when nothing changed.
"""
import json
import posixpath
import re
import sys
from collections import defaultdict

from cng_datasets.storage.checksums import compute_checksums, s3_client

PUBLIC = "https://s3-west.nrp-nautilus.io/"
STAC = re.compile(r"(collection|catalog|stac-collection)\.json$", re.I)


def nrp_path(href: str, coll_dir: str) -> str | None:
    if href.startswith("s3://"):
        return href[5:]
    if href.startswith(PUBLIC):
        return href[len(PUBLIC):].split("?", 1)[0]
    if not href.startswith(("http://", "https://")):
        return posixpath.normpath(posixpath.join(coll_dir, href))
    return None


def targets(doc: dict, coll_key: str) -> dict[str, list[str]]:
    """{bucket/key: [asset keys]} of the single-file NRP assets still lacking a checksum."""
    coll_dir = coll_key.rsplit("/", 1)[0]
    out = defaultdict(list)
    for name, a in (doc.get("assets") or {}).items():
        if not isinstance(a, dict) or a.get("file:checksum"):
            continue
        p = nrp_path(a.get("href") or "", coll_dir)
        if not p or p.startswith("..") or p.endswith("/") or re.search(r"[*{\[]", p) \
                or STAC.search(p):
            continue
        out[p].append(name)
    return out


def main(live: str, new: str, coll_key: str) -> int:
    doc = json.load(open(live))
    want = targets(doc, coll_key)
    if not want:
        return 3
    client = s3_client()
    by_bucket = defaultdict(list)
    for p in want:
        by_bucket[p.split("/", 1)[0]].append(p)
    changed = False
    for bucket, paths in by_bucket.items():
        present = []
        for p in paths:
            try:
                client.head_object(Bucket=bucket, Key=p.split("/", 1)[1])
                present.append(p)
            except Exception:
                print(f"MISSING {p}")
        if not present:
            continue
        files = compute_checksums([f"s3://{p}" for p in present], workers=4,
                                  client=client)["files"]
        for p in present:
            key = p.split("/", 1)[1]
            entry = files[key]
            head = client.head_object(Bucket=bucket, Key=key)
            now = head["LastModified"].strftime("%Y-%m-%dT%H:%M:%SZ")
            if now != entry["created"] or head["ContentLength"] != entry["file:size"]:
                print(f"CHANGED {p}")
                continue
            for name in want[p]:
                doc["assets"][name]["file:size"] = entry["file:size"]
                doc["assets"][name]["file:checksum"] = entry["file:checksum"]
            changed = True
            print(f"SUM {p}")
    if not changed:
        return 3
    with open(new, "w") as f:
        json.dump(doc, f, indent=2, ensure_ascii=False)
        f.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:4]))
