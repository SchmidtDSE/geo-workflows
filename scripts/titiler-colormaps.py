#!/usr/bin/env python3
"""Publish each categorical COG render's colormap to TiTiler by name (#1226).

A render with an inline class `colormap` of hundreds of entries (LANDFIRE EVT: 856) makes a
tile URL longer than TiTiler accepts. TiTiler on titiler.nrp-nautilus.io resolves a
`colormap_name` it does not know from s3://public-titiler/colormaps/<name>.json
(boettiger-lab/nautilus#15). For every render with an inline `colormap` whose band carries
`classification:classes`, this script

  1. writes public-titiler/colormaps/<name>.json, {"<value>": [r, g, b, 255], ...}, from the
     render's own colours;
  2. sets renders.<key>.colormap_name = <name> in the live collection, keeping the inline
     `colormap` (apps build legends from it), through scripts/stac-publish-guard.py.

<name> is the collection id with `/` as `-`, `--`, the render key; lowercase, [a-z0-9-] only.
The colormap is uploaded before the collection names it, so a published name never 400s.
A render already carrying its name is left alone, and its colormap file rewritten only if
it differs (rclone --checksum). Idempotent.

usage (in a job with RCLONE_REMOTE=nrp, beside portolan-layout.py and the guard):
  titiler-colormaps.py GUARD [--only <collection id>]... [--dry-run]
"""
import argparse
import datetime
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("portolan_layout", os.path.join(HERE, "portolan-layout.py"))
pl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pl)

BUCKET = "public-titiler/colormaps"
REMOTE = os.environ.get("RCLONE_REMOTE", "nrp")


def colormap_name(coll_id: str, key: str) -> str:
    return re.sub(r"[^a-z0-9-]", "-", f"{coll_id.replace('/', '-')}--{key}".lower())


def rgba(v) -> list[int]:
    if isinstance(v, str):
        h = v.lstrip("#")
        return [int(h[i:i + 2], 16) for i in (0, 2, 4)] + [255]
    return [int(x) for x in v[:3]] + [255]


def categorical(doc: dict, render: dict) -> bool:
    if not render.get("colormap"):
        return False
    for a in render.get("assets") or []:
        asset = (doc.get("assets") or {}).get(a) or {}
        for b in asset.get("raster:bands") or asset.get("bands") or []:
            if b.get("classification:classes"):
                return True
    return False


def rclone(*args: str) -> None:
    subprocess.run(["rclone", *args, "--retries", "5", "--low-level-retries", "10"], check=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("guard")
    ap.add_argument("--only", action="append", default=[])
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    docs = pl.crawl()
    tmp = tempfile.mkdtemp()
    n_maps = n_colls = 0
    for url, doc in sorted(docs.items()):
        if doc.get("type") != "Collection" or (args.only and doc.get("id") not in args.only):
            continue
        if not any(categorical(doc, r) for r in (doc.get("renders") or {}).values()):
            continue
        doc = pl.fetch(url)  # re-read just before editing: the crawl may be minutes old
        todo = {k: r for k, r in (doc.get("renders") or {}).items() if categorical(doc, r)}
        new = json.loads(json.dumps(doc))
        changed = False
        for key, r in todo.items():
            name = colormap_name(doc["id"], key)
            cmap = {str(k): rgba(v) for k, v in r["colormap"].items()}
            path = os.path.join(tmp, f"{name}.json")
            with open(path, "w") as f:
                json.dump(cmap, f, separators=(",", ":"))
            print(f"{doc['id']}\t{key}\t{name}\t{len(cmap)} classes", flush=True)
            if not args.dry_run:
                rclone("copyto", "--checksum", path, f"{REMOTE}:{BUCKET}/{name}.json")
            n_maps += 1
            if r.get("colormap_name") != name:
                new["renders"][key]["colormap_name"] = name
                changed = True
        if not changed:
            continue
        new["updated"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        live_p, new_p = os.path.join(tmp, "live.json"), os.path.join(tmp, "new.json")
        with open(live_p, "w") as f:
            json.dump(doc, f, indent=2)
        with open(new_p, "w") as f:
            json.dump(new, f, indent=2)
        subprocess.run([sys.executable, args.guard, new_p, live_p], check=True)
        if not args.dry_run:
            rclone("copyto", new_p, f"{REMOTE}:{pl.key_of(url)}")
        n_colls += 1
    print(f"{n_maps} colormaps written, {n_colls} collections updated"
          + (" (dry run)" if args.dry_run else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
