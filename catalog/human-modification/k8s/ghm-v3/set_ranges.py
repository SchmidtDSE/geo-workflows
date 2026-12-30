#!/usr/bin/env python3
"""Apply gen_stac.RANGE_TOP to the live gHM change collections and redraw their thumbnails.

    set_ranges.py --out DIR      (needs gen_stac.py and thumbnail.py beside it)

Writes <bucket>/<collection>/{collection.json,thumbnail.png} under DIR, and live.json, the
record it read. Only the render's range and the thumbnail asset change.
"""
import argparse
import hashlib
import json
import pathlib

import gen_stac
import thumbnail

ap = argparse.ArgumentParser()
ap.add_argument("--out", type=pathlib.Path, required=True)
out = ap.parse_args().out
for ds, top in gen_stac.RANGE_TOP.items():
    d = out.resolve() / gen_stac.BUCKET / ds
    d.mkdir(parents=True, exist_ok=True)
    live = thumbnail.fetch(f"{gen_stac.BASE}/{ds}/collection.json")
    (d / "live.json").write_bytes(live)
    doc = json.loads(live)
    (render,) = doc["renders"].values()
    old, render["rescale"] = render["rescale"], [[0, top]]
    new = d / "collection.json"
    new.write_text(json.dumps(doc, indent=2) + "\n")
    _, png, how = thumbnail.thumbnail(new.as_uri(), 512)
    assert png[:8] == b"\x89PNG\r\n\x1a\n", f"{ds}: no PNG"
    (d / "thumbnail.png").write_bytes(png)
    doc["assets"]["thumbnail"].update({"file:size": len(png),
                                       "file:checksum": "1220" + hashlib.sha256(png).hexdigest()})
    new.write_text(json.dumps(doc, indent=2) + "\n")
    print(f"{ds}: {old} -> {render['rescale']}, thumbnail {len(png)} bytes")
