#!/usr/bin/env python3
"""Add the thumbnail asset to one live package collection (#1061).

Usage: add_thumbnail.py LIVE.json THUMBNAIL.png KEY NEW.json

NEW.json is the live collection with the `thumbnail` asset added or replaced, and nothing else changed.
"""
import hashlib
import json
import sys

live, png, key, new = sys.argv[1:]
c = json.load(open(live))
assert c["id"] == f"movebank/repository-packages/{key}", c["id"]
b = open(png, "rb").read()
c["assets"]["thumbnail"] = {
    "href": f"https://s3-west.nrp-nautilus.io/public-movebank/repository-packages/{key}/thumbnail.png",
    "type": "image/png", "roles": ["thumbnail"], "title": "Thumbnail",
    "description": "Map of the package's location records over Natural Earth land. Each animal has a colour; "
                   "the ten colours repeat when there are more animals.",
    "file:size": len(b), "file:checksum": "1220" + hashlib.sha256(b).hexdigest()}
with open(new, "w") as f:
    f.write(json.dumps(c, indent=1, ensure_ascii=False) + "\n")
