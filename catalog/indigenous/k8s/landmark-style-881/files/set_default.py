"""Make the identity style the default for the LandMark IPLC polygons (#881).

Adds the style asset, takes `default` off every other style, and, with --thumbnail,
points the thumbnail description at the new default. Idempotent.
"""
import json
import sys

path = sys.argv[1]
c = json.load(open(path))
KEY = "style-iplc-poly-identity"
c["assets"][KEY] = {
    "href": "https://s3-west.nrp-nautilus.io/public-indigenous/landmark/iplc-poly/styles/iplc-poly-identity.json",
    "type": "application/vnd.mapbox.style+json",
    "title": "IPLC Polygon PMTiles (vector tiles) by Identity",
    "description": "Features coloured by Identity, 2 values. The layer maps two kinds of land, "
                   "Indigenous Peoples' and local communities', in near-equal numbers, so the map shows which is which.",
    "roles": ["style", "default"],
}
for k, a in c["assets"].items():
    if k != KEY and "style" in a.get("roles", []) and "default" in a["roles"]:
        a["roles"] = [r for r in a["roles"] if r != "default"]
if "--thumbnail" in sys.argv:
    c["assets"]["thumbnail"]["description"] = f"Preview drawn from the collection's default style {KEY}."
json.dump(c, open(path, "w"), indent=2, ensure_ascii=False)
print("default style:", [k for k, a in c["assets"].items() if "default" in a.get("roles", [])])
