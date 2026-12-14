#!/usr/bin/env python3
"""Edit the live basemaps/bmng-2004 collection in place (#1172, review of #1173): NASA is the
producer, not a licensor (public domain is not a licence anyone granted), and the collection
declares the Portolan schema. gen_stac.py makes the same output on a rebuild; it cannot rerun
here because the staged raw it reads has been deleted.

    fix_metadata.py <collection.json>
"""
import json
import sys

PORTOLAN = "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json"
p = sys.argv[1]
d = json.load(open(p))
assert d["id"] == "basemaps/bmng-2004" and d["license"] == "public-domain", d["id"]
nasa = [x for x in d["providers"] if x["name"] == "NASA Earth Observatory"]
assert len(nasa) == 1
nasa[0]["roles"] = [r for r in nasa[0]["roles"] if r != "licensor"]
if PORTOLAN not in d["stac_extensions"]:
    d["stac_extensions"].append(PORTOLAN)
json.dump(d, open(p, "w"), indent=2, ensure_ascii=False)
print("providers:", d["providers"])
print("stac_extensions:", d["stac_extensions"])
