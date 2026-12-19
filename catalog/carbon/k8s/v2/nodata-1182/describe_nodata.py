"""Say in the carbon collection that cells without source data have no hex row (#1182).
Usage: describe_nodata.py <collection.json>   (rewritten in place; a second run changes nothing)
"""
import json
import sys
from datetime import datetime, timezone

COLLECTION = ("Cells where the source maps have no data, such as open ocean, have no row in the hex "
              "assets or in the resolution 8 rollup: a missing cell means no data, while a row with "
              "carbon 0 is a mapped zero. Hex layers rebuilt on 2026-12-19 to drop the zero rows "
              "earlier builds wrote for those cells; totals agree with the earlier build.")
ASSET = "Cells without source data, such as open ocean, have no row."

path = sys.argv[1]
c = json.load(open(path))
if COLLECTION not in c["description"]:
    c["description"] = c["description"].rstrip() + "\n\n" + COLLECTION
for k, a in c["assets"].items():
    if (k.endswith("-hex") or k == "carbon-rollup-h8") and ASSET not in a.get("description", ""):
        a["description"] = a.get("description", "").rstrip() + " " + ASSET
c["updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
json.dump(c, open(path, "w"), indent=2, ensure_ascii=False)
