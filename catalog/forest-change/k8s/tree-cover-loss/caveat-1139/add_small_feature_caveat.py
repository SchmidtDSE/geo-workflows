#!/usr/bin/env python3
"""Say on the live tree-cover-loss hex assets what h8 cannot measure (#1139).

    add_small_feature_caveat.py <collection.json>

The hex assets are h8 only (cells of about 0.7 km2). Asked for the loss inside 1-5 ha farm
plots, models gave each plot its cell's loss in proportion to area, which returns the cell's
rate by construction. On 296 synthetic plots in San Martin and Huanuco, Peru (loss years
2021-2025), that gave 3.7% against 2.4% measured from the 30 m COG with exactextract.

Appends one paragraph to the description of each hex asset. Edits those two descriptions
only, and is idempotent.
"""
import json
import sys

LOSS = (
    "A cell's shares describe the whole cell, so they cannot measure loss inside a feature much "
    "smaller than a cell, such as a 1 to 5 hectare farm plot. Giving such a feature its cell's "
    "loss in proportion to its area returns the cell's rate by construction, not the feature's: "
    "on 296 plots of 0.6 to 5 ha in Peru, that method gave 3.7% loss for 2021 to 2025, against "
    "2.4% measured from the 30 metre COG. For features much smaller than a cell, measure the COG "
    "or say that this hex cannot answer the question."
)
COVER = (
    "A cell mean cannot give the tree cover inside a feature much smaller than a cell, such as a "
    "farm plot of a few hectares, and giving the feature its cell's value does not either. For "
    "such features, measure the 30 metre COG."
)

p = sys.argv[1]
d = json.load(open(p))
assert d["id"] == "forest-change/tree-cover-loss", d["id"]
before = json.loads(json.dumps(d))
for key, text in (("loss-year-hex", LOSS), ("tree-cover-2000-hex", COVER)):
    a = d["assets"][key]
    assert "resolution 8" in a["description"], key
    if text not in a["description"]:
        a["description"] = a["description"].rstrip() + "\n\n" + text
assert all(before[k] == d[k] for k in d if k != "assets") and set(d) == set(before), "only assets may change"
changed = {k for k in d["assets"] if before["assets"][k] != d["assets"][k]}
assert changed <= {"loss-year-hex", "tree-cover-2000-hex"}, changed
json.dump(d, open(p, "w"), indent=2, ensure_ascii=False)
print(f"{d['id']}: {', '.join(sorted(changed)) or 'unchanged'}")
