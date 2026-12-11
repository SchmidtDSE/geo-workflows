#!/usr/bin/env python3
"""Set top-level collection fields from a table (#1061).

    set_fields.py <live.json> <new.json> <bucket/key> <fields.tsv>

fields.tsv lines are "<bucket/key>\t<field>\t<value>". Prints SET or SAME; exits 3 when every
field already holds its value.
"""
import json
import sys

live, new, key, table = sys.argv[1:5]
doc = json.load(open(live))
changed = []
for k, field, value in (l.rstrip("\n").split("\t") for l in open(table) if l.strip()):
    if k == key and doc.get(field) != value:
        doc[field] = value
        changed.append(field)
if not changed:
    print("SAME")
    sys.exit(3)
json.dump(doc, open(new, "w"), indent=2, ensure_ascii=False)
print("SET " + " ".join(changed))
