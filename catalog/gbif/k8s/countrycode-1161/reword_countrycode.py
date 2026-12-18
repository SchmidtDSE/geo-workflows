#!/usr/bin/env python3
"""Reword the `countrycode` caveat on the live GBIF and Overture countries collections (#1161).

    reword_countrycode.py <collection.json>

Both said `countrycode` "keeps mislabeled junk" / "keeps mislabeled records". #245 measured
0.17% of Peru's `countrycode='PE'` rows with coordinates that contradict the code (7,441 at
(0, 0), 14,969 outside Peru's bounding box, of 8.93M). The advice to clip with an h8 semi-join
stands; only the reason changes, and the GBIF column description gains the same caveat so the
two cannot contradict each other.

Edits `description` (and, for GBIF, the collection-level `countrycode` column) only. Idempotent:
a collection that already carries the new text is written back unchanged.
"""
import json
import sys

MEASURED = "0.17% of the `PE` rows in a Peru test, mostly at (0, 0) or outside Peru's bounding box"

GBIF_OLD = (
    "## Spatial clip: hex-join, do NOT trust the `countrycode` attribute\n"
    "`countrycode` keeps mislabeled junk. To clip"
)
GBIF_NEW = (
    "## Spatial clip: hex-join, don't decide location from `countrycode`\n"
    "`countrycode` is a valid ISO 3166-1 code for where a record was collected, and is fine for "
    "grouping records. A small share of records have coordinates that contradict it ("
    + MEASURED + "). Those records scatter into isolated cells on a map, and filtering on the "
    "column is about 2× slower than the hex join (923 files opened against 100). To clip"
)
GBIF_COL_OLD = "ISO 3166-1 alpha-2 country code of the occurrence locality."
GBIF_COL_NEW = (
    GBIF_COL_OLD + " A small share of records (0.17% in a Peru test) have coordinates outside "
    "this country, mostly at (0, 0). To select records by location, join on `h8` against a "
    "boundary hex rather than filtering on this column."
)
OV_OLD = "rather than trusting the point dataset's own `countrycode` attribute (which keeps mislabeled records)."
OV_NEW = (
    "rather than filtering on the point dataset's own `countrycode` attribute: a small share of "
    "points have coordinates outside the country their code names (0.17% of GBIF's Peru records "
    "in a test, mostly at (0, 0) or outside Peru's bounding box)."
)


def swap(text, old, new, what):
    if new in text and old not in text:
        return text
    assert text.count(old) == 1, f"{what}: expected the old text exactly once, found {text.count(old)}"
    return text.replace(old, new)


p = sys.argv[1]
d = json.load(open(p))
before = json.loads(json.dumps(d))

if d["id"] == "gbif":
    d["description"] = swap(d["description"], GBIF_OLD, GBIF_NEW, "gbif description")
    col = [c for c in d["table:columns"] if c["name"] == "countrycode"]
    assert len(col) == 1, col
    if col[0]["description"] != GBIF_COL_NEW:
        assert col[0]["description"] == GBIF_COL_OLD, col[0]
        col[0]["description"] = GBIF_COL_NEW
elif d["id"] == "overturemaps/2026-02-18.0/countries":
    d["description"] = swap(d["description"], OV_OLD, OV_NEW, "overture description")
else:
    sys.exit(f"{p}: unexpected collection id {d['id']!r}")

assert "mislabel" not in json.dumps(d), "a 'mislabel' phrase is left"
changed = {k for k in set(before) | set(d) if before.get(k) != d.get(k)}
assert changed <= {"description", "table:columns"}, changed
json.dump(d, open(p, "w"), indent=2, ensure_ascii=False)
print(f"{d['id']}: {', '.join(sorted(changed)) or 'unchanged'}")
