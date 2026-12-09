"""Edit a live WDPA collection for the re-serialised flat GeoParquet (#1138).

    python3 set_bbox_note.py <collection.json>     # edits the file in place

- wdpa-parquet: adds the `bbox` column to its table:columns and to the collection's
  column dictionary, and a short paragraph to the asset description on how the file is
  laid out and how to use `bbox`.
- wdpa-hex: its description says the hex carries the flat file's columns "minus
  geometry"; the hex has no `bbox` either, so it now says "minus geometry and bbox".

Nothing else in the collection is touched. Running it twice changes nothing.
"""
import json
import sys

BBOX_COLUMN = {
    "name": "bbox",
    "type": "struct",
    "description": "The parcel's bounding box in longitude and latitude: xmin, ymin, xmax, ymax.",
}

NOTE = """

Rows are stored in `_cng_fid` order in groups of 2,000, so reading the geometry of parcels found through the hex asset reads only those parcels' part of the file. The `bbox` column lets a spatial query skip most parcels before it reads any geometry:

```sql
-- parcels overlapping a box: the bbox filter skips most of the file before SHAPE is read
SELECT NAME FROM read_parquet('s3://public-wdpa/wdpa.parquet')
WHERE bbox.xmin <= -75 AND bbox.xmax >= -77 AND bbox.ymin <= -6 AND bbox.ymax >= -8
  AND ST_Intersects(SHAPE, ST_MakeEnvelope(-77, -8, -75, -6))
```"""

HEX_OLD = "same columns as the wdpa-parquet asset, minus geometry"
HEX_NEW = "same columns as the wdpa-parquet asset, minus geometry and bbox"


def main(path):
    with open(path) as f:
        c = json.load(f)
    flat = c["assets"]["wdpa-parquet"]
    # the asset's columns and the collection's column dictionary both list it
    for cols in (flat["table:columns"], c["table:columns"]):
        if not any(col["name"] == "bbox" for col in cols):
            i = next(i for i, col in enumerate(cols) if col["name"] == "SHAPE")
            cols.insert(i + 1, dict(BBOX_COLUMN))
    if "`bbox` column" not in flat["description"]:
        flat["description"] += NOTE
    hex_desc = c["assets"]["wdpa-hex"]["description"]
    if HEX_NEW not in hex_desc:
        assert hex_desc.count(HEX_OLD) == 1, "wdpa-hex wording not found exactly once"
        c["assets"]["wdpa-hex"]["description"] = hex_desc.replace(HEX_OLD, HEX_NEW)
    with open(path, "w") as f:
        json.dump(c, f, indent=2, ensure_ascii=False)
        f.write("\n")
    print(f"{path}: bbox column, layout note and hex wording set")


if __name__ == "__main__":
    main(sys.argv[1])
