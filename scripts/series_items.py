#!/usr/bin/env python3
"""Model a raster series as STAC items, with an items.parquet mirror (#1026, PORTO-CORE-071).

    series_items.py <collection.json> --out DIR [--asset-key data] [--keep-assets] [--readme README.md]

Reads a collection that lists one COG per date as collection assets and writes, under
DIR/<bucket>/<path>/:

    <item id>/<item id>.json   one item per COG, with the COG as its asset `data`
    items.parquet              the stac-geoparquet mirror (role `collection-mirror`)
    collection.json            without the COG assets: `item` links, `item_assets`, the mirror
                               asset, and one render on `data` in place of one per date

No COG is read, moved or changed. An asset's dates come from its start_datetime/end_datetime
(or datetime), else from the year or years in its key (`aa-1990-cog`, `seagrass-2019-2020-cog`).
A COG with neither is refused rather than guessed. Renders that differ between dates are refused
too: one render on `data` could not reproduce them.

--keep-assets leaves the COG assets and their renders on the collection, for a series that apps
still pin by asset key. A collection with no COG assets is refused.

--readme also writes the collection's README with a section that says how to read the item list.

Upload the items and the mirror before the collection. Needs `stac-geoparquet`
(pip install stac-geoparquet==0.9.1).
"""
import argparse
import hashlib
import json
import pathlib
import re
import sys

NRP = "https://s3-west.nrp-nautilus.io/"
PARQUET = "application/vnd.apache.parquet"
FILE_EXT = "https://stac-extensions.github.io/file/"
RASTER_EXT = "https://stac-extensions.github.io/raster/"
CLASS_EXT = "https://stac-extensions.github.io/classification/"
YEARS = re.compile(r"(?<!\d)((?:19|20)\d\d)(?:-((?:19|20)\d\d))?(?!\d)")


def is_cog(asset: dict) -> bool:
    return asset.get("href", "").endswith((".tif", ".tiff")) and "data" in (asset.get("roles") or [])


def dates(key: str, asset: dict) -> dict:
    if asset.get("start_datetime") and asset.get("end_datetime"):
        return {"datetime": None, "start_datetime": asset["start_datetime"],
                "end_datetime": asset["end_datetime"]}
    if asset.get("datetime"):
        return {"datetime": asset["datetime"]}
    found = YEARS.findall(key)
    if len(found) != 1:
        raise SystemExit(f"asset '{key}': no start_datetime/end_datetime, and its key does not name "
                         f"one year or range of years")
    a, b = found[0][0], found[0][1] or found[0][0]
    return {"datetime": None, "start_datetime": f"{a}-01-01T00:00:00Z",
            "end_datetime": f"{b}-12-31T23:59:59Z"}


def item_id(key: str) -> str:
    """aa-1990-cog -> aa-1990; mtbs-severity-ak-cog-1984 -> mtbs-severity-ak-1984."""
    return re.sub(r"-cog(?=-|$)", "", key)


def geometry(bbox: list) -> dict:
    w, s, e, n = bbox if len(bbox) == 4 else (bbox[0], bbox[1], bbox[3], bbox[4])
    return {"type": "Polygon", "coordinates": [[[w, s], [e, s], [e, n], [w, n], [w, s]]]}


def convert(coll: dict, asset_key: str = "data", keep: bool = False) -> tuple[dict, list[dict]]:
    new = json.loads(json.dumps(coll))
    cogs = {k: a for k, a in new["assets"].items() if is_cog(a)}
    if not cogs:
        raise SystemExit("no COG data asset on the collection: nothing to convert")
    self_ = next(l["href"] for l in new["links"] if l["rel"] == "self")
    base = self_.rsplit("/", 1)[0]
    bbox = new["extent"]["spatial"]["bbox"][0]

    items = []
    for key, a in cogs.items():
        iid = item_id(key)
        when = dates(key, a)
        asset = {k: v for k, v in a.items() if k not in ("datetime", "start_datetime", "end_datetime")}
        exts = [e for e in new.get("stac_extensions", [])
                if (e.startswith(FILE_EXT) and "file:checksum" in a)
                or (e.startswith(RASTER_EXT) and "raster:bands" in a)
                or (e.startswith(CLASS_EXT) and "classification:classes" in json.dumps(a))]
        items.append({
            "type": "Feature", "stac_version": "1.1.0", "stac_extensions": exts,
            "id": iid, "collection": new["id"], "geometry": geometry(bbox), "bbox": bbox,
            "properties": {"title": re.sub(r" \((Cloud-Optimized GeoTIFF|COG)\)$", "", a.get("title") or iid),
                           **when},
            "links": [
                {"rel": "self", "href": f"{base}/{iid}/{iid}.json", "type": "application/geo+json"},
                {"rel": "root", "href": next(l["href"] for l in new["links"] if l["rel"] == "root"),
                 "type": "application/json"},
                {"rel": "parent", "href": "../collection.json", "type": "application/json"},
                {"rel": "collection", "href": "../collection.json", "type": "application/json"}],
            "assets": {asset_key: asset}})
    ids = [i["id"] for i in items]
    if len(set(ids)) != len(ids):
        raise SystemExit(f"item ids repeat: {ids}")
    items.sort(key=lambda i: (i["properties"].get("start_datetime") or i["properties"]["datetime"], i["id"]))

    # One render on `data`: the per-date renders may differ only in title and asset.
    of_cogs = {k: r for k, r in (new.get("renders") or {}).items() if set(r.get("assets", [])) <= set(cogs)}
    looks = {json.dumps({k: v for k, v in r.items() if k not in ("title", "assets")}, sort_keys=True)
             for r in of_cogs.values()}
    if len(looks) > 1:
        raise SystemExit("the COGs' renders differ, so one render cannot replace them")
    renders = {} if not keep else dict(new.get("renders") or {})
    if looks:
        renders = {asset_key: {"title": coll["title"], "assets": [asset_key], **json.loads(looks.pop())}, **renders}
    if not keep:
        renders.update({k: r for k, r in (new.get("renders") or {}).items() if k not in of_cogs})
        for k in cogs:
            del new["assets"][k]
        for a in new["assets"].values():  # a thumbnail described by a render that is gone
            for k in of_cogs:
                if "thumbnail" in (a.get("roles") or []) and re.search(rf"\brender {re.escape(k)}\.", a.get("description", "")):
                    a["description"] = f"Preview of {of_cogs[k].get('title') or k}."
    if renders:
        new["renders"] = renders

    first = items[-1]["assets"][asset_key]
    new["item_assets"] = {asset_key: {
        "type": first["type"], "roles": first["roles"], "title": "Cloud-Optimized GeoTIFF for the item's dates",
        "description": f"One raster per item, for the dates in the item's start_datetime and end_datetime "
                       f"(or datetime). The items are listed in items.parquet."}}
    new["links"] = [l for l in new["links"] if l["rel"] != "item"] + [
        {"rel": "item", "href": f"./{i['id']}/{i['id']}.json", "type": "application/geo+json",
         "title": i["properties"]["title"]} for i in items]
    return new, items


COLUMNS = {
    "assets": "The item's files: `assets.data.href` is the location of its raster.",
    "bbox": "Bounding box of the item in degrees.",
    "collection": "Id of the STAC collection the item belongs to.",
    "datetime": "Date of the raster, when it has a single one; empty for a period.",
    "end_datetime": "End of the period the raster covers.",
    "geometry": "Footprint of the item, a box around its data.",
    "id": "Item id, unique in the collection.",
    "links": "Links from the item to its own JSON file and to its collection.",
    "stac_extensions": "STAC extensions the item uses.",
    "stac_version": "STAC version of the item.",
    "start_datetime": "Start of the period the raster covers.",
    "title": "Title of the item.",
    "type": "GeoJSON type, always Feature.",
}


def mirror_columns(path: pathlib.Path) -> list[dict]:
    """The mirror's own `table:columns`; without one it inherits the collection's dictionary,
    which describes the hex table. Types are DuckDB-like names for the plain columns."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    def kind(t):
        return ("timestamp" if pa.types.is_timestamp(t) else "struct" if pa.types.is_struct(t)
                else "list" if pa.types.is_list(t) or pa.types.is_large_list(t)
                else "geometry" if pa.types.is_binary(t) or pa.types.is_large_binary(t) else "string")
    return [{"name": f.name, "type": kind(f.type), "description": COLUMNS[f.name]}
            for f in pq.read_schema(path)]


def readme_section(coll: dict, items: list[dict], asset_key: str) -> str:
    base = next(l["href"] for l in coll["links"] if l["rel"] == "self").rsplit("/", 1)[0]
    return f"""## Rasters by date

Each raster is a STAC item. `items.parquet` lists all {len(items)}, with their dates and locations:

```sql
INSTALL httpfs; LOAD httpfs;
SELECT id, start_datetime, end_datetime, assets.{asset_key}.href
FROM read_parquet('{base}/items.parquet') ORDER BY id;
```

"""


def write_mirror(items: list[dict], path: pathlib.Path) -> None:
    """stac-geoparquet, then read back: the rows must reproduce the items exactly (PORTO-FMT-042)."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import stac_geoparquet.arrow as sga
    table = sga.parse_stac_items_to_arrow(items)
    if isinstance(table, pa.RecordBatchReader) or not isinstance(table, pa.Table):
        table = pa.table(table)
    sga.to_parquet(table, path)
    back = list(sga.stac_table_to_items(pq.read_table(path)))
    if [norm(i) for i in back] != [norm(i) for i in items]:
        raise SystemExit(f"{path}: the mirror does not reproduce the items")


def norm(x):
    """Compare items as JSON values: tuples as lists, absent and null alike, dates to the second."""
    if isinstance(x, dict):
        return {k: norm(v) for k, v in sorted(x.items()) if v is not None}
    if isinstance(x, (list, tuple)):
        return [norm(v) for v in x]
    if isinstance(x, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.0+)?(Z|\+00:00)", x):
        return x[:19] + "Z"
    return float(x) if isinstance(x, int) and not isinstance(x, bool) else x


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("collection", type=pathlib.Path)
    ap.add_argument("--out", type=pathlib.Path, required=True)
    ap.add_argument("--asset-key", default="data")
    ap.add_argument("--keep-assets", action="store_true")
    ap.add_argument("--readme", type=pathlib.Path)
    a = ap.parse_args()
    coll = json.loads(a.collection.read_text())
    new, items = convert(coll, a.asset_key, a.keep_assets)
    self_ = next(l["href"] for l in coll["links"] if l["rel"] == "self")
    out = a.out / self_.removeprefix(NRP).rsplit("/", 1)[0]
    for i in items:
        p = out / i["id"] / f"{i['id']}.json"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(i, indent=2, ensure_ascii=False) + "\n")
    mirror = out / "items.parquet"
    write_mirror(items, mirror)
    data = mirror.read_bytes()
    new["assets"]["items"] = {
        "href": f"{self_.rsplit('/', 1)[0]}/items.parquet", "type": PARQUET, "roles": ["collection-mirror"],
        "title": "Item list (stac-geoparquet)",
        "description": f"One row per item, {len(items)} in all, with each item's dates and the location of its "
                       f"raster. A copy of the item JSON files.",
        "table:columns": mirror_columns(mirror),
        "file:size": len(data), "file:checksum": "1220" + hashlib.sha256(data).hexdigest()}
    if not any(e.startswith(FILE_EXT) for e in new.setdefault("stac_extensions", [])):
        new["stac_extensions"].append(FILE_EXT + "v2.1.0/schema.json")
    (out / "collection.json").write_text(json.dumps(new, indent=2, ensure_ascii=False) + "\n")
    if a.readme:
        text = a.readme.read_text()
        if "## Rasters by date" not in text:
            at = re.search(r"^## (Draw|Licen[cs]e|Source|Metadata)", text, re.M)
            cut = at.start() if at else len(text)
            text = text[:cut] + readme_section(coll, items, a.asset_key) + text[cut:]
        (out / "README.md").write_text(text)
    print(f"{coll['id']}: {len(items)} items, {items[0]['id']} to {items[-1]['id']}; mirror {len(data)} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
