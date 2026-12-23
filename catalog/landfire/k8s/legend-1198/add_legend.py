#!/usr/bin/env python3
"""Publish a code-to-name legend table beside a LANDFIRE classed hex layer (#1198).

usage: add_legend.py collection.json <code column> <legend href> legend.parquet [evt csv zip url]

Reads the classes from the COG asset's `classification:classes`, so the legend
carries the same names the collection already publishes (EVT names differ between
releases for some codes, hence one legend per collection). For EVT, the release's
own CSV attribute table, read by HTTP range requests from the source zip, adds
lifeform, physiognomy and vegetation group. Writes legend.parquet, adds a
`<code>-legend` asset (role metadata) with file:size and file:checksum, adds the
legend's columns to the column dictionary, points the code column's description at
the legend, and sets `updated`. Idempotent.
"""
import csv
import datetime
import hashlib
import io
import json
import os
import re
import sys
import urllib.request
import zipfile

import duckdb

LEGEND_COLUMNS = {
    "name": ("string", "Class name, as LANDFIRE publishes it."),
    "description": ("string", "Class description from LANDFIRE; for most vegetation types it repeats the name."),
    "color": ("string", "LANDFIRE's published colour for the class, as #RRGGBB."),
    "lifeform": ("string", "Lifeform of the vegetation type (EVT_LF in the LANDFIRE attribute table), such as Tree, Shrub, Herb or Sparse."),
    "physiognomy": ("string", "Physiognomy of the vegetation type (EVT_PHYS in the LANDFIRE attribute table), such as Conifer, Hardwood, Shrubland, Grassland or Developed."),
    "veg_group": ("string", "Vegetation group of the type (EVT_GP_N in the LANDFIRE attribute table), a coarser grouping of related types."),
}


class RangeFile(io.RawIOBase):
    """A read-only seekable file over HTTP range requests."""

    def __init__(self, url):
        self.url, self.pos = url, 0
        head = urllib.request.urlopen(urllib.request.Request(url, method="HEAD"))
        self.size = int(head.headers["Content-Length"])

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, off, whence=0):
        self.pos = {0: off, 1: self.pos + off, 2: self.size + off}[whence]
        return self.pos

    def readinto(self, buf):
        if self.pos >= self.size:
            return 0
        end = min(self.pos + len(buf), self.size) - 1
        req = urllib.request.Request(self.url, headers={"Range": f"bytes={self.pos}-{end}"})
        data = urllib.request.urlopen(req).read()
        buf[: len(data)] = data
        self.pos += len(data)
        return len(data)


def evt_attributes(zip_url):
    z = zipfile.ZipFile(io.BufferedReader(RangeFile(zip_url), 1 << 20))
    (name,) = [n for n in z.namelist() if re.search(r"CSV_Data/LF\d{4}_EVT\.csv$", n)]
    rows = csv.DictReader(io.TextIOWrapper(z.open(name), encoding="latin-1"))
    return {int(r["VALUE"]): (r["EVT_LF"] or None, r["EVT_PHYS"] or None, r["EVT_GP_N"] or None) for r in rows}


def classes_of(d):
    for a in d["assets"].values():
        for b in a.get("raster:bands", []):
            if b.get("classification:classes"):
                return b["classification:classes"]
    raise SystemExit("no classification:classes on any asset")


def main(coll_path, col, href, out, zip_url=None):
    d = json.load(open(coll_path))
    dictionary = {c["name"]: c for c in d["table:columns"]}
    code_type = dictionary[col]["type"]
    attrs = evt_attributes(zip_url) if zip_url else None
    names = ["name", "description", "color"] + (["lifeform", "physiognomy", "veg_group"] if attrs else [])
    # Only the codes the hex data holds: the dictionary's `values` is checked against the
    # legend's code column, and a class absent from the data has nothing to join to.
    present = set(dictionary[col].get("values") or [])
    rows = []
    for c in sorted(classes_of(d), key=lambda c: c["value"]):
        if present and int(c["value"]) not in present:
            continue
        r = [int(c["value"]), c.get("title") or c["name"], c.get("description"),
             f"#{c['color_hint']}" if c.get("color_hint") else None]
        if attrs:
            r += list(attrs.get(int(c["value"]), (None, None, None)))
        rows.append(r)
    if attrs:
        missing = [r[0] for r in rows if r[4] is None]
        print(f"{len(rows)} classes, {len(missing)} without CSV attributes: {missing[:20]}")
    sqltype = {"int8": "TINYINT", "int16": "SMALLINT", "int32": "INTEGER", "int64": "BIGINT",
               "uint8": "UTINYINT", "uint16": "USMALLINT", "uint32": "UINTEGER"}[code_type]
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t ({col} {sqltype}, " + ", ".join(f"{n} VARCHAR" for n in names) + ")")
    con.executemany(f"INSERT INTO t VALUES ({', '.join(['?'] * (len(names) + 1))})", rows)
    con.execute(f"COPY (SELECT * FROM t ORDER BY {col}) TO '{out}' (FORMAT parquet, COMPRESSION zstd)")

    sha = hashlib.sha256(open(out, "rb").read()).hexdigest()
    key = f"{col}-legend"
    d["assets"][key] = {
        "href": href,
        "type": "application/x-parquet",
        "roles": ["metadata"],
        "title": "Class legend",
        "description": (
            f"One row for each `{col}` code, with its name, description and colour"
            + (", plus the lifeform, physiognomy and vegetation group from LANDFIRE's attribute table" if attrs else "")
            + f". Join it to the hex data on `{col}` to name the classes in SQL."
        ),
        "file:size": os.path.getsize(out),
        "file:checksum": "1220" + sha,
        "created": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "table:columns": [{"name": col, "type": code_type}] + [{"name": n, "type": "string"} for n in names],
    }
    # A parquet asset with no column list of its own is described by the whole dictionary,
    # so pin each one to its own columns before the legend's join the dictionary.
    for k, a in d["assets"].items():
        if k != key and a.get("type") == "application/x-parquet" and "table:columns" not in a:
            a["table:columns"] = [{"name": c["name"], "type": c["type"]}
                                  for c in d["table:columns"] if c["name"] not in LEGEND_COLUMNS]
    for n in names:
        if n not in dictionary:
            t, desc = LEGEND_COLUMNS[n]
            d["table:columns"].append({"name": n, "type": t, "description": desc})

    hex_key = f"{col}-hex"
    hex_href = d["assets"][hex_key]["href"].replace("https://s3-west.nrp-nautilus.io/", "s3://")
    pointer = (
        f"Names for every code are in the legend table (`{key}` asset), joined on `{col}`: "
        f"`SELECT h.*, l.name FROM read_parquet('{hex_href}') h "
        f"JOIN read_parquet('{href}') l USING ({col})`."
    )
    desc = dictionary[col]["description"]
    if pointer not in desc:
        kept = [s for s in re.split(r"(?<=\.)\s+", desc) if "classification classes" not in s and "legend table" not in s]
        dictionary[col]["description"] = " ".join(kept + [pointer, "The same classes, with colours for rendering, are on the COG asset."])
    d["updated"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    json.dump(d, open(coll_path, "w"), indent=2)


if __name__ == "__main__":
    main(*sys.argv[1:])
