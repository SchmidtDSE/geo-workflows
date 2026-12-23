#!/usr/bin/env python3
"""Point a live timed-routes collection and README at the routes hex index (#1218).

usage: analysis_pointer_1218.py collection.json README.md

Replaces the last description paragraph (the one that starts "The file is served
gzip-compressed") with gen_stac.ANALYSIS_PARAGRAPH, sets the GeoJSON asset's
description to gen_stac.ASSET_DESCRIPTION, makes the same paragraph swap in the
README and replaces its DuckDB section with gen_stac.DUCKDB_SECTION (a hex join in
place of an ST_Read of the GeoJSON), and sets `updated`. Idempotent: a file already carrying the new text is
left as it is.
"""
import datetime
import json
import sys

from gen_stac import ANALYSIS_PARAGRAPH, ASSET_DESCRIPTION, DUCKDB_SECTION

OLD_START = "The file is served gzip-compressed"


def swap(text):
    if ANALYSIS_PARAGRAPH in text:
        return text
    i = text.index(OLD_START)
    j = text.find("\n\n", i)
    return text[:i] + ANALYSIS_PARAGRAPH + ("" if j < 0 else text[j:])


def main(coll_path, readme_path):
    d = json.load(open(coll_path))
    d["description"] = swap(d["description"])
    (key,) = [k for k in d["assets"] if k.endswith("-timed-geojson")]
    d["assets"][key]["description"] = ASSET_DESCRIPTION
    d["updated"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    json.dump(d, open(coll_path, "w"), indent=2)
    readme = swap(open(readme_path).read())
    i = readme.index("## DuckDB\n\n") + len("## DuckDB\n\n")
    j = readme.index("## Source and licence")
    readme = readme[:i] + DUCKDB_SECTION + readme[j:]
    open(readme_path, "w").write(readme)


if __name__ == "__main__":
    main(*sys.argv[1:3])
