#!/usr/bin/env python3
"""Build the default styles spec.json lists for one collection (#881, #1061).

    apply_styles.py <spec.json> <scripts dir> <bucket/key> <out dir>

Runs `default-style.py build --offline` for each of the collection's spec entries, in order,
so a collection with several PMTiles files builds each on the last result. spec.json carries
each style's choice: the column and kind with its classes (--colors) or breaks (--breaks),
measured beforehand through the duckdb-geo MCP server, or --single-colour with the reason
the data has nothing worth colouring. --offline reads only the PMTiles tilestats, so the job
needs no MCP token. Writes <out>/<bucket/dir>/styles/*.json and <out>/<bucket/key>.
"""
import json
import subprocess
import sys

spec, scripts, key, out = sys.argv[1:5]
url = "https://s3-west.nrp-nautilus.io/" + key
entries = [e for e in json.load(open(spec)) if e["collection"] == url]
if not entries:
    sys.exit(f"no spec entry for {key}")
for e in entries:
    subprocess.run([sys.executable, f"{scripts}/default-style.py", "build", url, *e["args"],
                    "--offline", "--out", out], check=True)
