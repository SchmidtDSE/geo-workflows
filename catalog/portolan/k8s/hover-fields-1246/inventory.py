"""Inventory the #1246 styles: live tooltip list, PMTiles fields, column descriptions, sibling lists.

    python3 inventory.py issue.md > inventory.json
"""
import concurrent.futures as cf
import gzip
import json
import re
import struct
import sys
import urllib.parse
import urllib.request

BASE = "https://s3-west.nrp-nautilus.io/"


def get(url, rng=None):
    req = urllib.request.Request(url, headers={"Range": f"bytes={rng[0]}-{rng[1]}"} if rng else {})
    for i in range(4):
        try:
            return urllib.request.urlopen(req, timeout=60).read()
        except Exception:
            if i == 3:
                raise


def pm_fields(url):
    head = get(url, (0, 126))
    off, ln = struct.unpack_from("<QQ", head, 24)
    raw = get(url, (off, off + ln - 1))
    meta = json.loads(gzip.decompress(raw) if head[97] == 2 else raw)
    out = {}
    for l in meta.get("vector_layers") or []:
        out[l["id"]] = sorted((l.get("fields") or {}).keys())
    for l in (meta.get("tilestats") or {}).get("layers", []):
        out.setdefault(l["layer"], sorted(a["attribute"] for a in l.get("attributes", [])))
    return out


def coll_url(cid):
    b, _, rest = cid.partition("/")
    return f"{BASE}public-{b}/{rest + '/' if rest else ''}collection.json"


def one(cid, keys):
    url = coll_url(cid)
    doc = json.loads(get(url))
    cols = {c["name"]: c.get("description", "") for c in doc.get("table:columns") or []}
    for a in doc["assets"].values():
        for c in a.get("table:columns") or []:
            cols.setdefault(c["name"], c.get("description", ""))
    styles = {}
    for k, a in doc["assets"].items():
        if "style" in (a.get("roles") or []) or k.startswith("style"):
            href = urllib.parse.urljoin(url, a["href"])
            try:
                s = json.loads(get(href))
            except Exception as e:
                styles[k] = {"href": href, "error": str(e)}
                continue
            src = next(iter(s.get("sources", {}).values()), {})
            pm = urllib.parse.urljoin(href, (src.get("url") or "").removeprefix("pmtiles://"))
            lyr = next((l.get("source-layer") for l in s.get("layers", []) if l.get("source-layer")), None)
            styles[k] = {"href": href, "pmtiles": pm, "layer": lyr,
                         "tooltip": (s.get("metadata") or {}).get("glen:tooltip_fields"),
                         "default": "default" in (a.get("roles") or []), "title": s.get("name")}
    fields = {}
    for k, s in styles.items():
        if s.get("pmtiles") and s["pmtiles"] not in fields:
            try:
                fields[s["pmtiles"]] = pm_fields(s["pmtiles"])
            except Exception as e:
                fields[s["pmtiles"]] = {"error": str(e)}
    return {"collection": cid, "url": url, "targets": keys, "styles": styles,
            "fields": fields, "columns": cols, "title": doc.get("title")}


text = open(sys.argv[1]).read()
items = re.findall(r"^- `([^`]+)`: (.+)$", text, re.M)
work = [(cid, re.findall(r"`([^`]+)`", rest)) for cid, rest in items]
work.append(("utah/udogm", ["style-udogm-coal-permits-status"]))
merged = {}
for cid, ks in work:
    merged.setdefault(cid, []).extend(ks)
with cf.ThreadPoolExecutor(12) as ex:
    res = list(ex.map(lambda kv: one(*kv), merged.items()))
json.dump(res, sys.stdout, indent=1)
print(sum(len(r["targets"]) for r in res), "targets in", len(res), "collections", file=sys.stderr)
