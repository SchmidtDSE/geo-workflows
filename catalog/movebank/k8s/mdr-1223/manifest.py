#!/usr/bin/env python3
"""Manifest of the Movebank Data Repository (#1223): every data package with its metadata and the
name, size, MD5 and download URL of each of its files, from the repository's DSpace API.

Usage: manifest.py OUT.json

Writes {"accessed": <UTC time>, "packages": [...]} to OUT.json. Only metadata is read here.
"""
import concurrent.futures as cf
import datetime as dt
import json
import sys
import time
import urllib.request

B = "https://www.datarepository.movebank.org/server/api"


def get(u, tries=5):
    for i in range(tries):
        try:
            return json.load(urllib.request.urlopen(u, timeout=120))
        except Exception:
            if i == tries - 1:
                raise
            time.sleep(5 * (i + 1))


def packages():
    out, p = [], 0
    while True:
        d = get(f"{B}/discover/search/objects?dsoType=ITEM&f.entityType=Datapackage,equals&size=100&page={p}")
        for o in d["_embedded"]["searchResult"]["_embedded"]["objects"]:
            it = o["_embedded"]["indexableObject"]
            m = it["metadata"]
            g = lambda k: [x["value"] for x in m.get(k, [])]
            first = lambda k: (g(k) or [""])[0]
            out.append({"uuid": it["uuid"], "handle": it.get("handle"), "title": first("dc.title"),
                        "doi": first("dc.identifier.doi"), "rights": first("dc.rights"),
                        "rights_uri": first("dc.rights.uri"), "study_id": first("mdr.study.id"),
                        "issued": first("dc.date.issued"), "citation": first("mdr.citation.CSE"),
                        "taxa": g("dwc.ScientificName"), "sensors": g("sensor.name"),
                        "locations": first("mdr.location.count"), "animals": first("mdr.animal.count")})
        pg = d["_embedded"]["searchResult"]["page"]
        if p + 1 >= pg["totalPages"]:
            return out
        p += 1


def files(pk):
    d = get(f"{B}/core/items/{pk['uuid']}/bundles?embed=bitstreams")
    pk["files"] = [
        {"name": s["name"], "size": s["sizeBytes"], "md5": s["checkSum"]["value"],
         "role": [x["value"] for x in s["metadata"].get("dc.description", [])],
         "url": s["_links"]["content"]["href"]}
        for b in d["_embedded"]["bundles"] if b["name"] == "ORIGINAL"
        for s in b["_embedded"]["bitstreams"]["_embedded"]["bitstreams"]
    ]
    return pk


def main(out):
    accessed = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with cf.ThreadPoolExecutor(8) as ex:
        pk = list(ex.map(files, packages()))
    pk.sort(key=lambda p: p["handle"])
    json.dump({"accessed": accessed, "packages": pk}, open(out, "w"), indent=1, ensure_ascii=False)
    print(len(pk), "packages,", sum(len(p["files"]) for p in pk), "files,",
          f"{sum(f['size'] for p in pk for f in p['files']):,} bytes")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
