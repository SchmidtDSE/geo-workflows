#!/usr/bin/env python3
"""Give a mirror collection a `rel: via` link to its upstream landing page (#1061, PTL-PRO-001).

    fix_via.py <live.json> <new.json> <bucket/key> <via.tsv>

via.tsv lines are "<bucket/key>\t<url>\t<title>": the landing pages fix_mirror.py could not
derive because these collections record only the producer's homepage. Each was looked up from
the recipe's download URL and checked to load (iucnredlist.org refuses bots with a 403).
Prints VIA or SAME; exits 3 when the collection already has a via link.
"""
import json
import sys

live, new, key, table = sys.argv[1:5]
rows = {k: (u, t) for k, u, t in (l.rstrip("\n").split("\t") for l in open(table) if l.strip())}
url, title = rows[key]
doc = json.load(open(live))
links = doc.setdefault("links", [])
if any(l.get("rel") == "via" for l in links):
    print("SAME via")
    sys.exit(3)
links.append({"rel": "via", "href": url, "type": "text/html", "title": title})
json.dump(doc, open(new, "w"), indent=2, ensure_ascii=False)
print(f"VIA {url}")
