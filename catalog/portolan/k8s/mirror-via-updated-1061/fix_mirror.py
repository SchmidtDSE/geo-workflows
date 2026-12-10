#!/usr/bin/env python3
"""Give a mirror collection its `rel: via` link and `updated` field (#1061, rashid PTL-PRO-001/003).

    fix_mirror.py <live.json> <new.json> <bucket/key of the collection>

A collection is a mirror when it has a producer and exactly one host that is not the producer
(rashid's test, as in verify-stac.py). Anything else is left alone.

via: the upstream landing page the collection already records, copied as
{"rel": "via", "type": "text/html"}. First match wins: a via, about, source or derived_from link;
an external describedby; the producer's URL when it has a path (a bare homepage is not the
source); the sci:doi; a cite-as or related link. Links into our own hosts and links to files
(.zip, .tif, .pdf ...) are never used. When nothing qualifies, no via is invented.

updated: when absent, the newest LastModified among the collection's data objects (the last
time we pulled and converted it), read with `rclone lsjson` over the nrp remote. Metadata files
(STAC, README, styles, thumbnails) are skipped: catalog-wide metadata jobs touch them.

Prints one tag per change (via:<rel> / updated / NOVIA). Exit 0 when new.json was written,
3 when nothing changed.
"""
import json
import re
import subprocess
import sys
from urllib.parse import urlparse

OWN = re.compile(r"nrp-nautilus\.io|carlboettiger\.info|github\.com/(SchmidtDSE|boettiger-lab)"
                 r"|source\.coop", re.I)
FILE = re.compile(r"\.(zip|tif|tiff|gpkg|gdb|shp|csv|parquet|pmtiles|nc|json|geojson|pdf|xlsx?|7z"
                  r"|gz|tar|kmz)(\?|$)", re.I)
META = re.compile(r"(collection|catalog|stac-collection)\.json$|\.(md|png|jpe?g|svg|webp)$"
                  r"|/styles?/|style[^/]*\.json$", re.I)
PUBLIC = "https://s3-west.nrp-nautilus.io/"


def is_mirror(doc: dict) -> bool:
    providers = [p for p in doc.get("providers") or [] if isinstance(p, dict)]
    name = lambda p: " ".join(str(p.get("name") or "").split()).casefold()
    producers = [p for p in providers if "producer" in (p.get("roles") or [])]
    hosts = [p for p in providers if "host" in (p.get("roles") or [])]
    if not producers or len(hosts) != 1 or not name(hosts[0]):
        return False
    return not any(name(p) == name(hosts[0]) for p in producers)


def usable(href: str, typ: str = "") -> bool:
    return (isinstance(href, str) and href.startswith(("http://", "https://"))
            and not OWN.search(href) and not FILE.search(href)
            and (typ or "").split(";")[0].strip() in ("", "text/html"))


def landing(doc: dict) -> tuple[str, str] | None:
    links = [l for l in doc.get("links") or [] if isinstance(l, dict)]
    by = lambda rel: [l["href"] for l in links
                      if l.get("rel") == rel and usable(l.get("href"), l.get("type"))]
    for rel in ("via", "about", "source", "derived_from", "describedby"):
        if by(rel):
            return rel, by(rel)[0]
    for p in doc.get("providers") or []:
        u = p.get("url") if isinstance(p, dict) else None
        if "producer" in (p.get("roles") or []) and usable(u) and urlparse(u).path.strip("/"):
            return "producer", u
    doi = doc.get("sci:doi")
    if isinstance(doi, str) and doi.strip():
        return "sci:doi", "https://doi.org/" + doi.strip()
    for rel in ("cite-as", "related"):
        if by(rel):
            return rel, by(rel)[0]
    return None


def nrp_path(href: str, coll_dir: str) -> str | None:
    if href.startswith("s3://"):
        return href[5:]
    if href.startswith(PUBLIC):
        return href[len(PUBLIC):]
    if not href.startswith(("http://", "https://")):
        import posixpath
        return posixpath.normpath(posixpath.join(coll_dir, href))
    return None


def newest(doc: dict, coll_key: str) -> str | None:
    coll_dir = coll_key.rsplit("/", 1)[0]
    times = []
    for a in (doc.get("assets") or {}).values():
        roles = set(a.get("roles") or [])
        href = a.get("href") or ""
        if roles & {"style", "thumbnail", "metadata", "overview"} or META.search(href):
            continue
        p = nrp_path(href, coll_dir)
        if not p:
            continue
        glob = re.search(r"[*{\[]", p)
        if glob:  # a hive glob: list everything under its fixed prefix
            base = p[:glob.start()].rsplit("/", 1)[0]
            cmd = ["rclone", "lsjson", "-R", "--files-only", "--no-mimetype", f"nrp:{base}"]
        else:
            cmd = ["rclone", "lsjson", "--files-only", "--no-mimetype", f"nrp:{p}"]  # a folder lists with the time of listing
        try:
            out = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        except subprocess.TimeoutExpired:
            continue
        if out.returncode == 0:
            times += [e["ModTime"] for e in json.loads(out.stdout or "[]") if e.get("ModTime")]
    if not times:
        return None
    t = max(times)  # rclone ModTime is RFC 3339; normalise to seconds, UTC 'Z'
    return re.sub(r"(\.\d+)?(Z|[+-]00:00)$", "Z", t)


def main(live: str, new: str, coll_key: str) -> int:
    doc = json.load(open(live))
    if not is_mirror(doc):
        return 3
    tags = []
    links = doc.setdefault("links", [])
    if not any(l.get("rel") == "via" and (l.get("type") or "").split(";")[0].strip() == "text/html"
               for l in links if isinstance(l, dict)):
        found = landing(doc)
        if found:
            # an existing via of the wrong type is retyped rather than duplicated
            for l in links:
                if l.get("rel") == "via" and l.get("href") == found[1]:
                    l["type"] = "text/html"
                    break
            else:
                links.append({"rel": "via", "href": found[1], "type": "text/html",
                              "title": "Original source"})
            tags.append(f"via:{found[0]}")
        else:
            tags.append("NOVIA")
    if not doc.get("updated"):
        t = newest(doc, coll_key)
        if t:
            doc["updated"] = t
            tags.append("updated")
        else:
            tags.append("NOUPDATED")
    print(" ".join(tags))
    if not any(t.startswith("via:") or t == "updated" for t in tags):
        return 3
    with open(new, "w") as f:
        json.dump(doc, f, indent=2, ensure_ascii=False)
        f.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:4]))
