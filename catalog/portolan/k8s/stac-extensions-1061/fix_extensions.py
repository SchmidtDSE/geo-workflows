#!/usr/bin/env python3
"""Declare the STAC extensions a collection already uses but does not list (#1061).

    fix_extensions.py <live.json> <new.json>

- a `rel: pmtiles` link needs web-map-links in stac_extensions (rashid PTL-VIZ-003);
- a top-level `version`, `deprecated` or `experimental` needs the version extension
  (rashid PTL-CNF-003).

Only stac_extensions changes; key order and every other value are kept. Exit 0 when
new.json was written, 3 when nothing needed declaring.
"""
import json
import sys

WEB_MAP_LINKS = "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json"
VERSION = "https://stac-extensions.github.io/version/v1.2.0/schema.json"
VERSION_FIELDS = ("version", "deprecated", "experimental")


def needed(doc: dict) -> list[str]:
    exts = [e for e in doc.get("stac_extensions") or [] if isinstance(e, str)]
    has = lambda uri: any(e.startswith(uri.rsplit("/v", 1)[0] + "/") for e in exts)
    out = []
    if any(isinstance(l, dict) and l.get("rel") == "pmtiles" for l in doc.get("links") or []) \
            and not has(WEB_MAP_LINKS):
        out.append(WEB_MAP_LINKS)
    if any(f in doc for f in VERSION_FIELDS) and not has(VERSION):
        out.append(VERSION)
    return out


def main(live: str, new: str) -> int:
    doc = json.load(open(live))
    add = needed(doc)
    if not add:
        return 3
    doc["stac_extensions"] = list(doc.get("stac_extensions") or []) + add
    with open(new, "w") as f:
        json.dump(doc, f, indent=2, ensure_ascii=False)
        f.write("\n")
    print(" ".join(u.split("/")[3] for u in add))
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
