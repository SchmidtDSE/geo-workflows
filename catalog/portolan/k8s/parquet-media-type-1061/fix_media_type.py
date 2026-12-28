#!/usr/bin/env python3
"""Give every Parquet asset the registered media type (#1061).

    fix_media_type.py <live.json> <new.json>

Portolan recognises GeoParquet by `application/vnd.apache.parquet`. An asset typed
`application/x-parquet` is not seen, so a collection's PMTiles look as if they had no
GeoParquet source (rashid PTL-AST-009).

Only asset `type` values change; key order and every other value are kept. Exit 0 when
new.json was written, 3 when no asset had the old type.
"""
import json
import sys

OLD = "application/x-parquet"
NEW = "application/vnd.apache.parquet"


def fix(doc: dict) -> list[str]:
    changed = [k for k, a in (doc.get("assets") or {}).items() if a.get("type") == OLD]
    for k in changed:
        doc["assets"][k]["type"] = NEW
    return changed


def main(live: str, new: str) -> int:
    doc = json.load(open(live))
    changed = fix(doc)
    if not changed:
        return 3
    with open(new, "w") as f:
        json.dump(doc, f, indent=2, ensure_ascii=False)
        f.write("\n")
    print(" ".join(changed))
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
