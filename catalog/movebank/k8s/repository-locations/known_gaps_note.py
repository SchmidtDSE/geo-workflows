#!/usr/bin/env python3
"""Add or remove the known-gaps note on movebank/repository-locations (#1223).

Usage: known_gaps_note.py add|remove collection.json README.md

The combined table, its hex and the track lines misrepresent three packages that the per-package
tables (movebank/repository-packages) hold correctly. The note goes after the first paragraph of the
collection description and of the README, between markers, until the combined products are rebuilt.
"""
import json
import sys

START, END = "<!-- known-gaps -->", "<!-- /known-gaps -->"
NOTE = (
    "Three data packages are not yet represented correctly here, in the hex or in the track lines; "
    "the next build of this collection corrects them. move.258 is missing 147,947 locations from "
    "one of its files, move.377 is missing all 24,488 of its locations, and move.1394 holds 44,761 "
    "locations twice, because the repository lists the same file twice. The per-package tables "
    "(movebank/repository-packages) hold all three correctly:\n\n"
    "```sql\nSELECT count(*) FROM read_parquet("
    "'https://s3-west.nrp-nautilus.io/public-movebank/repository-packages/move.258/locations.parquet');\n```"
)


def strip(text):
    while START in text:
        a = text.index(START)
        b = text.index(END, a) + len(END)
        text = (text[:a].rstrip("\n") + "\n\n" + text[b:].lstrip("\n")).strip("\n") + ("\n" if text.endswith("\n") else "")
    return text


def insert(text, heading):
    text = strip(text)
    block = f"{START}\n{NOTE}\n{END}"
    lines = text.split("\n\n")
    i = 2 if heading and lines[0].startswith("# ") else 1  # after the first paragraph
    return "\n\n".join(lines[:i] + [block] + lines[i:])


def main(action, coll, readme):
    c = json.load(open(coll))
    r = open(readme).read()
    if action == "add":
        c["description"] = insert(c["description"], False)
        r = insert(r, True)
    elif action == "remove":
        c["description"] = strip(c["description"])
        r = strip(r)
    else:
        sys.exit(__doc__)
    json.dump(c, open(coll, "w"), indent=2, ensure_ascii=False)
    open(readme, "w").write(r)
    print(c["description"][:1600])


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
