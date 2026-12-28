#!/usr/bin/env python3
"""Correct the fields the extension schemas reject, and the host provider (#1061).

    fix_extension_fields.py <live.json> <new.json>

Clears rashid PTL-EXT-001 and PTL-PRV-002:
  * the vector extension is no longer declared where an asset carries `vector:layers`, which
    its schema does not define; the field stays, because the apps read it;
  * a raster band typed `byte` (GDAL's Byte) is `uint8`; a null `nodata` and a statistics
    `sum` are removed;
  * an empty `renders` gets one render per COG, from the band's class colours;
  * the lab is the only host, listed last, because the files are served from NRP. An upstream
    archive keeps its name and url and loses the role (as in #1033).

Every other value and the key order are kept. Exit 0 when new.json was written, 3 when there
was nothing to change.
"""
import json
import sys

VECTOR_EXT = "https://stac-extensions.github.io/vector/v0.1.0/schema.json"
LAB = "Boettiger Lab"


def fix(doc: dict) -> list[str]:
    done = []
    assets = doc.get("assets") or {}
    exts = doc.get("stac_extensions") or []
    if VECTOR_EXT in exts and any("vector:layers" in a for a in assets.values()):
        exts.remove(VECTOR_EXT)
        done.append("vector-ext")
    for a in assets.values():
        for b in a.get("raster:bands") or []:
            if b.get("data_type") == "byte":
                b["data_type"] = "uint8"
                done.append("dtype")
            if "nodata" in b and b["nodata"] is None:
                del b["nodata"]
                done.append("nodata")
            if "sum" in (b.get("statistics") or {}):
                del b["statistics"]["sum"]
                done.append("sum")
    if doc.get("renders") == {}:
        for key, a in assets.items():
            band = (a.get("raster:bands") or [{}])[0]
            if not band.get("classification:classes"):
                continue
            doc["renders"][key.removesuffix("-cog")] = {
                "title": a["title"].removesuffix(" (COG)"), "assets": [key], "resampling": "nearest",
                "colormap": {str(c["value"]): f"#{c['color_hint']}" for c in band["classification:classes"]},
                "nodata": band["nodata"]}
            done.append("render")
    providers = doc.get("providers") or []
    hosts = [p for p in providers if "host" in (p.get("roles") or [])]
    lab = [p for p in providers if p.get("name") == LAB]
    if len(lab) == 1 and hosts and hosts != lab:
        for p in hosts:
            p["roles"] = [r for r in p["roles"] if r != "host"]
            if not p["roles"]:
                del p["roles"]
        lab[0]["roles"] = [r for r in lab[0].get("roles") or [] if r != "host"] + ["host"]
        providers.remove(lab[0])
        providers.append(lab[0])
        done.append("host")
    return done


def main(live: str, new: str) -> int:
    doc = json.load(open(live))
    changed = fix(doc)
    if not changed:
        return 3
    with open(new, "w") as f:
        json.dump(doc, f, indent=2, ensure_ascii=False)
        f.write("\n")
    print(" ".join(f"{k}:{changed.count(k)}" for k in dict.fromkeys(changed)))
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
