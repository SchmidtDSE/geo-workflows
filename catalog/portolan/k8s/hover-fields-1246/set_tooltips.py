#!/usr/bin/env python3
"""Set `glen:tooltip_fields` on published MapLibre styles (#1246).

    set_tooltips.py spec.json            # DRY=1 in the environment writes nothing

spec.json lists, per style, its public URL, its PMTiles file and source layer, the hover list it
had when the spec was made (`old`), and the new list (`tooltip_fields`). For each style this
reads the live object through rclone, refuses it if its list is no longer `old` (someone changed
it since), checks every new field against the PMTiles file's vector_layers, sets the list, and
uploads it in place. Nothing else in the style changes. Prints DONE/WOULD/FAIL per style and
exits non-zero if any failed.
"""
import gzip
import json
import os
import struct
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request

PUBLIC = "https://s3-west.nrp-nautilus.io/"
INTERNAL = os.environ.get("S3_INTERNAL", "http://rook-ceph-rgw-nautiluss3.rook/")
DRY = os.environ.get("DRY", "1") == "1"


def key_of(url):
    assert url.startswith(PUBLIC), url
    return urllib.parse.unquote(url[len(PUBLIC):])


def _range(url, start, end):
    req = urllib.request.Request(url, headers={"Range": f"bytes={start}-{end}"})
    for i in range(5):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read()
        except Exception:
            if i == 4:
                raise


def pm_fields(url, layer):
    url = INTERNAL + urllib.parse.quote(key_of(url))
    head = _range(url, 0, 126)
    if head[:7] != b"PMTiles" or head[7] != 3:
        raise ValueError("not a PMTiles v3 file")
    off, ln = struct.unpack_from("<QQ", head, 24)
    raw = _range(url, off, off + ln - 1)
    meta = json.loads(gzip.decompress(raw) if head[97] == 2 else raw)
    layers = {l["id"]: set((l.get("fields") or {})) for l in meta.get("vector_layers") or []}
    for l in (meta.get("tilestats") or {}).get("layers", []):
        layers.setdefault(l["layer"], {a["attribute"] for a in l.get("attributes", [])})
    return layers[layer] if layer in layers else next(iter(layers.values()))


def rclone(*args, **kw):
    return subprocess.run(["rclone", *args], check=True, capture_output=True, **kw).stdout


def one(e):
    key = key_of(e["style"])
    live = rclone("cat", f"nrp:{key}")
    sty = json.loads(live)
    meta = sty.setdefault("metadata", {})
    have = meta.get("glen:tooltip_fields") or []
    if have == e["tooltip_fields"]:
        return f"SAME {key}"
    if have != e["old"]:
        return f"FAIL {key}: live list {have} is not the spec's old list {e['old']}"
    missing = [f for f in e["tooltip_fields"] if f not in pm_fields(e["pmtiles"], e["layer"])]
    if missing:
        return f"FAIL {key}: not in the tiles {missing}"
    meta["glen:tooltip_fields"] = e["tooltip_fields"]
    text = live.decode()
    body = json.dumps(sty, indent=2 if "\n " in text else None, ensure_ascii=False)
    if text.endswith("\n"):
        body += "\n"
    if DRY:
        return f"WOULD {key}: {have} -> {e['tooltip_fields']}"
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        f.write(body)
    if rclone("cat", f"nrp:{key}") != live:
        return f"FAIL {key}: changed while this ran"
    rclone("copyto", f.name, f"nrp:{key}", "--retries", "10", "--low-level-retries", "20")
    os.unlink(f.name)
    return f"DONE {key}: {have} -> {e['tooltip_fields']}"


def main():
    spec = json.load(open(sys.argv[1]))
    lines = []
    for e in spec:
        try:
            lines.append(one(e))
        except Exception as ex:  # noqa: BLE001 — reported per style
            lines.append(f"FAIL {e['style']}: {type(ex).__name__}: {ex}")
        print(lines[-1], flush=True)
    n = {w: sum(l.startswith(w) for l in lines) for w in ("DONE", "WOULD", "SAME", "FAIL")}
    print(" ".join(f"{k} {v}" for k, v in n.items()))
    return 1 if n["FAIL"] else 0


if __name__ == "__main__":
    sys.exit(main())
