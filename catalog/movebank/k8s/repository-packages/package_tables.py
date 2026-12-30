#!/usr/bin/env python3
"""Per-package tables of the Movebank Data Repository (#1223).

Usage: package_tables.py MANIFEST.json INDEX STRIDE   (STRIDE = number of packages gives one per index)

For each package INDEX, INDEX+STRIDE, ... of the manifest, reads the files staged unchanged under
s3://public-movebank/raw/mdr/<key>/files/ and writes

  repository-packages/<key>/locations.parquet       every row of the package's event tables with both
                                                    coordinates, all original columns under their
                                                    Movebank names, plus source_file, _cng_fid and a
                                                    point geometry (none when out of range)
  repository-packages/<key>/reference-data.parquet  every reference-data file, plus source_file

and raw/mdr/<key>/tables.json (rows, column types, extent, sizes and checksums, for the STAC), then
raw/mdr/<key>/_TABLES. A package with _TABLES is skipped, so the job can be rerun.

Which files to read comes from profile.json (stage_extract.py). A file staging could not read is
tried again, unless it is a later part of a split series whose first part is not an event table
(acceleration, barometer, magnetometer). Each CSV is normalised to UTF-8 with LF line endings first:
a file with an LF header and CRLF rows defeats DuckDB's dialect detection (move.258), and one is a
Mac OS 9 export, Mac Roman with bare CR line endings (move.377).

Columns are read as text and then typed per package: BIGINT, DOUBLE, BOOLEAN or TIMESTAMP when every
non-empty value converts (a BIGINT must also print back unchanged, so identifiers with leading zeros
stay text; a DOUBLE must have none either), otherwise VARCHAR. Empty strings become NULL.
"""
import codecs
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import zipfile
from pathlib import Path

import duckdb

BUCKET = "public-movebank"
R = ["--retries", "10", "--low-level-retries", "20", "--retries-sleep", "20s"]
EVENT_COLS = {"timestamp", "location-long", "location-lat"}
CSV = ("delim=',', quote='\"', escape='\"', all_varchar=true, null_padding=true, strict_mode=false, "
       "max_line_size=10000000")
SPLIT = re.compile(r"(.*?)[-_ ]?(\d+)of(\d+)\.csv$", re.I)
WORK = Path(os.environ.get("WORK", "/tmp/pkg"))
LOCAL = os.environ.get("LOCAL")  # a directory holding <key>/files/ and <key>/profile.json, for tests


def sh(*a, **kw):
    return subprocess.run(list(a), check=True, **kw)


def remote_exists(path):
    if LOCAL:
        return False
    r = subprocess.run(["rclone", "lsf", f"nrp:{BUCKET}/{path}"], capture_output=True, text=True)
    return r.returncode == 0 and r.stdout.strip() != ""


def fetch(path, dest):
    if LOCAL:
        shutil.copyfile(Path(LOCAL) / path.removeprefix("raw/mdr/"), dest)
    else:
        sh("rclone", "copyto", f"nrp:{BUCKET}/{path}", str(dest), *R)


def put(src, path):
    if LOCAL:
        out = Path(LOCAL) / "out" / path
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, out)
    else:
        sh("rclone", "copyto", str(src), f"nrp:{BUCKET}/{path}", *R)


def sha256(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return "1220" + h.hexdigest()  # multihash, as file:checksum wants


def natural(name):
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", name)]


def wanted(profile):
    """The profile sources to read, each tagged 'event' or 'reference' or 'retry'."""
    by_src = {x["source"]: x for x in profile["files"]}
    series_first = {}
    for x in profile["files"]:
        m = SPLIT.match(Path(x["source"]).name)
        if m and int(m.group(2)) == 1:
            series_first[m.group(1).lower()] = x
    out = {}
    for src, x in by_src.items():
        if x.get("event_table") and x.get("rows_with_coordinates"):
            out[src] = "event"
        elif "columns" in x and not x.get("event_table") and "reference" in src.lower():
            out[src] = "reference"
        elif "error" in x:
            m = SPLIT.match(Path(src).name)
            if m and int(m.group(2)) > 1:
                first = series_first.get(m.group(1).lower())
                if first is not None and first.get("event_table") is False:
                    continue  # a sensor series with no coordinates
            out[src] = "retry"
    return out


def normalise(src, dst):
    """Copy a CSV as UTF-8 with LF line endings. CRLF and bare CR (classic Mac OS) both become LF.
    A file that is not valid UTF-8 is transcoded: from Mac Roman when its lines end in bare CR (the
    Mac OS 9 export move.377 is), otherwise from Windows-1252. Returns the source encoding."""
    dec = codecs.getincrementaldecoder("utf-8")()
    lf = cr = 0
    ok = True
    with open(src, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 22), b""):
            lf += chunk.count(b"\n")
            cr += chunk.count(b"\r")
            if ok:
                try:
                    dec.decode(chunk)
                except UnicodeDecodeError:
                    ok = False
    enc = "utf-8" if ok else ("mac_roman" if cr and not lf else "cp1252")
    dec = codecs.getincrementaldecoder(enc)()
    with open(src, "rb") as f, open(dst, "w", encoding="utf-8", newline="") as g:
        prev = ""
        for chunk in iter(lambda: f.read(1 << 22), b""):
            text = prev + dec.decode(chunk)
            prev = ""
            if text.endswith("\r"):
                text, prev = text[:-1], "\r"
            g.write(text.replace("\r\n", "\n").replace("\r", "\n"))
        g.write((prev + dec.decode(b"", final=True)).replace("\r", "\n"))
    return enc


def first_line(path):
    with open(path, "rb") as f:
        return f.readline(100000).decode("utf-8", "replace")


def csv_rel(path, names=None, serial=False):
    opts = CSV + (", parallel=false" if serial else "")
    if names:
        cols = ", ".join("'" + c.replace("'", "''") + "'" for c in names)
        return f"read_csv('{path}', header=false, names=[{cols}], {opts})"
    return f"read_csv('{path}', header=true, {opts})"


def q(c):
    return '"' + c.replace('"', '""') + '"'


def lit(s):
    return "'" + s.replace("'", "''") + "'"


IDENTIFIER = re.compile(r"(identifier|[-_:]id)$", re.I)


class Package:
    def __init__(self, key, d):
        self.key, self.d = key, d
        self.con = duckdb.connect()
        # DuckDB takes the node's core count, not the pod's CPU limit, and per-thread state for every
        # column outgrew 4 GB on 128 million rows (move.3361).
        self.con.execute(f"SET threads={os.environ.get('DUCKDB_THREADS', '2')}; "
                         f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY_LIMIT', '4GB')}'; "
                         f"SET temp_directory='{d}/duck'; SET preserve_insertion_order=true")
        self.con.execute("INSTALL spatial; LOAD spatial; SET geometry_always_xy = true")
        self.parts = {"event": [], "reference": []}
        self.headers = {}
        self.log = []

    def read_csv(self, path, source, kind):
        norm = self.d / "n.csv"
        enc = normalise(path, norm)
        try:
            # Quoted newlines (multi-line comment fields) defeat the parallel reader.
            try:
                self._read(norm, source, kind, False, enc)
            except duckdb.Error as e:
                if "parallel=false" not in str(e):
                    raise
                self._read(norm, source, kind, True, enc)
        except Exception as e:
            self.log.append({"source": source, "error": str(e)[:1000]})
        finally:
            norm.unlink(missing_ok=True)

    def _read(self, norm, source, kind, serial, encoding):  # encoding: of the source, for the log
        names = None
        m = SPLIT.match(Path(source).name)
        series = m.group(1).lower() if m else None
        try:
            if m and int(m.group(2)) > 1 and "location-long" not in first_line(norm):
                names = self.headers.get(series)
                if not names:
                    raise ValueError("split part with no header, and no part 1 read")
            rel = csv_rel(norm, names, serial)
            cols = [c for (c,) in self.con.execute(
                f"SELECT column_name FROM (DESCRIBE SELECT * FROM {rel})").fetchall()]
            if m and int(m.group(2)) == 1:
                self.headers[series] = cols
            is_event = EVENT_COLS <= set(cols)
            if kind == "retry":
                kind = "event" if is_event else ("reference" if "reference" in source.lower() else None)
            if kind is None or (kind == "event" and not is_event):
                self.log.append({"source": source, "skipped": "not an event or reference table"})
                return
            where = ""
            if kind == "event":
                where = (f"WHERE TRY_CAST({q('location-long')} AS DOUBLE) IS NOT NULL "
                         f"AND TRY_CAST({q('location-lat')} AS DOUBLE) IS NOT NULL")
            part = self.d / f"{kind}-{len(self.parts[kind])}.parquet"
            sel = ", ".join(f"nullif({q(c)}, '') AS {q(c)}" for c in cols)
            self.con.execute(f"COPY (SELECT {sel}, {lit(source)} AS source_file FROM {rel} {where}) "
                             f"TO '{part}' (FORMAT parquet, COMPRESSION zstd)")
            n = self.con.execute(f"SELECT count(*) FROM '{part}'").fetchone()[0]
            self.parts[kind].append(part)
            self.log.append({"source": source, "kind": kind, "rows": n, **({"serial": True} if serial else {}),
                             **({"encoding": encoding} if encoding != "utf-8" else {})})
        except ValueError as e:
            self.log.append({"source": source, "error": str(e)[:1000]})

    def types(self, rel, cols):
        """One lossless type per column, from one pass over the text values."""
        checks = []
        for i, c in enumerate(cols):
            v = q(c)
            checks += [
                f"count({v}) AS n{i}",
                f"count(*) FILTER (WHERE {v} IS NOT NULL AND (TRY_CAST({v} AS BIGINT) IS NULL "
                f"OR CAST(TRY_CAST({v} AS BIGINT) AS VARCHAR) <> {v})) AS i{i}",
                # A plain decimal only: DuckDB also casts "17_07" (as 1707), and a leading zero
                # ("0012") would be lost as a number, so either keeps the column text.
                f"count(*) FILTER (WHERE {v} IS NOT NULL AND (TRY_CAST({v} AS DOUBLE) IS NULL "
                f"OR NOT regexp_full_match({v}, '\\s*[+-]?([1-9][0-9]*|0)?(\\.[0-9]+)?([eE][+-]?[0-9]+)?\\s*') "
                f"OR NOT regexp_matches({v}, '[0-9]'))) AS f{i}",
                f"count(*) FILTER (WHERE {v} IS NOT NULL AND lower({v}) NOT IN ('true', 'false')) AS b{i}",
                f"count(*) FILTER (WHERE {v} IS NOT NULL AND TRY_CAST({v} AS TIMESTAMP) IS NULL) AS t{i}",
                f"approx_count_distinct({v}) AS a{i}",
            ]
        row = self.con.execute(f"SELECT {', '.join(checks)} FROM {rel}").fetchone()
        out = {}
        self.approx = {}
        for i, c in enumerate(cols):
            n, bad_i, bad_f, bad_b, bad_t, approx = row[6 * i:6 * i + 6]
            self.approx[c] = approx
            if c == "source_file" or n == 0:
                out[c] = "VARCHAR"
            elif bad_i == 0:
                out[c] = "BIGINT"
            elif bad_f == 0 and not IDENTIFIER.search(c):
                # an identifier is text unless it is a whole number: "1.10" must not become 1.1
                out[c] = "DOUBLE"
            elif bad_b == 0:
                out[c] = "BOOLEAN"
            elif bad_t == 0:
                out[c] = "TIMESTAMP"
            else:
                out[c] = "VARCHAR"
        return out

    def write(self, kind, out):
        parts = self.parts[kind]
        if not parts:
            return None
        files = ", ".join(lit(str(p)) for p in parts)
        rel = f"read_parquet([{files}], union_by_name=true)"
        # _cng_fid = rows before this part + row number in it (a window over every row would not fit)
        whens, n = [], 0
        for p in parts:
            whens.append(f"WHEN {lit(str(p))} THEN {n}")
            n += self.con.execute(f"SELECT count(*) FROM '{p}'").fetchone()[0]
        case = f"CASE filename {' '.join(whens)} END"
        cols = [c for (c,) in self.con.execute(f"SELECT column_name FROM (DESCRIBE SELECT * FROM {rel})").fetchall()]
        cols = [c for c in cols if c != "source_file"] + ["source_file"]
        t = self.types(rel, cols)
        sel = [f"CAST({q(c)} AS {t[c]}) AS {q(c)}" for c in cols]
        if kind == "event":
            lon, lat = "TRY_CAST(\"location-long\" AS DOUBLE)", "TRY_CAST(\"location-lat\" AS DOUBLE)"
            sel = [f"CAST({case} + file_row_number AS BIGINT) AS _cng_fid"] + sel + [
                f"CASE WHEN abs({lon}) <= 180 AND abs({lat}) <= 90 THEN ST_Point({lon}, {lat}) END AS geom"]
            src = (f"read_parquet([{files}], union_by_name=true, filename=true, file_row_number=true)")
        else:
            src = rel
        self.con.execute(f"COPY (SELECT {', '.join(sel)} FROM {src}) TO '{out}' "
                         f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000)")
        # Distinct values of the low-cardinality columns, for the STAC's coded-column lists.
        few = [c for c in cols if c != "source_file" and 0 < self.approx[c] <= 60]
        values = {}
        if few:
            row = self.con.execute("SELECT " + ", ".join(
                f"list(DISTINCT CAST({q(c)} AS VARCHAR) ORDER BY CAST({q(c)} AS VARCHAR)) FILTER (WHERE {q(c)} IS NOT NULL)"
                for c in few) + f" FROM '{out}'").fetchone()
            values = {c: v for c, v in zip(few, row) if v is not None and len(v) <= 50}
        info = {"rows": self.con.execute(f"SELECT count(*) FROM '{out}'").fetchone()[0],
                "columns": [{"name": c, "type": t[c], **({"values": values[c]} if c in values else {})} for c in cols],
                "file:size": out.stat().st_size, "file:checksum": sha256(out),
                "created": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        if kind == "event":
            info["columns"] = [{"name": "_cng_fid", "type": "BIGINT"}] + info["columns"] + [
                {"name": "geom", "type": "GEOMETRY"}]
            e = self.con.execute(f"""SELECT ST_XMin(ST_Extent_Agg(geom)), ST_YMin(ST_Extent_Agg(geom)),
                ST_XMax(ST_Extent_Agg(geom)), ST_YMax(ST_Extent_Agg(geom)), count(geom)
                FROM '{out}'""").fetchone()
            info["bbox"], info["rows_with_geometry"] = list(e[:4]), e[4]
            if t.get("timestamp") == "TIMESTAMP":
                lo, hi = self.con.execute(f"SELECT min(timestamp), max(timestamp) FROM '{out}'").fetchone()
                info["time"] = [str(lo), str(hi)]
        return info


def do_package(pkg):
    key = pkg["handle"].split("/")[-1]
    base = f"raw/mdr/{key}"
    if remote_exists(f"{base}/_TABLES") and not os.environ.get("FORCE"):
        print(f"{key}: done already", flush=True)
        return
    t0 = time.time()
    d = WORK / key
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    fetch(f"{base}/profile.json", d / "profile.json")
    want = wanted(json.load(open(d / "profile.json")))
    if not any(k == "event" for k in want.values()) and not any(k == "retry" for k in want.values()):
        print(f"{key}: no location records", flush=True)
        shutil.rmtree(d, ignore_errors=True)
        return
    p = Package(key, d)
    top = {}
    for src in want:
        top.setdefault(src.split(".zip/")[0] + ".zip" if ".zip/" in src else src, []).append(src)
    for name in sorted(top, key=natural):
        local = d / "f"
        fetch(f"{base}/files/{name}", local)
        if name.lower().endswith(".zip"):
            with zipfile.ZipFile(local) as z:
                members = {f"{name}/{m.filename}": m for m in z.infolist()}
                for src in sorted(top[name], key=natural):
                    out = d / "m.csv"
                    with z.open(members[src]) as s, open(out, "wb") as g:
                        try:
                            shutil.copyfileobj(s, g, 1 << 20)
                        except zipfile.BadZipFile:  # CRC damaged upstream; profile.json records it
                            pass
                    if out.stat().st_size < members[src].file_size:
                        with z.open(members[src]) as s, open(out, "wb") as g:
                            s._expected_crc = None
                            shutil.copyfileobj(s, g, 1 << 20)
                    p.read_csv(out, src, want[src])
                    out.unlink()
        else:
            p.read_csv(local, name, want[name])
        local.unlink()
    summary = {"key": key, "log": p.log}
    for kind, fname in (("event", "locations.parquet"), ("reference", "reference-data.parquet")):
        out = d / fname
        info = p.write(kind, out)
        if info:
            put(out, f"repository-packages/{key}/{fname}")
            summary[fname] = info
            out.unlink()
    summary["seconds"] = round(time.time() - t0)
    (d / "tables.json").write_text(json.dumps(summary, indent=1, ensure_ascii=False, default=str))
    put(d / "tables.json", f"{base}/tables.json")
    (d / "_TABLES").write_text("")
    put(d / "_TABLES", f"{base}/_TABLES")
    p.con.close()
    shutil.rmtree(d, ignore_errors=True)
    loc = summary.get("locations.parquet", {})
    errs = [x for x in p.log if "error" in x]
    print(f"{key}: {loc.get('rows', 0):,} locations, {summary.get('reference-data.parquet', {}).get('rows', 0)} "
          f"reference rows, {len(errs)} errors, {summary['seconds']} s", flush=True)
    for e in errs:
        print("   ", e["source"], e["error"][:300], flush=True)


def main(manifest, index, stride):
    pk = json.load(open(manifest))["packages"]
    for p in pk[int(index)::int(stride)]:
        do_package(p)


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
