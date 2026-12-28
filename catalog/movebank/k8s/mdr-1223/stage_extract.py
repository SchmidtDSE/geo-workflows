#!/usr/bin/env python3
"""Stage and extract Movebank Data Repository packages (#1223).

Usage: stage_extract.py MANIFEST.json INDEX STRIDE   (STRIDE = number of packages gives one package per index)

Handles packages INDEX, INDEX+STRIDE, ... of the manifest (sorted by handle). For each package:

1. Downloads every file, checks it against the repository's MD5, and copies it unchanged to
   nrp:public-movebank/raw/mdr/<key>/files/ (the staged raw; <key> is the handle suffix, e.g. move.331).
2. Opens every CSV, including CSVs inside zips. A CSV whose header has timestamp, location-long and
   location-lat is a Movebank event table. All its columns are read as text, so no file is lost to
   type guessing.
3. Writes the rows that have both coordinates, with the columns common to all studies, to
   nrp:public-movebank/raw/mdr/<key>/parts/<n>.parquet. Which sensor types count as locations is
   decided when the parts are merged, from the profiles.
4. Writes nrp:public-movebank/raw/mdr/<key>/profile.json: per file, its columns, row count, rows with
   coordinates, rows per sensor type, timestamps that did not parse, and any read error; then a
   _DONE marker. A package with _DONE is skipped, so the job can be rerun.
"""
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
COMMON = {  # Movebank attribute -> combined-table column
    "event-id": "event_id",
    "individual-local-identifier": "individual_local_identifier",
    "tag-local-identifier": "tag_local_identifier",
    "individual-taxon-canonical-name": "individual_taxon_canonical_name",
    "sensor-type": "sensor_type",
    "visible": "visible",
}
WORK = Path(os.environ.get("WORK", "/tmp/mdr"))
# Movebank exports are comma-separated with double quotes; set the dialect rather than sniff it,
# because sniffing fails on some large files whose header is fine.
CSV = "delim=',', quote='\"', escape='\"', all_varchar=true, null_padding=true, strict_mode=false, max_line_size=10000000"
SPLIT = re.compile(r"(.*?)[-_ ]?(\d+)of(\d+)\.csv$", re.I)


def csv_rel(path, names=None):
    """A split file's later parts (2of6, ...) carry no header line: read them with part 1's names."""
    if names:
        cols = ", ".join("'" + c.replace("'", "''") + "'" for c in names)
        return f"read_csv('{path}', header=false, names=[{cols}], {CSV})"
    return f"read_csv('{path}', header=true, {CSV})"


def sh(*a, **kw):
    return subprocess.run(list(a), check=True, **kw)


def remote_exists(path):
    r = subprocess.run(["rclone", "lsf", f"nrp:{BUCKET}/{path}"], capture_output=True, text=True)
    return r.returncode == 0 and r.stdout.strip() != ""


def md5(p):
    h = hashlib.md5()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def download(f, dest):
    for i in range(5):
        try:
            sh("curl", "-fsSL", "--retry", "5", "--retry-delay", "10", "-o", str(dest), f["url"])
            got = md5(dest)
            if got == f["md5"]:
                return
            print(f"  md5 mismatch for {f['name']}: {got} != {f['md5']} (try {i + 1})", flush=True)
        except subprocess.CalledProcessError as e:
            print(f"  download failed for {f['name']}: {e} (try {i + 1})", flush=True)
        time.sleep(20 * (i + 1))
    raise RuntimeError(f"could not download {f['name']} with a matching MD5")


def csv_columns(con, path, names=None):
    return [c for (c,) in con.execute(f"SELECT column_name FROM (DESCRIBE SELECT * FROM {csv_rel(path, names)})").fetchall()]


def first_line(path):
    with open(path, "rb") as f:
        return f.readline(100000).decode("utf-8", "replace")


def extract(con, csv, pkg, source, part, headers):
    """Profile one CSV and write its rows with coordinates to `part`. Returns the profile.
    `headers` maps a split series to its part-1 columns, for the headerless later parts."""
    prof = {"source": source}
    names = None
    m = SPLIT.match(Path(source).name)
    if m and int(m.group(2)) > 1 and "location-long" not in first_line(csv):
        names = headers.get(m.group(1).lower())
        if not names:
            prof["error"] = "header: split part with no header, and no part 1 seen"
            return prof
        prof["header_from_part_1"] = True
    try:
        cols = csv_columns(con, csv, names)
        if m and int(m.group(2)) == 1:
            headers[m.group(1).lower()] = cols
    except Exception as e:  # not a readable CSV
        prof["error"] = f"header: {e}"[:500]
        return prof
    prof["columns"] = cols
    if not EVENT_COLS <= set(cols):
        prof["event_table"] = False
        return prof
    prof["event_table"] = True
    rel = csv_rel(csv, names)
    q = lambda c: f'"{c}"'
    sel = [
        # A package can hold no Movebank study id, or several ("multiple"): then the row's own
        # study-name is the only study label, and the package (from the part's path) is the key.
        f"CAST({int(pkg['study_id'])} AS BIGINT) AS study_id" if pkg["study_id"].isdigit() else "CAST(NULL AS BIGINT) AS study_id",
        f"{q('study-name')} AS study_name" if "study-name" in cols else "CAST(NULL AS VARCHAR) AS study_name",
        f"'{pkg['doi']}' AS package_doi",
        f"'{source.replace(chr(39), chr(39) * 2)}' AS source_file",
        f"TRY_CAST({q('event-id')} AS BIGINT) AS event_id" if "event-id" in cols else "CAST(NULL AS BIGINT) AS event_id",
    ]
    for mb, out in COMMON.items():
        if out in ("event_id", "visible"):
            continue
        sel.append(f"{q(mb)} AS {out}" if mb in cols else f"CAST(NULL AS VARCHAR) AS {out}")
    sel += [
        f"TRY_CAST({q('timestamp')} AS TIMESTAMP) AS timestamp",
        f"TRY_CAST({q('location-long')} AS DOUBLE) AS location_long",
        f"TRY_CAST({q('location-lat')} AS DOUBLE) AS location_lat",
        f"TRY_CAST({q('visible')} AS BOOLEAN) AS visible" if "visible" in cols else "CAST(NULL AS BOOLEAN) AS visible",
    ]
    try:
        con.execute(f"CREATE OR REPLACE TEMP TABLE t AS SELECT {', '.join(sel)}, "
                f"{q('timestamp')} AS timestamp_raw, {q('location-long')} AS long_raw, "
                f"{q('location-lat')} AS lat_raw FROM {rel}")
        st = "sensor_type"
        prof["rows"] = con.execute("SELECT count(*) FROM t").fetchone()[0]
        prof["rows_with_coordinates"] = con.execute(
            "SELECT count(*) FROM t WHERE location_long IS NOT NULL AND location_lat IS NOT NULL").fetchone()[0]
        prof["sensor_types"] = dict(con.execute(f"SELECT coalesce({st}, '<none>'), count(*) FROM t GROUP BY 1").fetchall())
        prof["sensor_types_with_coordinates"] = dict(con.execute(
            f"SELECT coalesce({st}, '<none>'), count(*) FROM t WHERE location_long IS NOT NULL "
            f"AND location_lat IS NOT NULL GROUP BY 1").fetchall())
        prof["timestamp_unparsed"] = con.execute(
            "SELECT count(*) FROM t WHERE timestamp IS NULL AND timestamp_raw IS NOT NULL AND timestamp_raw <> ''").fetchone()[0]
        prof["coordinates_unparsed"] = con.execute(
            "SELECT count(*) FROM t WHERE (location_long IS NULL AND long_raw IS NOT NULL AND long_raw <> '') "
            "OR (location_lat IS NULL AND lat_raw IS NOT NULL AND lat_raw <> '')").fetchone()[0]
        prof["out_of_range"] = con.execute(
            "SELECT count(*) FROM t WHERE abs(location_long) > 180 OR abs(location_lat) > 90").fetchone()[0]
        if prof["rows_with_coordinates"]:
            con.execute(f"COPY (SELECT * EXCLUDE (timestamp_raw, long_raw, lat_raw) FROM t "
                    f"WHERE location_long IS NOT NULL AND location_lat IS NOT NULL) "
                    f"TO '{part}' (FORMAT parquet, COMPRESSION zstd)")
            prof["part"] = part.name
    except Exception as e:
        prof["error"] = f"read: {e}"[:1000]
    finally:
        con.execute("DROP TABLE IF EXISTS t")
    return prof


def do_package(pkg):
    key = pkg["handle"].split("/")[-1]
    base = f"raw/mdr/{key}"
    if remote_exists(f"{base}/_DONE") and not os.environ.get("FORCE"):
        print(f"{key}: done already", flush=True)
        return
    t0 = time.time()
    d = WORK / key
    shutil.rmtree(d, ignore_errors=True)
    (d / "parts").mkdir(parents=True)
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{os.environ.get('DUCKDB_MEMORY_LIMIT', '5GB')}'; "
            f"SET temp_directory='{d}/duck'; SET preserve_insertion_order=false")
    profiles, n, headers = [], 0, {}
    # Natural order, so a split series' part 1 comes before 10of10.
    natural = lambda f: [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", f["name"])]
    for f in sorted(pkg["files"], key=natural):
        local = d / "f"
        download(f, local)
        sh("rclone", "copyto", str(local), f"nrp:{BUCKET}/{base}/files/{f['name']}", *R)
        def run(path, source):
            nonlocal n
            p = extract(con, path, pkg, source, d / "parts" / f"{n}.parquet", headers)
            profiles.append(p)
            n += 1 if "part" in p else 0

        name = f["name"].lower()
        if name.endswith(".csv"):
            run(local, f["name"])
        elif name.endswith(".zip"):
            try:
                with zipfile.ZipFile(local) as z:
                    for m in z.infolist():
                        if (m.is_dir() or m.filename.startswith("__MACOSX")
                                or not m.filename.lower().endswith(".csv")):
                            continue
                        out = d / "m.csv"  # one member at a time, to keep disk use down
                        crc_ok = True
                        try:
                            with z.open(m) as src, open(out, "wb") as dst:
                                shutil.copyfileobj(src, dst, 1 << 20)
                        except zipfile.BadZipFile:
                            # The zip's own CRC disagrees though the file matches the repository's
                            # MD5: the archive is damaged upstream. Read it without the check, and say so.
                            crc_ok = False
                            with z.open(m) as src, open(out, "wb") as dst:
                                src._expected_crc = None
                                shutil.copyfileobj(src, dst, 1 << 20)
                        run(out, f"{f['name']}/{m.filename}")
                        if not crc_ok:
                            profiles[-1]["zip_crc_mismatch"] = True
                        out.unlink()
            except zipfile.BadZipFile as e:
                profiles.append({"source": f["name"], "error": f"zip: {e}"})
        local.unlink()
    if n:
        sh("rclone", "copy", str(d / "parts"), f"nrp:{BUCKET}/{base}/parts", *R)
    prof = {"key": key, "handle": pkg["handle"], "doi": pkg["doi"], "study_id": pkg["study_id"],
            "rights": pkg["rights"], "files": profiles, "seconds": round(time.time() - t0)}
    (d / "profile.json").write_text(json.dumps(prof, indent=1, ensure_ascii=False))
    sh("rclone", "copyto", str(d / "profile.json"), f"nrp:{BUCKET}/{base}/profile.json", *R)
    (d / "_DONE").write_text("")
    sh("rclone", "copyto", str(d / "_DONE"), f"nrp:{BUCKET}/{base}/_DONE", *R)
    con.close()
    shutil.rmtree(d, ignore_errors=True)
    rows = sum(p.get("rows_with_coordinates", 0) for p in profiles)
    errs = sum(1 for p in profiles if "error" in p)
    print(f"{key}: {len(pkg['files'])} files, {n} parts, {rows:,} rows with coordinates, "
          f"{errs} errors, {prof['seconds']} s", flush=True)


def main(manifest, index, stride):
    pk = json.load(open(manifest))["packages"]
    mine = pk[int(index)::int(stride)]
    print(f"index {index}: {len(mine)} packages", flush=True)
    for p in mine:
        do_package(p)


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
