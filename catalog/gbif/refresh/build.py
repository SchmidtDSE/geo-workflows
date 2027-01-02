"""GBIF refresh build (#1266): one GBIF AWS Open Data snapshot -> s3://public-gbif/<RELEASE>/.

Every step runs in short pods with DuckDB held to MEM (10GiB by default), spilling to local disk,
so no pod needs a large memory request and a preempted pod loses only its own few minutes of work
(measurements on #695 and SchmidtDSE/hexbuild#442). Steps, selected by MODE:

  index   one pod per unit of source files, grouped by bytes into UNITS units (no hand-set
          FILES_PER_CHUNK). Adds h0..h10, sorts the unit by (h0, h1, h2, h3) and writes one file
          per h0 with small row groups, so a later read of one (h1, h2, h3) range skips the rest.
          Also writes the unit's (h0, h1, h2, h3) row counts and a marker with its row totals.
  plan    one small pod. Groups each h0's (h1, h2, h3) keys, in sort order, into buckets of at
          most BUCKET_ROWS rows, and packs buckets into at most MAX_PODS sort pods of about
          POD_ROWS rows. Replaces the rechunk REMAP list: no partition is too big for a pod.
  sort    one pod per group of buckets. Each bucket is deduplicated by gbifid and sorted by
          h1..h5 on its own, then written as one part, with its taxonomy and species partials.
  append  one pod per h0. Streams the h0's sorted parts, in order, into hex/h0=<h0>/data_0.parquet
          (memory: one row group), and merges the taxonomy partials into taxonomy/h0=<h0>/.
  finish  one small pod. Builds species-h0-index.parquet, checks the build, writes
          build-status.json beside the release and, if every check passed, removes _build/.
          It publishes nothing: the STAC moves to a new release only after sign-off (#1266).

Each step skips work whose output already exists, so a restarted pod repeats nothing it finished.

Env: MODE, RELEASE (2027-01), SNAPSHOT (2027-01-01), UNITS, BUCKET_ROWS, POD_ROWS, MAX_PODS,
MEM, THREADS, MIN_SPECIES_OVERLAP, LIMIT_FILES (test runs only: index the first N files).
"""
import json
import os
import subprocess
import sys
import time

import duckdb

MODE = os.environ["MODE"]
RELEASE = os.environ["RELEASE"]
SNAPSHOT = os.environ["SNAPSHOT"]
UNITS = int(os.environ.get("UNITS", "200"))
BUCKET_ROWS = int(os.environ.get("BUCKET_ROWS", "25000000"))
POD_ROWS = int(os.environ.get("POD_ROWS", "50000000"))
MAX_PODS = int(os.environ.get("MAX_PODS", "200"))
MEM = os.environ.get("MEM", "10GiB")
THREADS = int(os.environ.get("THREADS", "4"))
MIN_SPECIES_OVERLAP = float(os.environ.get("MIN_SPECIES_OVERLAP", "0.9"))
LIMIT_FILES = int(os.environ.get("LIMIT_FILES", "0"))
INDEX = int(os.environ.get("JOB_COMPLETION_INDEX", "0"))

BUCKET = "public-gbif"
BASE = f"s3://{BUCKET}/{RELEASE}"
B = f"{BASE}/_build"
SRC_BUCKET = "gbif-open-data-us-east-1"
SRC_PREFIX = f"occurrence/{SNAPSHOT}/occurrence.parquet/"
SCRATCH = "/scratch"
ENDPOINT = os.environ.get("AWS_S3_ENDPOINT", "rook-ceph-rgw-nautiluss3.rook")
LIVE_COLLECTION = "https://s3-west.nrp-nautilus.io/public-gbif/collection.json"
TAXONOMY_COLS = ('kingdom, phylum, class, "order", family, genus, species, infraspecificepithet, '
                 'taxonrank, scientificname, verbatimscientificname, verbatimscientificnameauthorship')


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def terminate(msg):
    """Leave a short key=value summary where the driver reads it (the pod's termination message)."""
    log("SUMMARY", msg)
    try:
        with open("/dev/termination-log", "w") as f:
            f.write(msg)
    except OSError:
        pass


def connect():
    os.makedirs(f"{SCRATCH}/tmp", exist_ok=True)
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs")
    con.execute(f"SET memory_limit='{MEM}'; SET threads={THREADS}")
    con.execute(f"SET temp_directory='{SCRATCH}/tmp'")
    con.execute("SET http_retries=10; SET http_retry_wait_ms=3000; SET http_timeout=600")
    key, secret = os.environ.get("AWS_ACCESS_KEY_ID", ""), os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    con.execute(f"""CREATE SECRET nrp (TYPE S3, KEY_ID '{key}', SECRET '{secret}', REGION 'us-east-1',
        ENDPOINT '{ENDPOINT}', USE_SSL false, URL_STYLE 'path', SCOPE 's3://{BUCKET}')""")
    con.execute(f"""CREATE SECRET gbif (TYPE S3, KEY_ID '', SECRET '', REGION 'us-east-1',
        SCOPE 's3://{SRC_BUCKET}')""")
    return con


def s3fs():
    from pyarrow import fs
    return fs.S3FileSystem(access_key=os.environ["AWS_ACCESS_KEY_ID"],
                           secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
                           endpoint_override=ENDPOINT, scheme="http", region="us-east-1")


def exists(url):
    """Whether one S3 object exists. (DuckDB's glob() returns a path without wildcards as given,
    whether or not it exists, so it cannot answer this.)"""
    from pyarrow import fs
    return s3fs().get_file_info(url.removeprefix("s3://")).type != fs.FileType.NotFound


def globbed(con, pattern):
    """Objects matching a pattern with a wildcard."""
    return [r[0] for r in con.execute(f"SELECT file FROM glob('{pattern}') ORDER BY file").fetchall()]


def upload(local, url):
    """Copy a finished local file to S3 unchanged (no re-encode). The object appears only when whole."""
    from pyarrow import fs
    fs.copy_files(local, url.removeprefix("s3://"), destination_filesystem=s3fs())


def source_files():
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))
    files = [(o["Key"], o["Size"])
             for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=SRC_BUCKET, Prefix=SRC_PREFIX)
             for o in pg.get("Contents", []) if not o["Key"].endswith("/")]
    files.sort()
    if LIMIT_FILES:
        files = files[:LIMIT_FILES]
    return files


def units_of(files, n):
    """Contiguous groups of source files of about equal bytes: unit number for each file."""
    total = sum(s for _, s in files) or 1
    out, before = [], 0
    for _, s in files:
        out.append(min(n - 1, before * n // total))
        before += s
    return out


# ---------------------------------------------------------------- index
def index():
    marker = f"{B}/units/u{INDEX:04d}.parquet"
    con = connect()
    if exists(marker):
        log(f"unit {INDEX} already indexed; nothing to do")
        return
    files = source_files()
    mine = [f"s3://{SRC_BUCKET}/{k}" for (k, _), u in zip(files, units_of(files, UNITS)) if u == INDEX]
    log(f"unit {INDEX}: {len(mine)} of {len(files)} source files")
    if not mine:
        con.execute(f"COPY (SELECT {INDEX} AS unit, 0 AS files, 0::BIGINT AS rows_in, 0::BIGINT AS rows_out) "
                    f"TO '{marker}' (FORMAT parquet)")
        return
    con.execute("INSTALL h3 FROM community; LOAD h3")
    src = f"read_parquet({mine})"
    rows_in = con.execute(f"SELECT COUNT(*) FROM {src}").fetchone()[0]
    cell = "h3_latlng_to_cell(decimallatitude, decimallongitude, 10)"
    hs = ", ".join(f"h3_cell_to_parent({cell}, {r}) AS h{r}" for r in range(10))
    raw, srt = f"{SCRATCH}/unit.parquet", f"{SCRATCH}/sorted.parquet"
    t = time.time()
    con.execute(f"""COPY (SELECT *, {hs}, {cell} AS h10 FROM {src}
        WHERE decimallatitude BETWEEN -90 AND 90 AND decimallongitude BETWEEN -180 AND 180)
        TO '{raw}' (FORMAT parquet, COMPRESSION zstd)""")
    log(f"indexed in {time.time() - t:.0f}s")
    t = time.time()
    con.execute(f"COPY (SELECT * FROM '{raw}' ORDER BY h0, h1, h2, h3) TO '{srt}' "
                f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 20000)")
    os.remove(raw)
    log(f"sorted in {time.time() - t:.0f}s")
    h0s = con.execute(f"SELECT h0, COUNT(*) FROM '{srt}' GROUP BY 1 ORDER BY 1").fetchall()
    # The h0 value lives in the path, as in earlier releases: readers get it back as a hive column.
    for h0, n in h0s:
        con.execute(f"COPY (SELECT * EXCLUDE (h0) FROM '{srt}' WHERE h0 = {h0}) "
                    f"TO '{B}/stage1/h0={h0}/u{INDEX:04d}.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 20000)")
    con.execute(f"COPY (SELECT h0, h1, h2, h3, COUNT(*) AS n FROM '{srt}' GROUP BY ALL) "
                f"TO '{B}/counts/u{INDEX:04d}.parquet' (FORMAT parquet)")
    rows_out = sum(n for _, n in h0s)
    # Written last: its presence says the unit is complete.
    con.execute(f"COPY (SELECT {INDEX} AS unit, {len(mine)} AS files, {rows_in}::BIGINT AS rows_in, "
                f"{rows_out}::BIGINT AS rows_out) TO '{marker}' (FORMAT parquet)")
    terminate(f"unit={INDEX} files={len(mine)} rows_in={rows_in} rows_out={rows_out} h0s={len(h0s)}")


# ---------------------------------------------------------------- plan
def make_plan(keys, bucket_rows, pod_rows):
    """keys: [(h0, h1, h2, h3, n)] in sort order. Returns (buckets, assignments), where buckets are
    [bucket, h0, seq, rows, h1_lo, h1_hi, pod] and assignments [(bucket, h1, h2, h3)]."""
    buckets, assign = [], []
    cur = None
    for h0, h1, h2, h3, n in keys:
        if cur is None or cur[1] != h0 or (cur[3] and cur[3] + n > bucket_rows):
            seq = 0 if cur is None or cur[1] != h0 else cur[2] + 1
            cur = [len(buckets), h0, seq, 0, h1, h1, None]
            buckets.append(cur)
        cur[3] += n
        cur[5] = h1
        assign.append((cur[0], h1, h2, h3))
    pod, rows = 0, 0
    for b in buckets:
        if rows and rows + b[3] > pod_rows:
            pod, rows = pod + 1, 0
        b[6] = pod
        rows += b[3]
    return buckets, assign


def plan():
    con = connect()
    done = globbed(con, f"{B}/units/*.parquet")
    if len(done) != UNITS:
        have = {int(os.path.basename(f)[1:5]) for f in done}
        sys.exit(f"index incomplete: {len(done)} of {UNITS} units; missing {sorted(set(range(UNITS)) - have)[:20]}")
    keys = con.execute(f"""SELECT h0, h1, h2, h3, SUM(n)::BIGINT FROM read_parquet('{B}/counts/*.parquet')
        GROUP BY ALL ORDER BY h0, h1, h2, h3""").fetchall()
    pod_rows = POD_ROWS
    while True:
        buckets, assign = make_plan(keys, BUCKET_ROWS, pod_rows)
        pods = buckets[-1][6] + 1
        if pods <= MAX_PODS:
            break
        pod_rows = int(pod_rows * 1.25)
        log(f"{pods} pods > {MAX_PODS}; raising POD_ROWS to {pod_rows}")
    con.execute("CREATE TABLE b (bucket INT, h0 BIGINT, seq INT, rows BIGINT, h1_lo UBIGINT, h1_hi UBIGINT, pod INT)")
    con.executemany("INSERT INTO b VALUES (?, ?, ?, ?, ?, ?, ?)", buckets)
    con.execute("CREATE TABLE k (bucket INT, h1 UBIGINT, h2 UBIGINT, h3 UBIGINT)")
    con.executemany("INSERT INTO k VALUES (?, ?, ?, ?)", assign)
    con.execute(f"COPY b TO '{B}/plan/buckets.parquet' (FORMAT parquet)")
    con.execute(f"COPY k TO '{B}/plan/keys.parquet' (FORMAT parquet)")
    big = max(b[3] for b in buckets)
    h0s = len({b[1] for b in buckets})
    terminate(f"pods={pods} buckets={len(buckets)} h0s={h0s} rows={sum(b[3] for b in buckets)} "
              f"largest_bucket={big} pod_rows={pod_rows}")
    if big > 2 * BUCKET_ROWS:
        log(f"WARNING: one (h1, h2, h3) key holds {big} rows, above twice BUCKET_ROWS")


# ---------------------------------------------------------------- sort
def sort():
    con = connect()
    rows = con.execute(f"SELECT bucket, h0, seq, h1_lo, h1_hi FROM '{B}/plan/buckets.parquet' "
                       f"WHERE pod = {INDEX} ORDER BY bucket").fetchall()
    con.execute(f"CREATE TABLE keys AS SELECT * FROM '{B}/plan/keys.parquet' "
                f"WHERE bucket IN (SELECT bucket FROM '{B}/plan/buckets.parquet' WHERE pod = {INDEX})")
    log(f"pod {INDEX}: {len(rows)} buckets")
    for bucket, h0, seq, lo, hi in rows:
        part = f"{B}/sorted/h0={h0}/part_{seq:05d}.parquet"
        if exists(part):
            log(f"bucket {bucket} (h0={h0} part {seq}) already sorted")
            continue
        t = time.time()
        local = f"{SCRATCH}/part.parquet"
        # h1 bounds let DuckDB skip stage-1 row groups outside the bucket; the join keeps it exact.
        con.execute(f"""COPY (
            SELECT s.* FROM read_parquet('{B}/stage1/h0={h0}/*.parquet', hive_partitioning = true) s
            SEMI JOIN (SELECT h1, h2, h3 FROM keys WHERE bucket = {bucket}) k USING (h1, h2, h3)
            WHERE s.h1 BETWEEN {lo} AND {hi}
            QUALIFY row_number() OVER (PARTITION BY gbifid) = 1
            ORDER BY h1, h2, h3, h4, h5)
            TO '{local}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
        n, d = con.execute(f"SELECT COUNT(*), COUNT(DISTINCT gbifid) FROM '{local}'").fetchone()
        assert n == d, f"bucket {bucket}: {n} rows but {d} distinct gbifid"
        tax, spp = f"{SCRATCH}/tax.parquet", f"{SCRATCH}/spp.parquet"
        con.execute(f"COPY (SELECT {TAXONOMY_COLS}, COUNT(*) AS n FROM '{local}' GROUP BY ALL) "
                    f"TO '{tax}' (FORMAT parquet, COMPRESSION zstd)")
        con.execute(f"COPY (SELECT DISTINCT specieskey, species FROM '{local}' WHERE specieskey IS NOT NULL) "
                    f"TO '{spp}' (FORMAT parquet, COMPRESSION zstd)")
        upload(tax, f"{B}/taxonomy/h0={h0}/part_{seq:05d}.parquet")
        upload(spp, f"{B}/species/h0={h0}/part_{seq:05d}.parquet")
        upload(local, part)  # last: the part's presence says the bucket is complete
        for f in (local, tax, spp):
            os.remove(f)
        log(f"bucket {bucket} (h0={h0} part {seq}): {n} rows in {time.time() - t:.0f}s")


# ---------------------------------------------------------------- append
def append():
    import pyarrow as pa
    import pyarrow.parquet as pq
    con = connect()
    h0s = [r[0] for r in con.execute(f"SELECT DISTINCT h0 FROM '{B}/plan/buckets.parquet' ORDER BY h0").fetchall()]
    if INDEX >= len(h0s):
        log(f"index {INDEX} beyond {len(h0s)} h0 partitions; nothing to do")
        return
    h0 = h0s[INDEX]
    seqs = [r[0] for r in con.execute(f"SELECT seq FROM '{B}/plan/buckets.parquet' WHERE h0 = {h0} ORDER BY seq").fetchall()]
    parts = [f"{B}/sorted/h0={h0}/part_{s:05d}.parquet" for s in seqs]
    missing = [p for p in parts if not exists(p)]
    if missing:
        sys.exit(f"h0={h0}: {len(missing)} of {len(parts)} sorted parts missing, e.g. {missing[0]}")
    fs = s3fs()
    out = f"{BUCKET}/{RELEASE}/hex/h0={h0}/data_0.parquet"
    t, rows, expected, writer, schema = time.time(), 0, 0, None, None
    with fs.open_output_stream(out) as sink:
        for p in parts:
            pf = pq.ParquetFile(fs.open_input_file(p.removeprefix("s3://")))
            expected += pf.metadata.num_rows
            for i in range(pf.num_row_groups):
                tb = pf.read_row_group(i)
                if writer is None:
                    # Parts may record different nullability; write all of them under one nullable schema.
                    schema = pa.schema([f.with_nullable(True) for f in tb.schema], metadata=tb.schema.metadata)
                    writer = pq.ParquetWriter(sink, schema, compression="zstd")
                writer.write_table(tb.cast(schema), row_group_size=1_000_000)
                rows += tb.num_rows
        writer.close()
    assert rows == expected, f"h0={h0}: wrote {rows} rows, parts hold {expected}"
    log(f"h0={h0}: {len(parts)} parts, {rows} rows in {time.time() - t:.0f}s")
    con.execute(f"""COPY (SELECT {TAXONOMY_COLS}, SUM(n)::BIGINT AS n, {h0}::UBIGINT AS h0
        FROM read_parquet('{B}/taxonomy/h0={h0}/*.parquet') GROUP BY ALL)
        TO '{BASE}/taxonomy/h0={h0}/data_0.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
    terminate(f"h0={h0} parts={len(parts)} rows={rows}")


# ---------------------------------------------------------------- finish
def purge_build():
    """Remove _build/ after a clean build. Best effort: a leftover scratch prefix is reported, not fatal."""
    r = subprocess.run(["rclone", "purge", f"nrp:{BUCKET}/{RELEASE}/_build"], capture_output=True, text=True)
    left = subprocess.run(["rclone", "lsf", "-R", "--files-only", f"nrp:{BUCKET}/{RELEASE}/_build"],
                          capture_output=True, text=True).stdout.split()
    log(f"purge _build: exit {r.returncode}, {len(left)} files left {r.stderr.strip()[:300]}")


def finish():
    import urllib.request
    status_url = f"{BASE}/build-status.json"
    if exists(status_url):
        # A retry after the checks already passed (e.g. preempted while purging): finish the cleanup only.
        with s3fs().open_input_stream(status_url.removeprefix("s3://")) as f:
            status = json.load(f)
        if status.get("state") == "validated":
            log("build already validated; finishing cleanup")
            purge_build()
            terminate(f"state=validated rows={status['checks']['rows_published']} species={status['checks']['species']}")
            return
    con = connect()
    checks, fail = {}, []
    units = con.execute(f"SELECT COUNT(*), SUM(files), SUM(rows_in), SUM(rows_out) FROM read_parquet('{B}/units/*.parquet')").fetchone()
    planned = con.execute(f"SELECT COUNT(DISTINCT h0), COUNT(*), SUM(rows) FROM '{B}/plan/buckets.parquet'").fetchone()
    checks.update(units=units[0], source_files=units[1], rows_in=units[2], rows_valid_coords=units[3],
                  h0_partitions_planned=planned[0], buckets=planned[1])
    if units[1] != len(source_files()):
        fail.append(f"indexed {units[1]} source files, snapshot has {len(source_files())}")

    files = globbed(con, f"{BASE}/hex/h0=*/*.parquet")
    checks["hex_files"] = len(files)
    if len(files) != planned[0] or any(not f.endswith("/data_0.parquet") for f in files):
        fail.append(f"{len(files)} hex files for {planned[0]} partitions (want exactly one data_0.parquet each)")
    published = con.execute(f"SELECT SUM(num_rows) FROM parquet_file_metadata('{BASE}/hex/h0=*/data_0.parquet')").fetchone()[0]
    checks["rows_published"] = published
    checks["duplicates_removed"] = units[3] - published
    if published > units[3] or units[3] - published > 0.01 * units[3]:
        fail.append(f"{published} rows published from {units[3]} indexed: dedup removed more than 1% or added rows")
    tax = len(globbed(con, f"{BASE}/taxonomy/h0=*/data_0.parquet"))
    checks["taxonomy_files"] = tax
    if tax != planned[0]:
        fail.append(f"{tax} taxonomy files for {planned[0]} partitions")

    idx = f"{BASE}/species-h0-index.parquet"
    con.execute(f"""COPY (SELECT DISTINCT specieskey, species,
            regexp_extract(filename, 'h0=([0-9]+)', 1)::BIGINT AS h0
        FROM read_parquet('{B}/species/h0=*/*.parquet', filename = true) ORDER BY specieskey)
        TO '{idx}' (FORMAT parquet, COMPRESSION zstd)""")
    n_idx, n_spp = con.execute(f"SELECT COUNT(*), COUNT(DISTINCT specieskey) FROM '{idx}'").fetchone()
    checks.update(species_index_rows=n_idx, species=n_spp)

    # Keys shared with the published release: the 2026-09 switch to Catalogue of Life ids left
    # none, and queries on old keys then return nothing without an error (#1266).
    with urllib.request.urlopen(LIVE_COLLECTION) as r:
        live = json.load(r)
    old = live["assets"]["gbif-species-h0-index"]["href"].replace("https://s3-west.nrp-nautilus.io/", "s3://")
    new_in_old, old_in_new = con.execute(f"""
        WITH n AS (SELECT DISTINCT specieskey FROM '{idx}'), o AS (SELECT DISTINCT specieskey FROM '{old}')
        SELECT (SELECT COUNT(*) FROM n SEMI JOIN o USING (specieskey)) / (SELECT COUNT(*) FROM n),
               (SELECT COUNT(*) FROM o SEMI JOIN n USING (specieskey)) / (SELECT COUNT(*) FROM o)""").fetchone()
    checks.update(compared_with=live.get("version"), species_new_in_published=round(new_in_old, 4),
                  species_published_in_new=round(old_in_new, 4))
    if min(new_in_old, old_in_new) < MIN_SPECIES_OVERLAP:
        fail.append(f"specieskey overlap with published {live.get('version')} below {MIN_SPECIES_OVERLAP}: "
                    f"{new_in_old:.3f} of new keys, {old_in_new:.3f} of published keys")

    status = {"release": RELEASE, "snapshot": SNAPSHOT, "state": "failed" if fail else "validated",
              "ready_to_publish": not fail, "failures": fail, "checks": checks,
              "finished": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    local = f"{SCRATCH}/build-status.json"
    with open(local, "w") as f:
        json.dump(status, f, indent=2, default=int)
    upload(local, status_url)
    log(json.dumps(status, indent=2, default=int))
    if fail:
        terminate("state=failed")
        sys.exit(1)
    # Scratch goes only after a clean build; a failed one stays for diagnosis.
    purge_build()
    terminate(f"state=validated rows={published} species={n_spp}")


if __name__ == "__main__":
    {"index": index, "plan": plan, "sort": sort, "append": append, "finish": finish}[MODE]()
