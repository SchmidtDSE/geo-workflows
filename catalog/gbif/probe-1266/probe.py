#!/usr/bin/env python3
"""Resource probes for a short-pod GBIF build (#1266, #695).

    PROBES='[{...}, ...]' probe.py          # runs PROBES[JOB_COMPLETION_INDEX]

Every probe writes only to the pod's local disk (/scratch), never to S3, so nothing needs
cleaning up. Each prints one line `RESULT {json}` with wall time, peak memory (cgroup), peak
local disk, row counts and the probe's own parameters. Modes:

- stage1:  H3-index `files` source files of a GBIF snapshot (from file `offset`) and write them
           h0-partitioned, as process_gbif_h3.py does, to local disk.
- single:  dedup by gbifid and sort by h1..h5 one published h0 partition in ONE query, as
           consolidate_h0_partitions.py does, under DuckDB's memory_limit with a local spill dir.
- stage1s: stage1, then each h0 file sorted by (h1, h2) in small row groups; reports the sort's
           cost and, for the densest h0, how much of it each split bucket reads after pruning.
- pass1:   split's first pass alone: plan, then write the partition into local bucket files.
- bucket:  dedup and sort one bucket (`bucket`: its number) alone, reading only its rows.
- split:   the same result in bounded steps (#695): one streaming pass writes the partition into
           local bucket files, each bucket a contiguous run of (h1, h2) pairs under a row budget;
           each bucket is deduplicated and sorted on its own; the sorted buckets are appended in
           key order into one file with 1M-row row groups.

The published 2026-09 partitions are a stand-in for stage-1 chunks of a dense h0: they hold the
same rows, already deduplicated and sorted. The split never filters by group on the input, so
the input's order does not flatter it.
"""
import json
import os
import shutil
import sys
import threading
import time

import duckdb

SCRATCH = os.environ.get("SCRATCH", "/scratch")
IDX = int(os.environ.get("JOB_COMPLETION_INDEX", "0"))
P = json.loads(os.environ["PROBES"])[IDX]
THREADS = int(P.get("threads", 4))
MEM = P.get("memory_limit", "12GB")


def cgroup_peak():
    for f in ("/sys/fs/cgroup/memory.peak", "/sys/fs/cgroup/memory/memory.max_usage_in_bytes"):
        try:
            return int(open(f).read())
        except OSError:
            pass
    return None


class Sampler(threading.Thread):
    """Peak of memory.current and of the scratch dir size, sampled every 2 s."""

    def __init__(self):
        super().__init__(daemon=True)
        self.mem = self.anon = self.disk = 0
        self.stop = False

    def run(self):
        while not self.stop:
            try:
                self.mem = max(self.mem, int(open("/sys/fs/cgroup/memory.current").read()))
                st = dict(l.split() for l in open("/sys/fs/cgroup/memory.stat"))
                self.anon = max(self.anon, int(st.get("anon", 0)))
            except (OSError, ValueError):
                pass
            n = 0
            for root, _, files in os.walk(SCRATCH):
                for f in files:
                    try:
                        n += os.path.getsize(os.path.join(root, f))
                    except OSError:
                        pass
            self.disk = max(self.disk, n)
            if time.time() - getattr(self, "last", 0) > 60:
                self.last = time.time()
                print(f"PROGRESS anon={self.anon / 2**30:.1f}GiB disk={n / 2**30:.1f}GiB", flush=True)
            time.sleep(2)


def connect(tmp=None):
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs")
    con.execute(f"SET threads={THREADS}; SET memory_limit='{MEM}'")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET http_retries=10; SET http_retry_wait_ms=3000")
    if tmp:
        os.makedirs(tmp, exist_ok=True)
        con.execute(f"SET temp_directory='{tmp}'")
    con.execute("""CREATE SECRET nrp (TYPE S3, KEY_ID '', SECRET '', REGION 'us-east-1',
        ENDPOINT 'rook-ceph-rgw-nautiluss3.rook', USE_SSL false, URL_STYLE 'path',
        SCOPE 's3://public-gbif')""")
    con.execute("""CREATE SECRET gbif (TYPE S3, KEY_ID '', SECRET '', REGION 'us-east-1',
        SCOPE 's3://gbif-open-data-us-east-1')""")
    return con


def stage1(out):
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))
    prefix = f"occurrence/{P['snapshot']}/occurrence.parquet/"
    files = sorted(f"s3://gbif-open-data-us-east-1/{o['Key']}"
                   for pg in s3.get_paginator("list_objects_v2").paginate(
                       Bucket="gbif-open-data-us-east-1", Prefix=prefix)
                   for o in pg.get("Contents", []) if not o["Key"].endswith("/"))
    chunk = files[P["offset"]:P["offset"] + P["files"]]
    con = connect(f"{SCRATCH}/tmp")
    con.execute("INSTALL h3 FROM community; LOAD h3")
    cols = ",\n".join(f"h3_cell_to_parent(h3_latlng_to_cell(decimallatitude, decimallongitude, 10), {r}) AS h{r}"
                      for r in range(10))
    con.execute(f"""COPY (SELECT *, {cols},
            h3_latlng_to_cell(decimallatitude, decimallongitude, 10) AS h10
        FROM read_parquet({chunk})
        WHERE decimallatitude BETWEEN -90 AND 90 AND decimallongitude BETWEEN -180 AND 180)
        TO '{out}' (FORMAT parquet, PARTITION_BY (h0), COMPRESSION zstd)""")
    rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out}/*/*.parquet')").fetchone()[0]
    return {"source_files": len(files), "files_read": len(chunk), "rows_out": rows}


def src(h0):
    return f"s3://public-gbif/2026-09/hex/h0={h0}/data_0.parquet"


def single(out):
    con = connect(f"{SCRATCH}/tmp")
    con.execute(f"""COPY (SELECT * FROM read_parquet('{src(P['h0'])}')
        QUALIFY row_number() OVER (PARTITION BY gbifid) = 1 ORDER BY h1, h2, h3, h4, h5)
        TO '{out}/data_0.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
    n, d = con.execute(f"SELECT COUNT(*), COUNT(DISTINCT gbifid) FROM read_parquet('{out}/data_0.parquet')").fetchone()
    return {"rows_out": n, "distinct_gbifid": d}


def plan(con, budget):
    """Contiguous runs of (h1, h2) pairs, each run under `budget` rows: (h1, h2, bucket) rows."""
    pairs = con.execute(f"""SELECT h1, h2, COUNT(*) FROM read_parquet('{src(P['h0'])}')
        GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
    buckets, b, n = [], 0, 0
    for h1, h2, c in pairs:
        if n and n + c > budget:
            b, n = b + 1, 0
        buckets.append((h1, h2, b))
        n += c
    con.execute("CREATE TABLE bmap (h1 UBIGINT, h2 UBIGINT, b INTEGER)")
    con.executemany("INSERT INTO bmap VALUES (?, ?, ?)", buckets)
    print(f"STEP plan done: {len(pairs)} pairs in {b + 1} buckets", flush=True)
    return len(pairs), b


def bucket(out):
    """Dedup and sort one bucket only, as its own pod would in the build."""
    con = connect(f"{SCRATCH}/tmp")
    npairs, b = plan(con, int(P.get("bucket_rows", 50_000_000)))
    k = P["bucket"]
    con.execute(f"""COPY (SELECT s.* FROM read_parquet('{src(P['h0'])}') s
        SEMI JOIN (SELECT h1, h2 FROM bmap WHERE b = {k}) m USING (h1, h2)
        QUALIFY row_number() OVER (PARTITION BY gbifid) = 1 ORDER BY h1, h2, h3, h4, h5)
        TO '{out}/bucket.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
    n, d = con.execute(f"SELECT COUNT(*), COUNT(DISTINCT gbifid) FROM read_parquet('{out}/bucket.parquet')").fetchone()
    return {"buckets": b + 1, "pairs": npairs, "rows_out": n, "dedup_ok": n == d}


def pass1(out):
    """Plan and write the partition into bucket files, nothing more."""
    con = connect(f"{SCRATCH}/tmp")
    t = time.time()
    npairs, b = plan(con, int(P.get("bucket_rows", 50_000_000)))
    t_plan = time.time() - t
    con.execute(f"""COPY (SELECT s.*, m.b AS _b FROM read_parquet('{src(P['h0'])}') s
        JOIN bmap m USING (h1, h2)) TO '{out}/buckets'
        (FORMAT parquet, PARTITION_BY (_b), COMPRESSION zstd,
         ROW_GROUP_SIZE {int(P.get("row_group_size", 122880))})""")
    rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out}/buckets/*/*.parquet')").fetchone()[0]
    return {"buckets": b + 1, "pairs": npairs, "rows_out": rows, "s_plan": round(t_plan)}


def split(out):
    import pyarrow.parquet as pq
    con = connect(f"{SCRATCH}/tmp")
    t = time.time()
    npairs, b = plan(con, int(P.get("bucket_rows", 50_000_000)))
    t_plan = time.time() - t
    # Pass 1: stream the partition into bucket files, no sort.
    con.execute(f"""COPY (SELECT s.*, m.b AS _b FROM read_parquet('{src(P['h0'])}') s
        JOIN bmap m USING (h1, h2)) TO '{SCRATCH}/buckets'
        (FORMAT parquet, PARTITION_BY (_b), COMPRESSION zstd)""")
    t_pass1 = time.time() - t - t_plan
    print(f"STEP pass1 done in {t_pass1:.0f}s", flush=True)
    # Pass 2: sort each bucket, append in key order into one file.
    # Each bucket file records its own nullability; append all of them under one nullable schema.
    writer, schema, rows, biggest = None, None, 0, 0
    for k in range(b + 1):
        d = f"{SCRATCH}/buckets/_b={k}"
        if not os.path.isdir(d):
            continue
        f = f"{SCRATCH}/sorted_{k}.parquet"
        con.execute(f"""COPY (SELECT * EXCLUDE (_b) FROM read_parquet('{d}/*.parquet')
            QUALIFY row_number() OVER (PARTITION BY gbifid) = 1 ORDER BY h1, h2, h3, h4, h5)
            TO '{f}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
        shutil.rmtree(d)
        pf = pq.ParquetFile(f)
        biggest = max(biggest, pf.metadata.num_rows)
        for i in range(pf.num_row_groups):
            tb = pf.read_row_group(i)
            if writer is None:
                import pyarrow as pa
                schema = pa.schema([fld.with_nullable(True) for fld in tb.schema])
                writer = pq.ParquetWriter(f"{out}/data_0.parquet", schema, compression="zstd")
            tb = tb.cast(schema)
            writer.write_table(tb, row_group_size=1_000_000)
            rows += tb.num_rows
        os.remove(f)
        print(f"STEP bucket {k} sorted and appended ({pf.metadata.num_rows} rows)", flush=True)
    writer.close()
    ok = con.execute(f"""SELECT COUNT(*) = COUNT(DISTINCT gbifid) FROM read_parquet('{out}/data_0.parquet')""").fetchone()[0]
    return {"buckets": b + 1, "pairs": npairs, "biggest_bucket_rows": biggest, "rows_out": rows,
            "dedup_ok": ok, "s_plan": round(t_plan), "s_pass1": round(t_pass1)}


def stage1s(out):
    """Stage 1 as today, then sort each h0 file by (h1, h2) with small row groups.

    Reports the time the sort adds, and for the densest h0 the share of its bytes that each
    bucket of the split would read, judged as DuckDB prunes: by each row group's h1 min/max.
    """
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))
    prefix = f"occurrence/{P['snapshot']}/occurrence.parquet/"
    files = sorted(f"s3://gbif-open-data-us-east-1/{o['Key']}"
                   for pg in s3.get_paginator("list_objects_v2").paginate(
                       Bucket="gbif-open-data-us-east-1", Prefix=prefix)
                   for o in pg.get("Contents", []) if not o["Key"].endswith("/"))
    chunk = files[P["offset"]:P["offset"] + P["files"]]
    con = connect(f"{SCRATCH}/tmp")
    con.execute("INSTALL h3 FROM community; LOAD h3")
    cols = ",\n".join(f"h3_cell_to_parent(h3_latlng_to_cell(decimallatitude, decimallongitude, 10), {r}) AS h{r}"
                      for r in range(10))
    t = time.time()
    con.execute(f"""COPY (SELECT *, {cols},
            h3_latlng_to_cell(decimallatitude, decimallongitude, 10) AS h10
        FROM read_parquet({chunk})
        WHERE decimallatitude BETWEEN -90 AND 90 AND decimallongitude BETWEEN -180 AND 180)
        TO '{SCRATCH}/raw' (FORMAT parquet, PARTITION_BY (h0), COMPRESSION zstd)""")
    t_index = time.time() - t
    rgs = [int(x) for x in P.get("row_group_sizes", [20000])]
    dense = str(P["h0"])
    t = time.time()
    for d in sorted(os.listdir(f"{SCRATCH}/raw")):
        h0 = d.split("=", 1)[1]
        for r in (rgs if h0 == dense else rgs[:1]):
            os.makedirs(f"{out}/r{r}/{d}", exist_ok=True)
            con.execute(f"""COPY (SELECT * FROM read_parquet('{SCRATCH}/raw/{d}/*.parquet') ORDER BY h1, h2)
                TO '{out}/r{r}/{d}/part.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {r})""")
    t_sort = time.time() - t
    print(f"STEP index {t_index:.0f}s, sort {t_sort:.0f}s", flush=True)
    rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{SCRATCH}/raw/*/*.parquet')").fetchone()[0]
    # Bucket boundaries of the dense h0, from the published partition.
    npairs, b = plan(con, int(P.get("bucket_rows", 50_000_000)))
    bounds = con.execute("SELECT b, MIN(h1), MAX(h1) FROM bmap GROUP BY b ORDER BY b").fetchall()
    amp = {}
    for r in rgs:
        f = f"{out}/r{r}/h0={dense}/part.parquet"
        if not os.path.exists(f):
            continue
        meta = con.execute(f"""SELECT row_group_id, MAX(row_group_num_rows) n,
                SUM(total_compressed_size) bytes,
                MAX(CASE WHEN path_in_schema = 'h1' THEN stats_min_value END)::UBIGINT lo,
                MAX(CASE WHEN path_in_schema = 'h1' THEN stats_max_value END)::UBIGINT hi
            FROM parquet_metadata('{f}') GROUP BY 1""").fetchall()
        total = sum(m[2] for m in meta)
        read = [sum(m[2] for m in meta if m[3] <= hi and m[4] >= lo) / total for _, lo, hi in bounds]
        amp[r] = {"row_groups": len(meta), "rows": sum(m[1] for m in meta), "mb": round(total / 1e6, 1),
                  "sum_share_read": round(sum(read), 2), "max_share_read": round(max(read), 2)}
    return {"source_files": len(files), "files_read": len(chunk), "rows_out": rows,
            "h0_files": len(os.listdir(f"{SCRATCH}/raw")), "s_index": round(t_index),
            "s_sort": round(t_sort), "buckets": b + 1, "dense_h0": amp}


def main():
    out = f"{SCRATCH}/out"
    os.makedirs(out, exist_ok=True)
    s = Sampler()
    s.start()
    t = time.time()
    res, err = {}, None
    try:
        res = {"stage1": stage1, "single": single, "split": split, "pass1": pass1, "bucket": bucket, "stage1s": stage1s}[P["mode"]](out)
    except Exception as e:  # noqa: BLE001 — a probe that fails is a result too
        err = f"{type(e).__name__}: {e}"[:500]
    s.stop = True
    s.join(5)
    out_bytes = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(out) for f in fs)
    print("RESULT " + json.dumps({**P, **res, "error": err, "seconds": round(time.time() - t),
          "peak_mem_gib": round((cgroup_peak() or s.mem) / 2**30, 2),
          "sampled_mem_gib": round(s.mem / 2**30, 2), "peak_anon_gib": round(s.anon / 2**30, 2), "peak_disk_gib": round(s.disk / 2**30, 2),
          "out_gib": round(out_bytes / 2**30, 2)}), flush=True)
    return 1 if err else 0


if __name__ == "__main__":
    sys.exit(main())
