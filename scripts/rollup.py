#!/usr/bin/env python3
"""Roll a native hex layer up to a coarser H3 resolution, one source partition per index.

Usage: rollup.py <specs.json> <name>, with JOB_COMPLETION_INDEX picking one source h0
partition and N_PARTS the partition count the job was sized for (checked, so a rebuild that
changes the partitions fails loudly instead of skipping some). Each index writes only its own
output file, so a preempted or retried index is safe. Generalised from the #1128 batch
(catalog/rollups/k8s/rollups-1128/rollup.py); docs/rollups.md says when a rollup pays.

Two forms, chosen by the spec's "form":

coverage: one row per (parent cell, group) with
  n_<native>     distinct native cells the group touches,
  covered_km2    area of the union of the group's records: per native cell the combined
                 cover fraction ("combine" over "frac", e.g. MAX or LEAST(SUM(f), 1); the
                 whole cell when the hex has no fraction) x the cell's area,
  covered_share  covered_km2 / the summed area of the parent cell's native children.
  Unions do not add across overlapping groups, so each union is a group of its own.
  Spec keys:
    src      glob of the source partitions, e.g. s3://b/d/hex/h0=*/data_0.parquet
    out      output prefix; writes <out>/h0=<h0>/data_0.parquet
    native, parent   column names of the resolutions, e.g. "h8", "h6"
    frac     fraction column or null; combine  SQL over f, default MAX(f)
    cols     source columns the groups read
    where    filter applied to every group, default TRUE
    each     [label column, source column]: one group per non-null value, or null
    groups   [[{label column: value}, SQL filter], ...]: named groups, e.g. an All union

sum: one row per (parent cell, labels) with the sum of "value" over native cells (NaN
  skipped) and n_<native>, the native cells summed. Sums add across disjoint groups.
  Spec keys: sources [[{label: value}, hex prefix], ...], file (default data_0.parquet),
    value, native, parent, out.
"""
import json
import os
import re
import sys

import duckdb

SPECS, NAME = sys.argv[1], sys.argv[2]
S = json.load(open(SPECS))[NAME]
I = int(os.environ["JOB_COMPLETION_INDEX"])
N_PARTS = int(os.environ["N_PARTS"])

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs; INSTALL h3 FROM community; LOAD h3;")
con.execute("SET http_retries=10; SET http_retry_wait_ms=3000; SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='/tmp/spill'; SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '6GB')}'")
con.execute("CREATE SECRET s3 (TYPE S3, KEY_ID '{}', SECRET '{}', ENDPOINT '{}', URL_STYLE 'path', USE_SSL false)".format(
    os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"], "rook-ceph-rgw-nautiluss3.rook"))


def files(pattern):
    return sorted(r[0] for r in con.execute(f"SELECT file FROM glob('{pattern}')").fetchall())


def h0_of(path):
    return int(re.search(r"h0=(-?\d+)", path).group(1))


def res(col):
    return int(col[1:])


def area(cell):
    return f"h3_cell_area({cell}, 'km^2')"


def check_parts(n):
    assert n == N_PARTS, f"source has {n} partitions; the job was sized for {N_PARTS}"


def write(sql, out):
    con.execute(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)")
    n = con.execute(f"SELECT count(*) FROM read_parquet('{out}')").fetchone()[0]
    print(f"wrote {n:,} rows to {out}", flush=True)


def with_share(table, par, nat):
    """Add covered_share = covered_km2 / the summed area of the parent's native children.
    The children's areas add to the parent's only to a few parts per million at high
    latitude, so dividing by the parent's own area lets a fully covered cell exceed 1."""
    con.execute(f"""CREATE TEMP TABLE ca AS
        SELECT p, SUM({area('k')}) AS ca
        FROM (SELECT p, unnest(h3_cell_to_children(p, {res(nat)})) AS k
              FROM (SELECT DISTINCT {par} AS p FROM {table}))
        GROUP BY p""")
    cols = [r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()]
    sel = ", ".join(f"t.{c}" if c != "h0" else "t.covered_km2 / ca.ca AS covered_share, t.h0" for c in cols)
    con.execute(f"CREATE TEMP TABLE {table}_s AS SELECT {sel} FROM {table} t JOIN ca ON ca.p = t.{par}")
    return f"{table}_s"


def coverage(s):
    srcs = files(s["src"])
    check_parts(len(srcs))
    src = srcs[I]
    h0 = h0_of(src)
    nat, par = s["native"], s["parent"]
    fexpr = s.get("frac") or "1.0"
    combine = s.get("combine") or "MAX(f)"
    extra = "".join(f", {c}" for c in s.get("cols", []))
    con.execute(f"""CREATE TEMP TABLE base AS
        SELECT {nat} AS c, h3_cell_to_parent({nat}, {res(par)})::UBIGINT AS p, {fexpr}::DOUBLE AS f{extra}
        FROM read_parquet('{src}') WHERE {s.get('where', 'TRUE')}""")
    if con.execute("SELECT count(*) FROM base").fetchone()[0] == 0:
        print(f"{src} has no matching rows; nothing to write", flush=True)
        return
    each, groups = s.get("each"), [tuple(g) for g in s.get("groups", [])]
    label_cols = list(dict.fromkeys([k for labels, _ in groups for k in labels] + ([each[0]] if each else [])))
    parts = []

    def one(labels, where, each_col=None):
        lab = ", ".join(f"'{labels[k]}'::VARCHAR AS \"{k}\"" if k in labels else f"e::VARCHAR AS \"{k}\""
                        for k in label_cols)
        lab = (lab + ", ") if lab else ""
        e_sel = f", {each_col} AS e" if each_col else ""
        e_grp = ", e" if each_col else ""
        parts.append(f"""
            SELECT p AS {par}, {lab}COUNT(*)::INTEGER AS n_{nat},
                   SUM(fc * {area('c')}) AS covered_km2, {h0}::BIGINT AS h0
            FROM (SELECT c, p{e_grp}, {combine} AS fc
                  FROM (SELECT c, p, f{e_sel} FROM base WHERE {where}) GROUP BY c, p{e_grp})
            GROUP BY p{e_grp}""")

    if each:
        one({}, f"{each[1]} IS NOT NULL", each[1])
    for labels, where in groups:
        one(labels, where)
    order = ", ".join([f'"{k}"' for k in label_cols] + [par])
    con.execute("CREATE TEMP TABLE r0 AS " + " UNION ALL ".join(parts))
    con.execute(f"CREATE TEMP VIEW r AS SELECT * FROM {with_share('r0', par, nat)}")
    bad = con.execute("SELECT count(*) FROM r WHERE NOT (covered_share > 0 AND covered_share <= 1 + 1e-9)").fetchone()[0]
    assert bad == 0, f"{bad} rows with covered_share outside (0, 1]"
    whole = [labels for labels, w in groups if w == "TRUE"]
    if whole:  # a group over the whole layer must hold every native cell exactly once
        w = " AND ".join(f"\"{k}\" = '{v}'" for k, v in whole[0].items()) or "TRUE"
        got = con.execute(f"SELECT COALESCE(SUM(n_{nat}), 0) FROM r WHERE {w}").fetchone()[0]
        want = con.execute("SELECT count(DISTINCT c) FROM base").fetchone()[0]
        assert got == want, (got, want)
        print(f"check: whole-layer group has {got:,} native cells, as the source", flush=True)
    write(f"SELECT * FROM r ORDER BY {order}", f"{s['out']}/h0={h0}/data_0.parquet")


def sums(s):
    fname = s.get("file", "data_0.parquet")
    sources = [tuple(x) for x in s["sources"]]
    have = {p: {h0_of(f) for f in files(f"{p}/h0=*/{fname}")} for _, p in sources}
    all_h0 = sorted(set().union(*have.values()))
    check_parts(len(all_h0))
    h0 = all_h0[I]
    v, nat, par = s["value"], s["native"], s["parent"]
    parts, checks = [], []
    for labels, prefix in sources:
        if h0 not in have[prefix]:  # glob() of a literal path returns it even when absent
            continue
        src = f"{prefix}/h0={h0}/{fname}"
        lab = "".join(f", {val!r} AS {k}" if isinstance(val, str) else f", {val} AS {k}" for k, val in labels.items())
        parts.append(f"""SELECT h3_cell_to_parent({nat}, {res(par)})::UBIGINT AS {par}{lab},
                SUM({v}) AS {v}, COUNT(*)::INTEGER AS n_{nat}
            FROM read_parquet('{src}') WHERE NOT isnan({v}) GROUP BY ALL""")
        checks.append(f"SELECT SUM({v}) FROM read_parquet('{src}') WHERE NOT isnan({v})")
    con.execute("CREATE TEMP TABLE r AS " + " UNION ALL ".join(parts))
    a = con.execute(f"SELECT SUM({v}) FROM r").fetchone()[0] or 0
    b = sum(con.execute(q).fetchone()[0] or 0 for q in checks)
    assert abs(a - b) <= 1e-9 * max(1, abs(b)), (a, b)
    print(f"check: rollup sum {a:,.1f} equals source sum over {len(parts)} layers", flush=True)
    keys = ", ".join(list(sources[0][0].keys()) + [par])
    write(f"SELECT *, {h0}::BIGINT AS h0 FROM r ORDER BY {keys}", f"{s['out']}/h0={h0}/data_0.parquet")


{"coverage": coverage, "sum": sums}[S["form"]](S)
print("done", flush=True)
