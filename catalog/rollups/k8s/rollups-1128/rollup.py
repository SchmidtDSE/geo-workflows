"""Coarse rollups of fine hex layers for glen's ranking pages (#1128).

Usage: rollup.py <name>, with JOB_COMPLETION_INDEX picking one source partition.
Each index writes only its own output file, so a preempted or retried index is safe.

Coverage rollups: one row per (parent cell, group) with
  n_<native>   distinct native cells touched (n/49 for h10 to h8 is the presence share),
  covered_km2  area of the union of matching records: per native cell the combined
               cover fraction (NWI LEAST(SUM), WDPA MAX, else the whole cell) x cell area,
  covered_share  covered_km2 / the summed area of the parent cell's native children.
A union does not add across groups, so combined groups are precomputed as their own rows.

Sum rollups: one row per parent cell (and pool/year or vessel type) with the sum over
native cells (NaN skipped) and n_<native>, the native cells summed.
"""
import os
import re
import sys

import duckdb

NAME = sys.argv[1]
I = int(os.environ["JOB_COMPLETION_INDEX"])

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs; INSTALL h3 FROM community; LOAD h3;")
con.execute("SET http_retries=10; SET http_retry_wait_ms=3000; SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='/tmp/spill'; SET memory_limit='{os.environ.get('DUCKDB_MEMORY', '12GB')}'")
con.execute("CREATE SECRET s3 (TYPE S3, KEY_ID '{}', SECRET '{}', ENDPOINT '{}', URL_STYLE 'path', USE_SSL false)".format(
    os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"], "rook-ceph-rgw-nautiluss3.rook"))


def files(pattern):
    return sorted(r[0] for r in con.execute(f"SELECT file FROM glob('{pattern}')").fetchall())


def h0_of(path):
    return int(re.search(r"h0=(-?\d+)", path).group(1))


def area(cell):
    return f"h3_cell_area({cell}, 'km^2')"


def write(sql, out):
    con.execute(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)")
    n = con.execute(f"SELECT count(*) FROM read_parquet('{out}')").fetchone()[0]
    print(f"wrote {n:,} rows to {out}", flush=True)


def with_share(table, par, nat):
    """Add covered_share = covered_km2 / the summed area of the parent's native children.
    The children's areas add to the parent's only to a few parts per million at high
    latitude, so dividing by the parent's own area lets a fully covered cell exceed 1."""
    res = int(nat[1:])
    con.execute(f"""CREATE TEMP TABLE ca AS
        SELECT p, SUM({area('k')}) AS ca
        FROM (SELECT p, unnest(h3_cell_to_children(p, {res})) AS k FROM (SELECT DISTINCT {par} AS p FROM {table}))
        GROUP BY p""")
    cols = [r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()]
    sel = ", ".join(f"t.{c}" if c != "h0" else f"t.covered_km2 / ca.ca AS covered_share, t.h0" for c in cols)
    con.execute(f"CREATE TEMP TABLE {table}_s AS SELECT {sel} FROM {table} t JOIN ca ON ca.p = t.{par}")
    con.execute(f"DROP TABLE ca")
    return f"{table}_s"


def empty(src):
    n = con.execute(f"SELECT count(*) FROM read_parquet('{src}')").fetchone()[0]
    if n == 0:
        print(f"{src} has no rows; nothing to write", flush=True)
    return n == 0


VEGETATED = "('Freshwater Emergent Wetland', 'Freshwater Forested/Shrub Wetland', 'Estuarine and Marine Wetland')"
WDPA_GROUPS = [
    ({"protection": p, "realm_group": r}, f"({pw}) AND ({rw})")
    for p, pw in [("any", "TRUE"),
                  ("strong", "IUCN_CAT IN ('Ia', 'Ib', 'II', 'III', 'IV') OR trim(NO_TAKE) = 'All'"),
                  ("no-take", "trim(NO_TAKE) = 'All'")]
    for r, rw in [("all", "TRUE"), ("marine", "REALM IN ('Marine', 'Coastal')")]
]

# Coverage specs. each: a column whose every value is a group; groups: (labels, where).
COVER = {
    "flood": dict(src="s3://public-hazard/flood-hazard/hex", out="s3://public-hazard/flood-hazard/rollup-h8",
                  native="h10", parent="h8", pexpr="h8", frac=None, combine=None,
                  cols=["FLD_ZONE", "SFHA_TF"], where="TRUE",
                  each=("zone_group", "FLD_ZONE"),
                  groups=[({"zone_group": "SFHA"}, "SFHA_TF = 'T'"), ({"zone_group": "All"}, "TRUE")]),
    "nwi": dict(src="s3://public-wetlands/nwi-v2/hex", out="s3://public-wetlands/nwi-v2/rollup-h8",
                native="h10", parent="h8", pexpr="h8", frac="cover_frac", combine="LEAST(SUM(f), 1)",
                cols=["WETLAND_TYPE"], where="TRUE",
                each=("wetland_group", "WETLAND_TYPE"),
                groups=[({"wetland_group": "Vegetated"}, f"WETLAND_TYPE IN {VEGETATED}"),
                        ({"wetland_group": "All"}, "TRUE")]),
    "landmark": dict(src="s3://public-indigenous/landmark/iplc-poly/hex",
                     out="s3://public-indigenous/landmark/iplc-poly/rollup-h8",
                     native="h10", parent="h8", pexpr="h8", frac=None, combine=None,
                     cols=[], where="TRUE", each=None, groups=[({}, "TRUE")]),
    "wdpa-h8": dict(src="s3://public-wdpa/wdpa/hex", out="s3://public-wdpa/wdpa/rollup-h8",
                    native="h9", parent="h8", pexpr="h8", frac="cover_frac", combine="MAX(f)",
                    cols=["IUCN_CAT", "NO_TAKE", "REALM"], where="STATUS <> 'Proposed'",
                    each=None, groups=WDPA_GROUPS),
    "wdpa-h6": dict(src="s3://public-wdpa/wdpa/hex", out="s3://public-wdpa/wdpa/rollup-h6",
                    native="h9", parent="h6", pexpr="h3_cell_to_parent(h9, 6)", frac="cover_frac", combine="MAX(f)",
                    cols=["IUCN_CAT", "NO_TAKE", "REALM"], where="STATUS <> 'Proposed'",
                    each=None, groups=WDPA_GROUPS),
    "ebsa": dict(src="s3://public-high-seas/ebsa-2023/hex", out="s3://public-high-seas/ebsa-2023/rollup-h6",
                 native="h8", parent="h6", pexpr="h6", frac=None, combine=None,
                 cols=["GLOBAL_ID"], where="TRUE", each=("GLOBAL_ID", "GLOBAL_ID"), groups=[]),
}


def coverage(s):
    src = files(f"{s['src']}/h0=*/data_0.parquet")[I]
    h0 = h0_of(src)
    if empty(src):
        return
    nat, par = s["native"], s["parent"]
    fexpr = s["frac"] or "1.0"
    combine = s["combine"] or "MAX(f)"
    extra = "".join(f", {c}" for c in s["cols"])
    con.execute(f"""CREATE TEMP TABLE base AS
        SELECT {nat} AS c, {s['pexpr']}::UBIGINT AS p, {fexpr}::DOUBLE AS f{extra}
        FROM read_parquet('{src}') WHERE {s['where']}""")
    label_cols = list(dict.fromkeys([k for labels, _ in s["groups"] for k in labels] +
                                    ([s["each"][0]] if s["each"] else [])))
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

    if s["each"]:
        one({}, f"{s['each'][1]} IS NOT NULL", s["each"][1])
    for labels, where in s["groups"]:
        one(labels, where)
    order = ", ".join([f'"{k}"' for k in label_cols] + [par])
    con.execute("CREATE TEMP TABLE r0 AS " + " UNION ALL ".join(parts))
    con.execute(f"CREATE TEMP VIEW r AS SELECT * FROM {with_share('r0', par, nat)}")
    bad = con.execute("SELECT count(*) FROM r WHERE NOT (covered_share > 0 AND covered_share <= 1 + 1e-9)").fetchone()[0]
    assert bad == 0, f"{bad} rows with covered_share outside (0, 1]"
    whole = [lab for lab, w in s["groups"] if w in ("TRUE", "(TRUE) AND (TRUE)")]
    if whole:  # the group covering the whole layer must hold every native cell
        labels = whole[0]
        w = " AND ".join(f"\"{k}\" = '{v}'" for k, v in labels.items()) or "TRUE"
        got = con.execute(f"SELECT COALESCE(SUM(n_{nat}), 0) FROM r WHERE {w}").fetchone()[0]
        want = con.execute("SELECT count(DISTINCT c) FROM base").fetchone()[0]
        assert got == want, (got, want)
        print(f"check: whole-layer group has {got:,} native cells, as the source", flush=True)
    write(f"SELECT * FROM r ORDER BY {order}", f"{s['out']}/h0={h0}/data_0.parquet")


def nlcd():
    src = files("s3://public-land-cover/nlcd/hex-fractions/year=*/h0=*/data_0.parquet")[I]
    year = int(re.search(r"year=(\d+)", src).group(1))
    h0 = h0_of(src)
    if empty(src):
        return
    con.execute(f"""CREATE TEMP TABLE r0 AS
        SELECT h8, nlcd, COUNT(*)::INTEGER AS n_h10, SUM(frac * {area('h10')}) AS covered_km2, {h0}::BIGINT AS h0
        FROM read_parquet('{src}') GROUP BY h8, nlcd""")
    con.execute(f"CREATE TEMP VIEW r AS SELECT * FROM {with_share('r0', 'h8', 'h10')}")
    over = con.execute("SELECT count(*) FROM (SELECT h8 FROM r GROUP BY h8 HAVING SUM(covered_share) > 1 + 1e-6)").fetchone()[0]
    assert over == 0, f"{over} h8 cells with class shares above 1"
    a = con.execute("SELECT SUM(covered_km2) FROM r").fetchone()[0]
    b = con.execute(f"SELECT SUM(frac * {area('h10')}) FROM read_parquet('{src}')").fetchone()[0]
    assert abs(a - b) <= 1e-9 * max(1, b), (a, b)
    write("SELECT * FROM r ORDER BY nlcd, h8",
          f"s3://public-land-cover/nlcd/rollup-h8/year={year}/h0={h0}/data_0.parquet")


# Sum specs: sources are (labels, hex prefix); value column summed to the parent.
def carbon_sources():
    out = []
    for d in sorted({re.search(r"public-carbon/([^/]+)/hex", f).group(1)
                     for f in files("s3://public-carbon/*-carbon-*/hex/h0=*/data_0.parquet")}):
        pool, year = re.fullmatch(r"(\w+)-carbon-(\d{4})", d).groups()
        out.append(({"pool": pool, "year": int(year)}, f"s3://public-carbon/{d}/hex"))
    return out


def ship_sources():
    return [({"vessel_type": d}, f"s3://public-high-seas/ship-density/{d}/hex")
            for d in ["global", "commercial", "fishing", "passenger", "oil-gas", "leisure"]]


SUM = {
    "carbon": dict(sources=carbon_sources, value="carbon", native="h9", parent="h8",
                   out="s3://public-carbon/rollup-h8"),
    "population": dict(sources=lambda: [({}, "s3://public-population/ghs-pop-2020/hex")], value="population",
                       native="h9", parent="h8", out="s3://public-population/ghs-pop-2020/rollup-h8"),
    "ship-density": dict(sources=ship_sources, value="ais_positions", native="h8", parent="h6",
                         out="s3://public-high-seas/ship-density/rollup-h6"),
}


def sums(s):
    sources = s["sources"]()
    have = {p: {h0_of(f) for f in files(f"{p}/h0=*/data_0.parquet")} for _, p in sources}
    h0 = sorted(set().union(*have.values()))[I]
    v, nat, par = s["value"], s["native"], s["parent"]
    parts, checks = [], []
    for labels, prefix in sources:
        if h0 not in have[prefix]:  # glob() of a literal path returns it even when absent
            continue
        src = f"{prefix}/h0={h0}/data_0.parquet"
        lab = "".join(f", {val!r} AS {k}" if isinstance(val, str) else f", {val} AS {k}" for k, val in labels.items())
        parts.append(f"""SELECT {par}::UBIGINT AS {par}{lab}, SUM({v}) AS {v}, COUNT(*)::INTEGER AS n_{nat}
            FROM read_parquet('{src}') WHERE NOT isnan({v}) GROUP BY {par}""")
        checks.append(f"SELECT SUM({v}) FROM read_parquet('{src}') WHERE NOT isnan({v})")
    con.execute("CREATE TEMP TABLE r AS " + " UNION ALL ".join(parts))
    a = con.execute(f"SELECT SUM({v}) FROM r").fetchone()[0] or 0
    b = sum(con.execute(q).fetchone()[0] or 0 for q in checks)
    assert abs(a - b) <= 1e-9 * max(1, abs(b)), (a, b)
    print(f"check: rollup sum {a:,.1f} equals source sum over {len(parts)} layers", flush=True)
    keys = ", ".join(list(sources[0][0].keys()) + [par])
    write(f"SELECT *, {h0}::BIGINT AS h0 FROM r ORDER BY {keys}", f"{s['out']}/h0={h0}/data_0.parquet")


if NAME in COVER:
    # ROLLUP_SRC and ROLLUP_OUT point a coverage rollup at a staging build (#542).
    spec = dict(COVER[NAME])
    spec["src"] = os.environ.get("ROLLUP_SRC", spec["src"])
    spec["out"] = os.environ.get("ROLLUP_OUT", spec["out"])
    coverage(spec)
elif NAME == "nlcd":
    nlcd()
else:
    sums(SUM[NAME])
print("done", flush=True)
