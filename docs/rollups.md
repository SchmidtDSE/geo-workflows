# Coarse hex rollups

A rollup is a hex layer summarised to a coarser H3 resolution and published beside the native
hex as a sibling asset (`<dataset>/rollup-h<r>/h0=*/data_0.parquet`). This note records why we
build them, which layers they suit, and how they relate to partitioning, mixed-resolution hexing
and compacted cells. The measurements were taken on the live catalog in December 2026 with the
`duckdb-geo` MCP server, and the queries that produced them are listed at the end.

Rollups built so far: PAD-US `combined-rollup-h8` (#1081, #1089), the ten layers of #1128
(#1134), the California 30x30 land grid (#1158) and the high seas pair of #1162. Since hexbuild
0.22.7 a rollup is an optional pipeline step (hexbuild#391, "Building a rollup" below); making
one a default output is tracked in #1163.

## Mechanics

Every hex row is one native cell, or one (feature, native cell) pair for vector layers. The
parent columns (`h6` on an h8 layer, `h8` on an h10 layer) only spare a query the
`h3_cell_to_parent()` call. A query that answers at the coarser resolution still reads every
native row, deduplicates overlapping features and groups the result.

The high seas EBSAs show the cost. The app asks how much fishing falls inside any EBSA, and GFW
fishing effort is native h6. Each query therefore:

1. reads 72.5 M rows of `h8, h6, h0` (57 MB compressed);
2. reduces them to 66.75 M distinct h8 cells, since sites overlap on 5.7 M rows;
3. groups those into 1.38 M h6 cells with a coverage fraction;
4. joins the result to the fishing layer.

Steps 1 to 3 take about 5 s, and 29 s when the model weights by `h3_cell_area()` instead of a
cell count. The time goes to decompressing and hashing rows, not to transfer. The app runs four
to ten such queries per session and rebuilds the same 1.38 M rows each time.

A rollup is the output of steps 1 to 3 written to a file, in database terms a materialised view.
The query reduces to step 4. It is exact: `covered_km2` is the sum of native cell areas (times
`cover_frac` where the hex has one) with overlaps counted once.

## Partitioning and sorting

Partitioning, row-group statistics and sort order let a query skip rows it does not need. They
help selective queries. The EBSA hex is already well clustered: 574 of its 637 row groups hold a
single `GLOBAL_ID`, so a query for one site skips about 80% of the file.

A query over the whole layer needs every row, and no layout lets it skip rows the answer depends
on. Layout decides how quickly a query finds its rows, while a rollup decides how many rows
exist. #1128 found the same thing for the national US layers: re-sorting and re-partitioning
gave no gain, and rollups gave 10 to 14 times faster queries with identical results.

## Groups

The group column holds the values that the apps' questions slice by. A rollup is the result of a
fixed `GROUP BY <group>, <parent cell>`. Groups are seldom feature IDs. Of the #1128 set only the
EBSAs use one; the others use attribute categories (flood zone, wetland type, WDPA protection by
realm), raster classes (NLCD), dimensions (carbon pool by year, vessel type) or no group at all.

Groups are either disjoint or overlapping, and the difference decides which questions a rollup
can answer.

- **Disjoint groups add up.** NLCD classes within a cell, or vessel types in a sum rollup, give a
  total by `SUM`, and an `All` row is only a convenience.
- **Overlapping groups do not add up.** Two EBSAs, or a WDPA site that is both strong and
  no-take, can cover the same native cell, and the rollup no longer knows by how much. Each union
  a page needs is therefore precomputed as a group of its own (`All`, `Vegetated`, `strong`). A
  union that was not precomputed, such as no-take areas designated since 2010 in the Pacific,
  falls back to the native hex.

A leaderboard of features needs no union. Ranking WDPA sites by the fishing inside each ranks
each site on its own, so a per-site rollup answers it under any attribute filter once it is
joined to the site attributes. Union rows are needed only for totals over a set of features.

Per-feature groups cost less than the feature count suggests. WDPA has 306,985 sites, yet one row
per (site, h6) is 3.04 M rows against 692 M native h9 rows. The size of a per-feature rollup is
the number of distinct (feature, parent cell) pairs.

## Row reduction

The reduction is the mean number of native cells folded into each rollup row. Its ceiling is 7
per resolution step: 7 for h9 to h8 and 49 for h10 to h8 or h8 to h6.

| Layer | Kind | Native to rollup rows | Native cells per union row |
|---|---|---|---|
| LandMark IPLC, h10 to h8 | large polygons | 999 M to 20.4 M | 46.8 of 49 |
| Flood hazard, h10 to h8 | near-continuous zones | 405 M to 20.4 M (7.8 M in `All`) | 48.6 of 49 |
| Ship density, h8 to h6 | raster | 692 M to about 14 M per vessel type | about 49 |
| EBSA high seas, h8 to h6 | 73 large polygons | 72.5 M to about 1.4 M | about 48 |
| NWI wetlands, h10 to h8 | small scattered polygons | 300 M to 37 M (10.8 M in `All`) | 19.9 of 49 |
| Population, h9 to h8 | raster | 4.8 B to 686 M | at most 7 |

Large polygons, rasters and continuous zones reach the ceiling. Small scattered features do not:
an h8 cell that holds any wetland holds about 20 of its 49 h10 children. NWI still gains from its
rollup, since queries also skip the deduplication and 300 M `h3_cell_area()` calls.

Many small features do not make a layer fast. WDPA's median site has 11 h9 rows, and half its
sites have ten rows or fewer, yet the largest 1% of sites hold 86.8% of its rows and the sites
with 100 rows or fewer hold 0.57%. A query over the whole collection reads 692 M rows dominated
by a few thousand large sites, and those are the rows a rollup removes.

## Precision

Area in a rollup is exact at any target resolution. Precision is lost only when a rollup is
joined to another layer, because the join assumes the other layer is spread evenly across each
rollup cell. The assumption matters in partly covered cells: 11.5% of WDPA's h6 `any` cells are
less than 10% covered, and almost every cell of a small site is partly covered.

The loss depends on the other layer. Against a layer that is native at the rollup resolution,
such as GFW fishing effort at h6, the native query can do no better than the rollup and nothing
is lost. Against a finer layer, such as ship density at h8 or carbon at h9, an h6 rollup discards
real detail, most of all for small features. A rollup should therefore be built at the
resolution of the layers it will be joined to, which is why WDPA has both h8 and h6 rollups.

## Suitable layers

A layer suits a rollup when:

1. its common questions aggregate over most of the layer, so layout cannot skip rows;
2. its native rows fold many to one into (group, parent cell) rows;
3. the layers it is joined to are at the rollup resolution or coarser;
4. the unions its apps need are few and can be named.

A rollup does little for selective queries on a well-sorted file, for joins to finer layers, or
for ad-hoc union totals.

## Mixed resolutions and compacted cells

Two other techniques reduce the rows of large features. Both change the native data, and both
address a build problem rather than a query problem.

**Size-stratified hexing** (`hexbuild --resolution-by-area`, hexbuild#123) hexes each feature
at a resolution set by its area. IUCN ranges up to 12 deg² are at h8 (92,070 ranges), those of
12 to 600 deg² at h6 (37,806) and larger ones at h5 (6,110). Every row carries h5 as a common
floor and a `native_res` column. It was adopted because near-global marine ranges ran out of
memory at 120 Gi and exceeded parquet's 2 GB page limit at a uniform h8 (hexbuild#98). It is
lossy for every query: a large range's edge is accurate only to h5, about 8.5 km. It also makes
unions harder, since deduplicating an h8 cell of one range against an h5 cell of another requires
working at h5 or expanding each h5 row into 343 h8 cells. The published IUCN hex still has 4.08 B
rows and is likely the strongest rollup candidate in the catalog, though it has not been measured.

**Compacted cells** (`compactCells` in H3 v4, `h3_compact_cells` in DuckDB) replace every
complete set of seven siblings with their parent, so a polygon's interior becomes a few coarse
cells while its boundary stays fine. Compaction is lossless and leaves roughly the boundary cells
of a large polygon. The cost falls on queries: the catalog relies on every row having an h8 (or
native) column for equality joins, and a compacted h5 row has none. Joins would have to match
each resolution present, or use a range join on index bounds, and unions would first need every
row expanded to one resolution. Compacted cells suit storage and building. The recursive
fine-edge, coarse-interior polyfill of hexbuild#125 is the build-side relative that would let
IUCN keep h8 edges on its largest ranges.

| Problem | Remedy | Effect on the native data |
|---|---|---|
| A build runs out of memory or a feature exceeds the page limit | stratified tiers, adaptive polyfill, compacted cells | changes it |
| Selective queries are slow | partitioning, sorting, row-group statistics | reorders it |
| Queries over the whole layer are slow | rollups with named unions | leaves it unchanged and adds a small table |

We stratify when a build forces it and add a rollup when queries are slow. WDPA builds without
trouble at h9 and its boundaries matter for coastal joins, so it keeps its native hex and gains
rollups.

## Building a rollup

**In the pipeline (hexbuild 0.22.7 and later).** `workflow` and `raster-workflow` take
`--rollup-resolution R[,R...]`, which adds an indexed Job of 122 pods, one per h0, after the
hex. It writes `<dataset>/rollup-h<R>/h0=*/data_0.parquet` and
`<dataset>/rollup-h<R>.stac-asset.json`, the asset to add to the collection.

- Coverage is the default: `n_h<native>`, `covered_km2`, `covered_share`.
- `--rollup-value-column` sums a column instead.
- `--rollup-group-column`, repeated `--rollup-union NAME=WHERE`, `--rollup-where`,
  `--rollup-cover-combine max|sum` (default max) and `--rollup-memory` shape it.
- Each pod checks that the rollup adds up to its source before it writes.
- `hexbuild rollup` runs one partition by hand.

On `ebsa-2023-high-seas` h0=576882964768489471 it reproduces the published #1128 `rollup-h6`
file: all 9,732 rows match, `n_h8` identical, `covered_km2` and `covered_share` within 3e-14.

It does not cover groups labelled on two columns, such as WDPA's protection × realm (one label
column only; a union per combination works), sums across several datasets such as the carbon
pools, or `--years` raster builds, which generation refuses. Those still use the script below.

**By hand.** `scripts/rollup.py` builds coverage and sum rollups from a JSON spec, one source h0 partition per
job index, and checks each output against its source (the whole-layer group holds every native
cell once; sums match the source). `catalog/rollups/k8s/rollups-1162/` is the template: a
`specs.json`, an indexed Job per spec that fetches the script at a pinned commit, and a publish
Job that adds the STAC asset to the live collection through `stac-publish-guard.py`. The group
definitions are scope and go in the issue (#1162 is an example).

## Measurement queries

```sql
-- rows, distinct cells and sites in the EBSA high seas hex
SELECT count(*), count(DISTINCT h8), count(DISTINCT h6), count(DISTINCT GLOBAL_ID)
FROM read_parquet('s3://public-high-seas/ebsa-2023-high-seas/hex/h0=*/data_0.parquet');

-- row groups that hold a single site
SELECT count(*), count(*) FILTER (WHERE stats_min_value = stats_max_value)
FROM parquet_metadata('s3://public-high-seas/ebsa-2023-high-seas/hex/h0=*/data_0.parquet')
WHERE path_in_schema = 'GLOBAL_ID';

-- how WDPA rows are spread across sites
WITH f AS (SELECT _cng_fid, count(*) AS n
           FROM read_parquet('s3://public-wdpa/wdpa/hex/h0=*/data_0.parquet') GROUP BY 1),
r AS (SELECT n, row_number() OVER (ORDER BY n DESC) AS rk, count(*) OVER () AS nf,
             sum(n) OVER () AS tot FROM f)
SELECT median(n), 100.0 * sum(n) FILTER (WHERE rk <= nf * 0.01) / any_value(tot),
       100.0 * sum(n) FILTER (WHERE n <= 100) / any_value(tot)
FROM r;

-- size of a per-site WDPA rollup at resolution 6
SELECT count(*) FROM (SELECT DISTINCT _cng_fid, h3_cell_to_parent(h8, 6)
                      FROM read_parquet('s3://public-wdpa/wdpa/hex/h0=*/data_0.parquet'));

-- native cells per union row in a published rollup
SELECT count(*), avg(n_h10), avg(covered_share)
FROM read_parquet('s3://public-wetlands/nwi-v2/rollup-h8/h0=*/data_0.parquet')
WHERE wetland_group = 'All';
```
