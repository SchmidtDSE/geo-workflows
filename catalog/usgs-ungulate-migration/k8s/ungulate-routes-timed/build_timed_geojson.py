#!/usr/bin/env python3
"""Timed migration routes of one state as GeoJSON, for animated maps.

Reads the published USGS ungulate migration routes GeoParquet and writes one
GeoJSON LineString per dated migration in the given state, with a time for every vertex
in a `timestamps` property (milliseconds since 1970, UTC). GLEN's trajectory
animation and similar players read this layout directly.

The source routes carry a migration's first and last dates but no time per
fix. The fixes are roughly regular, so vertex i of n is placed at
first_date + (last_date - first_date) * i / (n - 1). Where and when each
migration starts and ends is exact; the pace along the route is smoothed.

Routes are split where consecutive fixes are more than 10 km apart, since a
straight jump across a gap in the collar data would draw as a streak. Each
piece keeps its own times and the source route's `_cng_fid`. Each piece is
then simplified with Douglas-Peucker at 0.0015 degrees (about 150 m), and
coordinates are rounded to 4 decimal places (about 10 m).

Kept: routes whose `state` includes STATE, of elk, mule deer, pronghorn or moose,
with parseable first and last dates in 1990-2030, lasting 0.5 to 150 days.

Usage:
    build_timed_geojson.py STATE ROUTES.parquet OUT.geojson STATS.json

STATE is a key of STATES: WY or CA.
"""
import json
import sys
from datetime import datetime, timezone

import duckdb
import numpy as np
import shapely

TOLERANCE_DEG = 0.0015
MIN_DAYS, MAX_DAYS = 0.5, 150
MAX_STEP_KM = 10
SPECIES = ("Elk", "MuleDeer", "Pronghorn", "Moose")
# Name, bounding box (w, s, e, n) and the neighbouring states routes reach.
# The bounding box only measures how much of the routes lies outside the
# state; the routes are not clipped to it.
STATES = {
    "WY": ("Wyoming", (-111.0569, 40.9948, -104.0522, 45.0059), "Idaho, Montana, Utah and Colorado"),
    "CA": ("California", (-124.4820, 32.5288, -114.1312, 42.0095), "Oregon and Nevada"),
}


def rdp_mask(xy, tol):
    """Douglas-Peucker on an (n, 2) array; returns a mask of kept vertices."""
    n = len(xy)
    keep = np.zeros(n, dtype=bool)
    keep[0] = keep[-1] = True
    stack = [(0, n - 1)]
    while stack:
        a, b = stack.pop()
        if b - a < 2:
            continue
        p, seg = xy[a], xy[b] - xy[a]
        pts = xy[a + 1:b] - p
        length = np.hypot(*seg)
        d = (np.hypot(pts[:, 0], pts[:, 1]) if length == 0
             else np.abs(seg[0] * pts[:, 1] - seg[1] * pts[:, 0]) / length)
        i = int(np.argmax(d))
        if d[i] > tol:
            k = a + 1 + i
            keep[k] = True
            stack += [(a, k), (k, b)]
    return keep


def main(state, parquet, out_path, stats_path):
    name, (w, s_, e, n_), neighbours = STATES[state]
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    rows = con.execute(
        """
        SELECT _cng_fid, species, herd, ind_year,
               try_cast(first_date AS TIMESTAMP) AS t0,
               try_cast(last_date AS TIMESTAMP) AS t1,
               ST_AsWKB(geom) AS wkb
        FROM read_parquet(?)
        WHERE list_contains(string_split(state, ','), ?)
          AND species IN ('Elk', 'MuleDeer', 'Pronghorn', 'Moose')
          AND ST_GeometryType(geom) = 'LINESTRING'
        ORDER BY _cng_fid
        """,
        [parquet, state],
    ).fetchall()

    skipped = {"no_dates": 0, "duration": 0, "short": 0}
    gaps = 0
    features, routes = [], set()
    t_min, t_max = None, None
    for fid, species, herd, ind_year, t0, t1, wkb in rows:
        if t0 is None or t1 is None or not (1990 <= t0.year <= 2030 and 1990 <= t1.year <= 2030):
            skipped["no_dates"] += 1
            continue
        days = (t1 - t0).total_seconds() / 86400
        if not MIN_DAYS <= days <= MAX_DAYS:
            skipped["duration"] += 1
            continue
        xy = np.asarray(shapely.from_wkb(bytes(wkb)).coords)[:, :2]
        n = len(xy)
        if n < 3:
            skipped["short"] += 1
            continue
        ms0 = t0.replace(tzinfo=timezone.utc).timestamp() * 1000
        times = ms0 + np.arange(n) / (n - 1) * days * 86400000
        step = np.hypot(np.diff(xy[:, 0]) * np.cos(np.radians(xy[:-1, 1])) * 111.32,
                        np.diff(xy[:, 1]) * 110.57)
        cuts = np.flatnonzero(step > MAX_STEP_KM) + 1
        gaps += len(cuts)
        season = "spring" if 2 <= t0.month <= 7 else "fall"
        for k, (a, b) in enumerate(zip(np.r_[0, cuts], np.r_[cuts, n])):
            if b - a < 2:
                continue
            keep = rdp_mask(xy[a:b], TOLERANCE_DEG)
            pxy, pt = xy[a:b][keep], times[a:b][keep]
            routes.add(fid)
            features.append({
                "type": "Feature",
                "properties": {
                    "track_id": f"{fid}-{k}",
                    "_cng_fid": fid,
                    "species": species,
                    "herd": herd,
                    "ind_year": ind_year,
                    "season": season,
                    "first_date": t0.date().isoformat(),
                    "last_date": t1.date().isoformat(),
                    "timestamps": [int(round(v)) for v in pt],
                },
                "geometry": {
                    "type": "LineString",
                    "coordinates": [[round(x, 4), round(y, 4)] for x, y in pxy.tolist()],
                },
            })
            t_min = t0 if t_min is None or t0 < t_min else t_min
            t_max = t1 if t_max is None or t1 > t_max else t_max

    with open(out_path, "w") as f:
        json.dump({"type": "FeatureCollection", "features": features}, f, separators=(",", ":"))

    xs = [c[0] for ft in features for c in ft["geometry"]["coordinates"]]
    ys = [c[1] for ft in features for c in ft["geometry"]["coordinates"]]
    per_species = {}
    for ft in features:
        s = ft["properties"]["species"]
        per_species[s] = per_species.get(s, 0) + 1
    outside = sum(1 for x, y in zip(xs, ys) if not (w <= x <= e and s_ <= y <= n_))
    stats = {
        "state": state,
        "state_name": name,
        "neighbours": neighbours,
        "features": len(features),
        "routes": len(routes),
        "herds": len({(ft["properties"]["species"], ft["properties"]["herd"]) for ft in features}),
        "vertices": len(xs),
        "features_by_species": per_species,
        "routes_read": len(rows),
        "skipped": skipped,
        "gap_splits": gaps,
        "share_outside_state": round(outside / len(xs), 4),
        "bbox": [round(min(xs), 4), round(min(ys), 4), round(max(xs), 4), round(max(ys), 4)],
        "first_date": t_min.date().isoformat(),
        "last_date": t_max.date().isoformat(),
    }
    with open(stats_path, "w") as f:
        json.dump(stats, f, indent=1)
    print(json.dumps(stats))


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    main(*sys.argv[1:])
