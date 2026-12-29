#!/usr/bin/env python3
"""Thumbnails for seven collections with neither a default PMTiles style nor a render (#1061,
PTL-VIZ-001), which scripts/thumbnail.py therefore cannot draw.

    make_thumbnails.py OUT [name ...]

For each collection, writes OUT/<bucket>/<path>/thumbnail.png and collection.json, the live
collection with a `thumbnail` asset added and nothing else changed (plus the file extension, when
undeclared). Vector maps are drawn by cng-datasets' render_thumbnail. Reads the published data only.
"""
import hashlib
import json
import os
import subprocess
import sys
import urllib.parse
import urllib.request

import duckdb

NRP = "https://s3-west.nrp-nautilus.io"
S3 = os.environ.get("AWS_S3_ENDPOINT", "s3-west.nrp-nautilus.io")
TITILER = "https://titiler.nrp-nautilus.io"
FILE_EXT = "https://stac-extensions.github.io/file/v2.1.0/schema.json"
RAMP = ["#ffffd9", "#c7e9b4", "#7fcdbb", "#41b6c4", "#1d91c0", "#225ea8", "#0c2c84"]


def get(url):
    r = subprocess.run(["curl", "-fsSL", "--compressed", "--retry", "5", "--retry-all-errors", url],
                       check=True, capture_output=True)
    return r.stdout


def connect():
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs; "
                "INSTALL h3 FROM community; LOAD h3; SET geometry_always_xy = true; "
                "SET preserve_insertion_order = false; SET threads = 2; SET memory_limit = '1200MB'; SET temp_directory = '/tmp/duckdb-spill'")
    ssl = os.environ.get("AWS_HTTPS", "true").lower() != "false"
    con.execute(f"CREATE SECRET (TYPE s3, KEY_ID '', SECRET '', ENDPOINT '{S3}', URL_STYLE 'path', "
                f"USE_SSL {str(ssl).lower()})")
    return con


def draw(style, parquet):
    from cng_datasets.vector.thumbnail import render_thumbnail
    return render_thumbnail(style, parquet)


def fill_style(colour):
    return {"version": 8, "sources": {}, "layers": [
        {"id": "f", "type": "fill", "paint": {"fill-color": colour, "fill-opacity": 1}}]}


def cells_to_parquet(con, table, out):
    """H3 cells (h, v) of a table as polygons. A cell across the antimeridian is drawn on both
    edges of the map; the few cells past Web Mercator's latitude limit are left out."""
    con.execute(f"""COPY (
      WITH b AS (SELECT h, v, ST_GeomFromText(h3_cell_to_boundary_wkt(h)) g FROM {table}
                 WHERE abs(h3_cell_to_lat(h)) < 84),
      w AS (SELECT h, v, g, ST_XMax(g) - ST_XMin(g) > 180 AS crosses FROM b),
      p AS (SELECT h, v, unnest(ST_Dump(ST_Points(g))).geom pt, crosses FROM w WHERE crosses),
      m AS (SELECT h, any_value(v) v, ST_ConvexHull(ST_Collect(list(
              ST_Point(CASE WHEN ST_X(pt) < 0 THEN ST_X(pt) + 360 ELSE ST_X(pt) END, ST_Y(pt))))) g
            FROM p GROUP BY h),
      u AS (SELECT h, v, g FROM w WHERE NOT crosses
            UNION ALL SELECT h, v, ST_Intersection(g, ST_MakeEnvelope(-180, -90, 180, 90)) FROM m
            UNION ALL SELECT h, v, ST_Intersection(ST_Affine(g, 1, 0, 0, 1, -360, 0),
                                                   ST_MakeEnvelope(-180, -90, 180, 90)) FROM m)
      SELECT v, g AS geom FROM u WHERE NOT ST_IsEmpty(g) ORDER BY h) TO '{out}' (FORMAT parquet)""")


def h0_files(con, glob):
    return [r[0] for r in con.execute(f"SELECT file FROM glob('{glob}') ORDER BY 1").fetchall()]


# ---- one function per collection: returns (png, description)

def routes(state):
    def f(con, tmp):
        open(f"{tmp}/r.geojson", "wb").write(
            get(f"{NRP}/public-usgs-ungulate-migration/ungulate-routes-{state}-timed.geojson"))
        con.execute(f"COPY (SELECT species, geom FROM ST_Read('{tmp}/r.geojson')) "
                    f"TO '{tmp}/r.parquet' (FORMAT parquet)")
        style = json.loads(get(f"{NRP}/public-usgs-ungulate-migration/ungulate-routes/styles/"
                               "ungulate-routes-species.json"))
        return draw(style, f"{tmp}/r.parquet"), (
            "Preview of the tracks coloured by species, as in the USGS ungulate migration routes "
            "collection: elk orange, mule deer green, pronghorn blue, moose brown.")
    return f


def williamson(con, tmp):
    base = f"{NRP}/public-ca30x30/williamson-act/2025"
    open(f"{tmp}/p.parquet", "wb").write(get(f"{base}.parquet"))
    style = json.loads(get(f"{base}/styles/williamson-act-2025-wa-type.json"))
    # At this scale the parcel outlines cover the fill colours, so only the fill is drawn.
    style["layers"] = [dict(l, paint=dict(l["paint"], **{"fill-opacity": 1}))
                       for l in style["layers"] if l["type"] == "fill"]
    return draw(style, f"{tmp}/p.parquet"), (
        "Preview of the 2025 snapshot, the newest of the five years in this collection, coloured by "
        "contract type: prime dark green, nonprime light green, Farmland Security Zone orange, "
        "nonrenewal red, mixed purple.")


def iucn(con, tmp):
    c = json.loads(get(f"{NRP}/public-iucn/collection.json"))
    r = c["renders"]["combined-sr"]
    q = {"url": c["assets"][r["assets"][0]]["href"], "max_size": 512,
         "colormap_name": r["colormap_name"], "rescale": ",".join(str(v) for v in r["rescale"][0])}
    if r.get("nodata") is not None:
        q["nodata"] = r["nodata"]
    return get(f"{TITILER}/cog/preview.png?" + urllib.parse.urlencode(q)), (
        "Combined species richness from the IUCN Species Richness 2025 collection, shown as an "
        "overview. It is a companion raster, not a drawing of these range polygons.")


def inat(con, tmp):
    con.execute("CREATE TABLE r (h UBIGINT, v BIGINT)")
    for f in h0_files(con, "s3://public-inat/range-maps/hex/h0=*/data_0.parquet"):
        con.execute(f"INSERT INTO r SELECT h3, count(DISTINCT taxon_id) FROM read_parquet('{f}') GROUP BY 1")
    print("inat cells", con.execute("SELECT count(*), max(v) FROM r").fetchall(), file=sys.stderr)
    cells_to_parquet(con, "r", f"{tmp}/c.parquet")
    b = [50, 200, 500, 1500, 4000, 8000]
    step = ["step", ["get", "v"], RAMP[0]] + [x for p in zip(b, RAMP[1:]) for x in p]
    return draw(fill_style(step), f"{tmp}/c.parquet"), (
        "Number of taxa whose modeled range reaches each H3 cell at resolution 3, from under 50 "
        "(pale yellow) to 8,000 or more (dark blue).")


def ar6(con, tmp):
    con.execute("CREATE TABLE s (h UBIGINT, t DOUBLE, n BIGINT)")
    for f in h0_files(con, "s3://public-coastal/ar6-sea-level-projections/coastal-band/hex/h0=*/data_0.parquet"):
        con.execute(f"INSERT INTO s SELECT h3_cell_to_parent(h8, 3), sum(p50::DOUBLE), count(p50) "
                    f"FROM read_parquet('{f}') WHERE scenario = 'ssp245' AND confidence = 'medium' "
                    f"AND year = 2100 GROUP BY 1")
    con.execute("CREATE TABLE r AS SELECT h, round(sum(t) / sum(n), 1) v FROM s GROUP BY h HAVING sum(n) > 0")
    print("ar6 cells", con.execute("SELECT count(*), min(v), max(v) FROM r").fetchall(), file=sys.stderr)
    cells_to_parquet(con, "r", f"{tmp}/c.parquet")
    step = ["step", ["get", "v"], "#2166ac", 0, "#fee8c8", 250, "#fdbb84", 500, "#ef6548", 750, "#990000"]
    return draw(fill_style(step), f"{tmp}/c.parquet"), (
        "Median projected sea-level change along the world's coasts in 2100 since the 1995-2014 "
        "baseline, under the SSP2-4.5 scenario: blue where relative sea level falls, then pale to "
        "dark red for rises of up to 250, 500, 750 and more than 750 mm. Averaged to H3 resolution 3.")


def wolves(con, tmp):
    open(f"{tmp}/w.geojson", "wb").write(
        get("https://rustfs.nrp-nautilus.io/public-ca-wolves/wolf_territories_feb2025.geojson"))
    con.execute(f"""COPY (
      SELECT 'state' AS kind, ST_SetCRS(geom, 'OGC:CRS84') AS geom FROM read_parquet('s3://public-census/census-2024/state.parquet')
        WHERE STATEFP = '06'
      UNION ALL SELECT 'pack', ST_SetCRS(geom, 'OGC:CRS84') FROM ST_Read('{tmp}/w.geojson')) TO '{tmp}/w.parquet' (FORMAT parquet)""")
    style = {"version": 8, "sources": {}, "layers": [
        {"id": "s", "type": "fill", "filter": ["==", ["get", "kind"], "state"],
         "paint": {"fill-color": "#dcdcd6", "fill-opacity": 1}},
        {"id": "p", "type": "fill", "filter": ["==", ["get", "kind"], "pack"],
         "paint": {"fill-color": "#b5532a", "fill-opacity": 0.85}}]}
    return draw(style, f"{tmp}/w.parquet"), (
        "Approximate areas of the six packs recognized in February 2025, over an outline of "
        "California. Collar-derived positions are not shown.")


COLLECTIONS = {
    "public-usgs-ungulate-migration/ungulate-routes-wy-timed": routes("wy"),
    "public-usgs-ungulate-migration/ungulate-routes-ca-timed": routes("ca"),
    "public-ca30x30/williamson-act/all-years": williamson,
    "public-iucn/iucn-ranges-2025": iucn,
    "public-inat": inat,
    "public-coastal/ar6-sea-level-projections": ar6,
    "public-ca-wolves": wolves,
}


def main():
    out, only = sys.argv[1], sys.argv[2:]
    for path, fn in COLLECTIONS.items():
        if only and path not in only:
            continue
        d = f"{out}/{path}"
        tmp = f"{out}/.tmp/{path}"
        os.makedirs(d, exist_ok=True)
        os.makedirs(tmp, exist_ok=True)
        c = json.loads(get(f"{NRP}/{path}/collection.json"))
        png, text = fn(connect(), tmp)
        assert png[:8] == b"\x89PNG\r\n\x1a\n", f"{path}: not a PNG"
        open(f"{d}/thumbnail.png", "wb").write(png)
        sha = hashlib.sha256(png).hexdigest()
        c["assets"]["thumbnail"] = {
            "href": f"{NRP}/{path}/thumbnail.png", "type": "image/png", "roles": ["thumbnail"],
            "title": "Thumbnail", "description": text,
            "file:size": len(png), "file:checksum": "1220" + sha}
        if not any("/file/v2" in e for e in c.setdefault("stac_extensions", [])):
            c["stac_extensions"].append(FILE_EXT)
        with open(f"{d}/collection.json", "w") as f:
            json.dump(c, f, indent=2, ensure_ascii=False)
            f.write("\n")
        print(f"{sha}  {path}/thumbnail.png", flush=True)


if __name__ == "__main__":
    main()
