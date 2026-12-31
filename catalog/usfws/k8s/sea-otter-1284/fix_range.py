#!/usr/bin/env python3
"""Replace one geometry in species-ranges.parquet: the northern sea otter, RANGE_ID 74328 (#1284).

    fix_range.py RAW_ZIP PUBLISHED.parquet OUT.parquet

Two polygons of this range end up to 0.00002 degrees past 180 in the FWS shapefile. The `ogr2ogr
-t_srs EPSG:4326` in ranges-lines-944/merge-ranges.yaml moved those vertices to the other side of
the map, so two outlines ran from -180 to 180. Here the range is read again from the FWS zip,
reprojected, and cut at 180 with hexbuild's own function.

Every other row is copied unchanged, in the same order and row groups. The script then reads OUT
back and exits non-zero unless the one geometry is right and all else is identical.
"""
import os
import sys
import zipfile

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import shapely
from hexbuild.vector.convert_to_parquet import split_dateline_wkb
from osgeo import ogr, osr

ogr.UseExceptions()
RANGE_ID = 74328
SHP = "usfws_complete_species_current_range_2"


def source_range(zip_path, tmp="/tmp/shp"):
    """The range as FWS draws it (NAD83), and the same reprojected and cut at 180 (WGS84)."""
    with zipfile.ZipFile(zip_path) as z:
        for m in z.namelist():
            if os.path.splitext(os.path.basename(m))[0] == SHP:
                shp = os.path.splitext(z.extract(m, tmp))[0] + ".shp"
    ds = ogr.Open(shp)
    layer = ds.GetLayer(0)
    layer.SetAttributeFilter(f"RANGE_ID = {RANGE_ID}")
    assert layer.GetFeatureCount() == 1, layer.GetFeatureCount()
    feature = layer.GetNextFeature()
    geom = feature.GetGeometryRef()
    nad83 = bytes(geom.ExportToIsoWkb())
    wgs84 = osr.SpatialReference()
    wgs84.ImportFromEPSG(4326)
    wgs84.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
    moved = geom.Clone()
    moved.TransformTo(wgs84)
    cut = split_dateline_wkb(bytes(moved.ExportToIsoWkb()), nad83,
                             geom.GetSpatialReference().ExportToWkt(), "EPSG:4326")
    return shapely.from_wkb(nad83), shapely.force_2d(shapely.from_wkb(cut))


def check_geometry(src, new):
    parts = shapely.get_parts(new)
    west, _, east, _ = shapely.bounds(parts).T
    # Compare with the source in a frame that runs from 0 to 360, where neither is cut.
    def unrolled(g):
        moved = [shapely.transform(p, lambda xy: xy + [360, 0]) if p.centroid.x < 0 else p
                 for p in shapely.get_parts(g)]
        return shapely.union_all(moved)
    off = unrolled(src).symmetric_difference(unrolled(new)).area
    print(f"parts {len(parts)}, widest {np.max(east - west):.4f} deg, area {new.area:.6f} "
          f"(source {src.area:.6f}), differs from the source by {off:.2e} sq deg")
    assert new.geom_type == "MultiPolygon" and new.is_valid
    assert np.max(east - west) < 180 and west.min() >= -180 and east.max() <= 180
    assert off < 1e-3 and abs(new.area - src.area) < 1e-3


def patch(table, wkb, bounds):
    """The row group with the range's geom and geom_bbox replaced."""
    i = pc.index(table["RANGE_ID"], RANGE_ID).as_py()
    if i < 0:
        return table, 0
    x0, y0, x1, y1 = bounds
    # The bbox column is 32-bit: round outwards so that it still contains the range.
    lo = [np.nextafter(np.float32(v), np.float32(-np.inf)) if np.float32(v) > v else np.float32(v)
          for v in (x0, y0)]
    hi = [np.nextafter(np.float32(v), np.float32(np.inf)) if np.float32(v) < v else np.float32(v)
          for v in (x1, y1)]
    values = {"geom": wkb, "geom_bbox": dict(zip(("xmin", "ymin", "xmax", "ymax"),
                                                 map(float, lo + hi)))}
    for name, value in values.items():
        k = table.schema.get_field_index(name)
        field = table.schema.field(k)
        new = pa.chunked_array([*table[name].slice(0, i).chunks,
                                pa.array([value], type=field.type),
                                *table[name].slice(i + 1).chunks], type=field.type)
        table = table.set_column(k, field, new)
    return table, 1


def main(raw_zip, published, out):
    src, new = source_range(raw_zip)
    check_geometry(src, new)
    wkb = shapely.to_wkb(new)

    old = pq.ParquetFile(published)
    meta = old.metadata
    group = meta.row_group(0)
    dictionary = [group.column(j).path_in_schema for j in range(group.num_columns)
                  if "PLAIN_DICTIONARY" in group.column(j).encodings
                  or "RLE_DICTIONARY" in group.column(j).encodings]
    keys = {k: v for k, v in meta.metadata.items() if k != b"ARROW:schema"}
    patched = 0
    with pq.ParquetWriter(out, old.schema_arrow.with_metadata(None), compression="zstd",
                          compression_level=3,  # DuckDB's level, which wrote the original
                          use_dictionary=dictionary, store_schema=False) as w:
        for g in range(meta.num_row_groups):
            table, n = patch(old.read_row_group(g).replace_schema_metadata(None), wkb, new.bounds)
            patched += n
            w.write_table(table, row_group_size=table.num_rows)
        w.add_key_value_metadata({**keys, b"patched": b"RANGE_ID 74328 geometry cut at 180 "
                                                      b"(SchmidtDSE/geo-workflows#1284)"})
    assert patched == 1, patched

    fresh = pq.ParquetFile(out)
    assert fresh.metadata.num_rows == meta.num_rows == 2297
    assert fresh.metadata.metadata[b"geo"] == meta.metadata[b"geo"]
    same = 0
    for g in range(meta.num_row_groups):
        a, b = old.read_row_group(g), fresh.read_row_group(g)
        assert a.schema.equals(b.schema), (a.schema, b.schema)
        differs = np.zeros(a.num_rows, bool)
        for name in a.column_names:
            for i, (x, y) in enumerate(zip(a[name], b[name])):
                if x != y:
                    differs[i] = True
                    assert name in ("geom", "geom_bbox"), (name, i)
        ids = a["RANGE_ID"].filter(pa.array(differs)).to_pylist()
        assert ids in ([], [RANGE_ID]), ids
        same += int((~differs).sum())
    assert same == 2296, same
    print(f"OK: {same} rows identical, 1 geometry replaced, {meta.num_row_groups} row groups, "
          f"{os.path.getsize(out)} bytes (was {os.path.getsize(published)})")


if __name__ == "__main__":
    main(*sys.argv[1:4])
