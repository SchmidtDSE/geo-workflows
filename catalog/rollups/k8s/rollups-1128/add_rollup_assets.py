"""Add the coarse rollup assets to their LIVE collections (#1128).

Edits each collection in place: one or two rollup assets, the dictionary entries for
columns the collection does not yet describe, and `updated`. Nothing else is touched.
Usage: add_rollup_assets.py <collection-key> <collection.json>   (rewritten in place)
Keys: flood nwi nlcd wdpa landmark ebsa carbon population ship-density
"""
import json
import sys
from datetime import datetime, timezone

S3 = "https://s3-west.nrp-nautilus.io/"
CREATED = "2026-12-08T00:00:00Z"
PARQUET = "application/vnd.apache.parquet"


def h(res):
    return {"name": f"h{res}", "type": "uint64", "description": f"H3 cell ID at resolution {res}."}


H0 = {"name": "h0", "type": "int64", "description": "H3 cell ID at resolution 0; hive partition key."}


def n_cells(native, parent, verb):
    per = 7 ** (native - parent)
    return {"name": f"n_h{native}", "type": "int32",
            "description": (f"Number of resolution {native} cells inside the resolution {parent} "
                            f"cell that {verb}. A resolution {parent} cell holds about {per} "
                            f"resolution {native} cells.")}


COVERED_KM2 = {"name": "covered_km2", "type": "double",
               "description": ("Area of the cell covered by the group, in km². A partly covered "
                               "finer cell counts by the share of its area that is covered, and "
                               "overlapping features are counted once.")}
COVERED_SHARE = {"name": "covered_share", "type": "double",
                 "description": ("Share of the cell's area covered by the group, from just above "
                                 "0 to 1: covered_km2 divided by the cell's area.")}


def asset(glob, title, desc, native, cols, partitioning="h0"):
    return {"href": S3 + glob, "type": PARQUET, "title": title, "roles": ["data"],
            "description": desc, "h3:native_resolution": native, "h3:parent_resolutions": [0],
            "table:storage_options": {"partitioning": partitioning}, "created": CREATED,
            "table:columns": [{"name": c["name"], "type": c["type"]} for c in cols]}


def coverage_sql(glob, cell, where, extra=""):
    return ("```sql\n"
            f"-- area covered{extra} inside a set of resolution {cell[1:]} cells, in km²\n"
            "SELECT SUM(r.covered_km2)\n"
            f"FROM read_parquet('s3://{glob}') r\n"
            f"SEMI JOIN <your {cell} cells> m ON r.{cell} = m.{cell} AND r.h0 = m.h0\n"
            f"WHERE {where}\n"
            "```")


SPECS = {}

# ---- FEMA flood hazard ------------------------------------------------------
g = "public-hazard/flood-hazard/rollup-h8/h0=*/data_0.parquet"
zone = {"name": "zone_group", "type": "string",
        "description": ("Flood zone group the row covers. Values: each FEMA flood zone code as in "
                        "FLD_ZONE (A, A99, AE, AH, AO, AREA NOT INCLUDED, D, OPEN WATER, V, VE, X); "
                        "SFHA=all Special Flood Hazard Areas, the 1%-annual-chance zones mapped "
                        "with SFHA_TF = 'T'; All=every mapped flood zone polygon."),
        "values": ["A", "A99", "AE", "AH", "AO", "AREA NOT INCLUDED", "All", "D", "OPEN WATER",
                   "SFHA", "V", "VE", "X"]}
cols = [h(8), zone, n_cells(10, 8, "the group touches"), COVERED_KM2, COVERED_SHARE, H0]
SPECS["flood"] = {"flood-hazard-rollup-h8": asset(
    g, "Flood hazard zones - rollup to H3 resolution 8",
    "Flood hazard zone coverage summarised to H3 resolution 8 (about 0.74 km²), built from the "
    "resolution 10 hex asset. One row per (cell, zone_group): the area of the cell in each FEMA "
    "flood zone, in all Special Flood Hazard Areas together (SFHA), and in any mapped zone (All). "
    "Groups overlap, so filter to one zone_group before adding rows up. Cells with no mapped "
    "zone have no rows.\n\n" + coverage_sql(g, "h8", "r.zone_group = 'SFHA'", " by SFHA"),
    8, cols)}

# ---- NWI wetlands -----------------------------------------------------------
g = "public-wetlands/nwi-v2/rollup-h8/h0=*/data_0.parquet"
wet = {"name": "wetland_group", "type": "string",
       "description": ("Wetland group the row covers. Values: each WETLAND_TYPE as in the source "
                       "(including its few misspelt values 'Lakes' and 'RIverine'); "
                       "Vegetated=Freshwater Emergent Wetland, Freshwater Forested/Shrub Wetland "
                       "and Estuarine and Marine Wetland together; All=every NWI feature, "
                       "deepwater and open water included."),
       "values": ["All", "Estuarine and Marine Deepwater", "Estuarine and Marine Wetland",
                  "Freshwater Emergent Wetland", "Freshwater Forested/Shrub Wetland",
                  "Freshwater Pond", "Lake", "Lakes", "Other", "RIverine", "Riverine",
                  "Vegetated"]}
cols = [h(8), wet, n_cells(10, 8, "the group touches"), COVERED_KM2, COVERED_SHARE, H0]
SPECS["nwi"] = {"nwi-rollup-h8": asset(
    g, "Wetlands - rollup to H3 resolution 8",
    "Wetland coverage summarised to H3 resolution 8 (about 0.74 km²), built from the resolution "
    "10 hex asset with each finer cell's cover_frac. One row per (cell, wetland_group): the area "
    "of the cell in each wetland type, in vegetated wetlands together (Vegetated), and in any "
    "NWI feature (All). Groups overlap, so filter to one wetland_group before adding rows up. "
    "Cells with no wetland have no rows.\n\n"
    + coverage_sql(g, "h8", "r.wetland_group = 'Vegetated'", " by vegetated wetland"),
    8, cols)}

# ---- Annual NLCD ------------------------------------------------------------
g = "public-land-cover/nlcd/rollup-h8/year=*/h0=*/data_0.parquet"
cols = [h(8), {"name": "nlcd", "type": "int32"}, n_cells(10, 8, "hold the class"),
        COVERED_KM2, COVERED_SHARE, H0, {"name": "year", "type": "int64"}]
SPECS["nlcd"] = {"nlcd-rollup-h8": asset(
    g, "Land cover classes - rollup to H3 resolution 8",
    "Land cover class areas summarised to H3 resolution 8 (about 0.74 km²) for every map year, "
    "built from the resolution 10 class-fraction asset. One row per (year, cell, class): the "
    "area of the cell in that class. Within a year a cell's class shares add up to 1, or less "
    "where the cell reaches past the mapped area. Filter on year first; year and h0 are the "
    "partition keys.\n\n"
    "```sql\n"
    "-- forest share (classes 41-43) of a set of resolution 8 cells in 2024\n"
    "SELECT SUM(r.covered_km2) FILTER (WHERE r.nlcd IN (41, 42, 43)) / SUM(r.covered_km2)\n"
    f"FROM read_parquet('s3://{g}', hive_partitioning = true) r\n"
    "SEMI JOIN <your h8 cells> m ON r.h8 = m.h8 AND r.h0 = m.h0\n"
    "WHERE r.year = 2024\n"
    "```",
    8, cols, partitioning=["year", "h0"])}

# ---- WDPA -------------------------------------------------------------------
prot = {"name": "protection", "type": "string",
        "description": ("Protection level the row covers, over designated, inscribed and "
                        "established sites (proposed sites are left out). Values: "
                        "any=every such site; strong=IUCN category Ia, Ib, II, III or IV, or "
                        "wholly no-take (NO_TAKE 'All'); no-take=wholly no-take sites."),
        "values": ["any", "no-take", "strong"]}
realm = {"name": "realm_group", "type": "string",
         "description": ("Realm the row covers. Values: all=every site; marine=sites whose REALM "
                         "is Marine or Coastal."),
         "values": ["all", "marine"]}
wdpa = {}
for res in (8, 6):
    g = f"public-wdpa/wdpa/rollup-h{res}/h0=*/data_0.parquet"
    km2 = {8: "0.74", 6: "36"}[res]
    cols = [h(res), prot, realm, n_cells(9, res, "the group touches"), COVERED_KM2,
            COVERED_SHARE, H0]
    wdpa[f"wdpa-rollup-h{res}"] = asset(
        g, f"Protected area coverage - rollup to H3 resolution {res}",
        f"Protected area coverage summarised to H3 resolution {res} (about {km2} km²), built from "
        "the resolution 9 hex asset with each finer cell's cover_frac, overlapping sites counted "
        "once. One row per (cell, protection, realm_group). Groups overlap (strong sites are "
        "also in any), so filter to one protection and one realm_group before adding rows up. "
        "Cells with no protected area have no rows.\n\n"
        + coverage_sql(g, f"h{res}", "r.protection = 'strong' AND r.realm_group = 'all'",
                       " by strongly protected areas"),
        res, cols)
SPECS["wdpa"] = wdpa

# ---- LandMark indigenous and community lands ---------------------------------
g = "public-indigenous/landmark/iplc-poly/rollup-h8/h0=*/data_0.parquet"
cols = [h(8), n_cells(10, 8, "any mapped land touches"), COVERED_KM2, COVERED_SHARE, H0]
SPECS["landmark"] = {"iplc-poly-rollup-h8": asset(
    g, "Indigenous and community lands - rollup to H3 resolution 8",
    "Coverage of Indigenous and community lands summarised to H3 resolution 8 (about 0.74 km²), "
    "built from the resolution 10 hex asset. One row per cell: the area covered by any mapped "
    "land, overlapping lands counted once. Cells with no mapped land have no rows.\n\n"
    + coverage_sql(g, "h8", "TRUE", " by mapped lands").replace("WHERE TRUE\n", ""),
    8, cols)}

# ---- EBSA ---------------------------------------------------------------------
g = "public-high-seas/ebsa-2023/rollup-h6/h0=*/data_0.parquet"
cols = [h(6), {"name": "GLOBAL_ID", "type": "string"}, n_cells(8, 6, "the area touches"),
        COVERED_KM2, COVERED_SHARE, H0]
SPECS["ebsa"] = {"ebsa-2023-rollup-h6": asset(
    g, "EBSA coverage - rollup to H3 resolution 6",
    "Coverage of each Ecologically or Biologically Significant Marine Area summarised to H3 "
    "resolution 6 (about 36 km²), built from the resolution 8 hex asset. One row per "
    "(cell, GLOBAL_ID). Areas can overlap, so the rows of one cell can add up to more than the "
    "cell; for a union across areas, use the resolution 8 hex asset. Cells outside every area "
    "have no rows.\n\n"
    "```sql\n"
    "-- area of one EBSA inside a set of resolution 6 cells\n"
    "SELECT SUM(r.covered_km2)\n"
    f"FROM read_parquet('s3://{g}') r\n"
    "SEMI JOIN <your h6 cells> m ON r.h6 = m.h6 AND r.h0 = m.h0\n"
    "WHERE r.GLOBAL_ID = 'WC_13'\n"
    "```",
    6, cols)}

# ---- Carbon -------------------------------------------------------------------
g = "public-carbon/rollup-h8/h0=*/data_0.parquet"
pool = {"name": "pool", "type": "string",
        "description": ("Carbon pool. Values: irrecoverable=carbon that, if lost, could not be "
                        "recovered by 2050; vulnerable=carbon likely released by a typical land "
                        "conversion; manageable=carbon that land management can affect. The "
                        "pools are nested (manageable holds vulnerable, which holds "
                        "irrecoverable), so they do not add up."),
        "values": ["irrecoverable", "manageable", "vulnerable"]}
year = {"name": "year", "type": "int32",
        "description": ("Map year of the pool. Valid values: 2010=2010 map (vulnerable and "
                        "manageable), 2018=2018 map (all pools), 2022=2022 map (irrecoverable), "
                        "2023=2023 map (irrecoverable), 2024=2024 map (all pools)."),
        "values": [2010, 2018, 2022, 2023, 2024]}
cols = [h(8), pool, year, {"name": "carbon", "type": "double"},
        n_cells(9, 8, "were summed"), H0]
SPECS["carbon"] = {"carbon-rollup-h8": asset(
    g, "Carbon pools - rollup to H3 resolution 8",
    "Every carbon pool and map year summed to H3 resolution 8 (about 0.74 km²) in one table, "
    "built from the resolution 9 hex assets. One row per (cell, pool, year), with carbon the "
    "total stock of the cell in Mg C. Filter to one pool and one year before adding rows up.\n\n"
    "```sql\n"
    "-- irrecoverable carbon in a set of resolution 8 cells, 2024, in Mg C\n"
    "SELECT SUM(r.carbon)\n"
    f"FROM read_parquet('s3://{g}') r\n"
    "SEMI JOIN <your h8 cells> m ON r.h8 = m.h8 AND r.h0 = m.h0\n"
    "WHERE r.pool = 'irrecoverable' AND r.year = 2024\n"
    "```",
    8, cols)}

# ---- Population -----------------------------------------------------------------
g = "public-population/ghs-pop-2020/rollup-h8/h0=*/data_0.parquet"
cols = [h(8), {"name": "population", "type": "double"}, n_cells(9, 8, "were summed"), H0]
SPECS["population"] = {"ghs-pop-2020-rollup-h8": asset(
    g, "Population 2020 - rollup to H3 resolution 8",
    "Population summed to H3 resolution 8 (about 0.74 km²), built from the resolution 9 hex "
    "asset. One row per cell, with population the estimated number of people in the cell; rows "
    "add up directly.\n\n"
    "```sql\n"
    "-- people in a set of resolution 8 cells\n"
    "SELECT SUM(r.population)\n"
    f"FROM read_parquet('s3://{g}') r\n"
    "SEMI JOIN <your h8 cells> m ON r.h8 = m.h8 AND r.h0 = m.h0\n"
    "```",
    8, cols)}

# ---- Ship density ---------------------------------------------------------------
g = "public-high-seas/ship-density/rollup-h6/h0=*/data_0.parquet"
vt = {"name": "vessel_type", "type": "string",
      "description": ("Vessel group of the layer. Values: global=all vessels; "
                      "commercial=commercial shipping; fishing=fishing vessels; "
                      "passenger=passenger vessels; oil-gas=oil and gas vessels; "
                      "leisure=leisure vessels. global is its own layer, so filter to one "
                      "group before adding rows up."),
      "values": ["commercial", "fishing", "global", "leisure", "oil-gas", "passenger"]}
cols = [h(6), vt, {"name": "ais_positions", "type": "double"},
        n_cells(8, 6, "were summed"), H0]
SPECS["ship-density"] = {"ship-density-rollup-h6": asset(
    g, "Ship density - rollup to H3 resolution 6",
    "Every vessel layer summed to H3 resolution 6 (about 36 km²) in one table, built from the "
    "resolution 8 hex assets. One row per (cell, vessel_type), with ais_positions the number "
    "of AIS positions reported in the cell. Filter to one vessel_type before adding rows up.\n\n"
    "```sql\n"
    "-- fishing vessel AIS positions in a set of resolution 6 cells\n"
    "SELECT SUM(r.ais_positions)\n"
    f"FROM read_parquet('s3://{g}') r\n"
    "SEMI JOIN <your h6 cells> m ON r.h6 = m.h6 AND r.h0 = m.h0\n"
    "WHERE r.vessel_type = 'fishing'\n"
    "```",
    6, cols)}

# Dictionary entries per collection: every column of its new assets.
DICT = {
    "flood": [h(8), zone, n_cells(10, 8, "the group touches"), COVERED_KM2, COVERED_SHARE, H0],
    "nwi": [h(8), wet, n_cells(10, 8, "the group touches"), COVERED_KM2, COVERED_SHARE, H0],
    "nlcd": [h(8), n_cells(10, 8, "hold the class"), COVERED_KM2, COVERED_SHARE, H0],
    "wdpa": [h(8), h(6), prot, realm, n_cells(9, 8, "the group touches").copy(),
             COVERED_KM2, COVERED_SHARE, H0],
    "landmark": [h(8), n_cells(10, 8, "any mapped land touches"), COVERED_KM2,
                 COVERED_SHARE, H0],
    "ebsa": [h(6), n_cells(8, 6, "the area touches"), COVERED_KM2, COVERED_SHARE, H0],
    "carbon": [h(8), pool, year, n_cells(9, 8, "were summed"), H0],
    "population": [h(8), n_cells(9, 8, "were summed"), H0],
    "ship-density": [h(6), vt, n_cells(8, 6, "were summed"), H0],
}
# n_h9 on WDPA serves the resolution 8 and 6 rollups: keep its text resolution-neutral.
DICT["wdpa"][4]["description"] = ("Number of resolution 9 cells inside the rollup cell that the "
                                  "group touches. A resolution 8 cell holds about 7 and a "
                                  "resolution 6 cell about 343 resolution 9 cells.")

# Dictionary names that only the rollup assets carry. A parquet asset with no table:columns
# of its own is read as declaring the whole dictionary, so such an asset is first pinned to
# the dictionary as it stood before these names were added.
ROLLUP_ONLY = {
    "flood": {"zone_group", "n_h10", "covered_km2", "covered_share"},
    "nwi": {"wetland_group", "n_h10", "covered_km2", "covered_share"},
    "nlcd": {"n_h10", "covered_km2", "covered_share"},
    "wdpa": {"h6", "protection", "realm_group", "n_h9", "covered_km2", "covered_share"},
    "landmark": {"n_h10", "covered_km2", "covered_share"},
    "ebsa": {"n_h8", "covered_km2", "covered_share"},
    "carbon": {"pool", "year", "n_h9"},
    "population": {"n_h9"},
    "ship-density": {"vessel_type", "n_h8"},
}

if __name__ == "__main__":
    key, path = sys.argv[1], sys.argv[2]
    c = json.load(open(path))
    for k, a in c["assets"].items():
        if k not in SPECS[key] and "parquet" in a.get("type", "") and not a.get("table:columns"):
            a["table:columns"] = [{"name": col["name"], "type": col["type"]}
                                  for col in c.get("table:columns", [])
                                  if col["name"] not in ROLLUP_ONLY[key]]
    c["assets"].update(SPECS[key])
    dcols = c.setdefault("table:columns", [])
    names = {col["name"] for col in dcols}
    for col in DICT[key]:
        if col["name"] not in names:
            dcols.append(col)
            names.add(col["name"])
    c["updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    json.dump(c, open(path, "w"), indent=2, ensure_ascii=False)
    print(f"{key}: added {', '.join(SPECS[key])}")
