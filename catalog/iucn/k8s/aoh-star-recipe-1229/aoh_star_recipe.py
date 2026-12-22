#!/usr/bin/env python3
"""Add the area of habitat and STAR recipe to the live IUCN range and taxonomy collections.

usage: aoh_star_recipe.py ranges|taxonomy collection.json README.md

Appends an "Area of habitat and STAR" section to the collection description and the README,
and sets `updated`. The ranges README also carries a worked query: verify-stac.py refuses an
inline cell-area formula in a STAC description (#389). Idempotent: a file already carrying the
section's heading is left as it is.
"""
import datetime
import json
import sys

HEADING = "## Area of habitat and STAR"

AOH_SQL = """```sql
-- area of habitat of one species (here Ateles chamek, sis_taxon_id 41547)
WITH h0s AS (SELECT DISTINCT h0 FROM read_parquet('s3://public-iucn/iucn-ranges-2025/species-h0-index.parquet') WHERE id_no = 41547),
src AS (SELECT native_res, h8, h6, h5 FROM read_parquet('s3://public-iucn/iucn-ranges-2025/hex/h0=*/data_0.parquet', hive_partitioning = true)
        WHERE h0 IN (SELECT h0 FROM h0s) AND id_no = 41547 AND presence IN (1, 2) AND origin IN (1, 2)),
nr AS (SELECT CASE WHEN min(native_res) >= 8 THEN 8 WHEN min(native_res) >= 6 THEN 6 ELSE 5 END AS r FROM src),
rng AS (SELECT DISTINCT CASE (SELECT r FROM nr) WHEN 8 THEN h8 WHEN 6 THEN h6 ELSE h5 END AS cell FROM src),
tx AS (SELECT habitat_codes,
              nullif(try_cast(elevation_lower_m AS DOUBLE), 'NaN'::DOUBLE) AS lo,
              nullif(try_cast(elevation_upper_m AS DOUBLE), 'NaN'::DOUBLE) AS hi
       FROM read_parquet('s3://public-iucn/taxonomy/iucn-taxonomy.parquet') WHERE sis_taxon_id = 41547),
cls AS (SELECT DISTINCT habitat_class FROM read_parquet('s3://public-iucn/lumbierres-habitat-2021/crosswalk.parquet')
        WHERE iucn_habitat_code IN (SELECT unnest(habitat_codes) FROM tx)),
hab AS (SELECT h9, h0, sum(frac) AS s FROM read_parquet('s3://public-iucn/lumbierres-habitat-2021/fractions/hex/h0=*/data_0.parquet', hive_partitioning = true)
        WHERE h0 IN (SELECT h0 FROM h0s) AND h3_cell_to_parent(h8, (SELECT r FROM nr)) IN (SELECT cell FROM rng)
          AND habitat_class IN (SELECT habitat_class FROM cls) GROUP BY h9, h0),
dem AS (SELECT h9, h0, elevation FROM read_parquet('s3://public-dem/copernicus-glo90/hex/h0=*/data_0.parquet', hive_partitioning = true)
        WHERE h0 IN (SELECT h0 FROM h0s) AND h3_cell_to_parent(h8, (SELECT r FROM nr)) IN (SELECT cell FROM rng))
SELECT (SELECT sum(h3_cell_area(cell, 'km^2')) FROM rng) AS range_km2,
       sum(hab.s * h3_cell_area(hab.h9, 'km^2')) FILTER (WHERE d.elevation IS NULL
           OR ((SELECT lo FROM tx) IS NULL OR d.elevation >= (SELECT lo FROM tx))
          AND ((SELECT hi FROM tx) IS NULL OR d.elevation <= (SELECT hi FROM tx))) AS aoh_km2
FROM hab LEFT JOIN dem d USING (h9, h0)
```"""

STAR_TEXT = (
    "The STAR threat abatement score (Mair et al. 2021) of a place is the sum, over species, of "
    "100 × the species' Red List weight (NT 1, VU 2, EN 3, CR 4; LC and DD 0) × the share of the species' "
    "global area of habitat that lies in the place. The area in the place comes from the same query with "
    "`rng` restricted to the place's cells. The global area of habitat is the heavy step: a species with a "
    "continental range covers tens of millions of resolution 9 cells (Ateles chamek: 2.3 million km² of habitat), "
    "so summing a place over many wide-ranging species is too heavy for an interactive query. For an interactive "
    "answer, compute the area of habitat for a few named species, or use each species' share of its range in "
    "the place in place of its share of habitat and say that it is a range-based approximation. "
    "STAR also divides each species' score among its threats in proportion to the decline each causes, "
    "from the scope and severity in the taxonomy collection's threats table. This is a reproduction of the "
    "published method from Red List data under the Red List's non-commercial terms, not the official STAR "
    "layer distributed through IBAT."
)

RANGES_METHOD = (
    "Area of habitat (Brooks et al. 2019) is the part of a species' range that holds its habitat at a suitable "
    "elevation. It is computed at H3 resolution 9 from four collections: this range hex (rows with presence 1 or 2 "
    "and origin 1 or 2), the species' `habitat_codes`, `elevation_lower_m` and `elevation_upper_m` in `iucn/taxonomy`, "
    "the habitat crosswalk and class-fraction table of `iucn/lumbierres-habitat-2021`, and the mean elevation of "
    "`dem/copernicus-glo90`. A range cell counts the share of its area in habitat classes that the crosswalk matches "
    "to the species' habitat codes, where the cell's mean elevation lies within the species' limits; a missing limit "
    "means no limit. Seasonal ranges of migratory species are combined. Range cells are matched to the resolution 9 "
    "cells through the habitat table's `h8` column and the species' coarsest native resolution, and "
    "`species-h0-index.parquet` limits the read to the species' partitions."
)

# The collection description carries the method in words: verify-stac.py refuses an inline
# cell-area formula in STAC (#389). The README carries the worked query.
RANGES_SECTION = f"""{HEADING}

{RANGES_METHOD} The README gives a worked query for one species.

{STAR_TEXT}
"""

RANGES_README_SECTION = f"""{HEADING}

{RANGES_METHOD}

{AOH_SQL}

{STAR_TEXT}
"""

TAXONOMY_SECTION = f"""{HEADING}

This table supplies the species inputs for area of habitat and for the STAR threat abatement score: `habitat_codes` (matched to habitat map classes through the `iucn/lumbierres-habitat-2021` crosswalk), `elevation_lower_m` and `elevation_upper_m` (stored as text, where `nan` means no limit), and `latest_category_code`, which gives the STAR weight (NT 1, VU 2, EN 3, CR 4; LC and DD 0). The `iucn/iucn-ranges-2025` collection gives the method, and its README a worked query. Join on `sis_taxon_id`, which is `id_no` in the range tables. The threats table gives each threat's scope and severity, which STAR uses to divide a species' score among its threats.
"""


def append(text, section):
    if HEADING in text:
        return text
    return text.rstrip("\n") + "\n\n" + section


def main(which, coll_path, readme_path):
    section = {"ranges": RANGES_SECTION, "taxonomy": TAXONOMY_SECTION}[which]
    readme_section = {"ranges": RANGES_README_SECTION, "taxonomy": TAXONOMY_SECTION}[which]
    d = json.load(open(coll_path))
    d["description"] = append(d["description"], section).rstrip("\n")
    d["updated"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    json.dump(d, open(coll_path, "w"), indent=2)
    readme = open(readme_path).read()
    if HEADING not in readme:
        i = readme.find("## Provenance")
        i = len(readme) if i < 0 else i
        readme = readme[:i].rstrip("\n") + "\n\n" + readme_section + "\n" + readme[i:]
    open(readme_path, "w").write(readme)


if __name__ == "__main__":
    main(*sys.argv[1:4])
