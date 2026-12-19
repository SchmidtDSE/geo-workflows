#!/usr/bin/env python3
"""Convert the ENCORE knowledge base zips (#1190) into parquet tables.

Usage: build_encore.py ENCORE_data.zip ENCORE_archive_data.zip OUT

Writes OUT/<edition>/<table>.parquet and OUT/<edition>/docs/<file> for the two editions
(knowledge-base-2026-05, knowledge-base-2023), and OUT/manifest.json listing every table with
its upstream file, row count and columns (name, type, upstream header). gen_stac.py writes the
STAC from the manifest.

The wide activity x service / activity x pressure matrices are written long, one row per pair,
every value kept. Ecosystem-service and pressure names are spelled slightly differently from file
to file upstream ("Water supply " / "Water supply", "Flood control" / "Flood mitigation services");
the long tables carry one spelling, the column header of the materiality-rating file, so the
tables join on it. Tables that spell a name differently keep the upstream spelling beside it.
Every mapping is explicit and asserted: an unmapped name stops the build.
"""
import io
import json
import re
import sys
import unicodedata
import zipfile
from pathlib import Path

import openpyxl
import pandas as pd

NEW = "knowledge-base-2026-05"
OLD = "knowledge-base-2023"
NEW_DIR = "Updated ENCORE knowledge base May 2026/"
OLD_DIR = "ENCORE_Datafiles/"

ACTIVITY = ["isic_unique_code", "isic_section", "isic_division", "isic_group", "isic_class", "isic_level"]

# Canonical ecosystem-service and pressure names: the headers of files 06 and 07.
ES_ALIASES = {
    "Water purification services": "Water purification",
    "Flood control": "Flood mitigation services",
    "Soil and sediment quality regulation": "Soil quality regulation",
    "Air filtration": "Air Filtration",
    # file 02 (definitions) spells them as SEEA EA does
    "Biomass provisioning services": "Biomass provisioning",
    "Genetic material services": "Genetic material",
    "Global climate regulation services": "Global climate regulation",
    "Rainfall pattern regulation services (at sub-continental scale)": "Rainfall pattern regulation",
    "Local (micro and meso) climate regulation services": "Local (micro and meso) climate regulation",
    "Air filtration services": "Air Filtration",
    "Soil quality regulation services": "Soil quality regulation",
    "Soil and sediment retention services": "Soil and sediment retention",
    "Water purification services (water quality amelioration)": "Water purification",
    "Water flow regulation services": "Water flow regulation",
    "Storm mitigation services": "Storm mitigation",
    "Noise attenuation services": "Noise attenuation",
    "Pollination services": "Pollination",
    "Biological control services": "Biological control",
    "Nursery population and habitat maintenance services": "Nursery population and habitat maintenance",
    "Recreation-related services": "Recreation related services",
}
PRESSURE_ALIASES = {
    "Emissions of toxic pollutants to water and soil": "Emissions of toxic soil and water pollutants",
    "Emissions of nutrient pollutants to water and soil": "Emissions of nutrient soil and water pollutants",
    "Area of Freshwater use": "Area of freshwater use",
    "Area of Seabed use": "Area of seabed use",
    "Emissions of Non-GHG air pollutants": "Emissions of non-GHG air pollutants",
    "Disturbances (e.g noise, light) - Light": "Disturbances (e.g noise, light)",
    "Disturbances (e.g noise, light) - Noise": "Disturbances (e.g noise, light)",
}


def clean(s):
    """Whitespace-normalise one cell; repair UTF-8 text that upstream saved as cp1252 mojibake."""
    if s is None or (isinstance(s, float) and pd.isna(s)):
        return None
    if isinstance(s, float) and s.is_integer():
        return int(s)
    if not isinstance(s, str):
        return s
    if "â€" in s or "Ã" in s or "Â" in s:
        s = unmojibake(s)
    s = unicodedata.normalize("NFC", s.replace("\xa0", " ")).strip()
    return re.sub(r"[ \t]+", " ", s) or None


def _byte(ch):
    try:
        return ch.encode("cp1252")
    except UnicodeEncodeError:
        return ch.encode("latin-1")  # bytes cp1252 leaves undefined (0x81, 0x8d, 0x8f, 0x90, 0x9d) and 0xad


def unmojibake(s):
    """Undo UTF-8 text that was decoded as cp1252 ("MartÃ­nezâ€\x90GarcÃ­a" -> "Martínez‐García").

    Repairs each run of characters from the cp1252/latin-1 upper half separately, so a string that
    also holds genuine non-ASCII text is still repaired where it is broken; a run that does not
    decode as UTF-8 is left as it was."""
    def fix(m):
        try:
            return b"".join(_byte(ch) for ch in m.group()).decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            return m.group()
    # "Â " is a no-break space whose second byte was already turned into a plain space upstream.
    return MOJIBAKE_RUN.sub(fix, s).replace("\u00c2 ", " ")


MOJIBAKE_RUN = re.compile("[\u0080-\u00ff\u0152\u0153\u0160\u0161\u0178\u017d\u017e\u0192\u02c6\u02dc"
                          "\u2013\u2014\u2018-\u201e\u2020-\u2022\u2026\u2030\u2039\u203a\u20ac\u2122]{2,}")


def norm_name(s):
    s = clean(s)
    return None if s is None else s.rstrip("*").strip()


class Src:
    def __init__(self, path, prefix):
        self.z = zipfile.ZipFile(path)
        self.prefix = prefix

    def raw(self, name):
        return self.z.read(self.prefix + name)

    def csv(self, name, **kw):
        b = self.raw(name)
        for enc in ("utf-8-sig", "cp1252"):
            try:
                text = b.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        return pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False, **kw)

    def sheet(self, name, sheet):
        wb = openpyxl.load_workbook(io.BytesIO(self.raw(name)), read_only=True, data_only=True)
        return [list(r) for r in wb[sheet].iter_rows(values_only=True)]


def tidy(df):
    df = df.map(clean)
    return df.dropna(how="all").reset_index(drop=True)


def melt(df, id_cols, var, value, keep=()):
    long = df.melt(id_vars=list(id_cols) + list(keep), var_name=var, value_name=value)
    return long[list(id_cols) + [var, value] + list(keep)]


def activity_frame(df):
    a = df.iloc[:, :6].copy()
    a.columns = ACTIVITY
    return a


# File 07 gives four food-processing activities (C_10_101 to C_10_104) their ISIC group code and
# level "Group", where every other file gives the class code (C_10_101_1010) and level "Class".
# (isic_group, isic_class) names the same 271 activities in all six activity tables.
ACTIVITY_KEY = ["isic_group", "isic_class"]


def check_activity_key(df, n=271):
    key = df[ACTIVITY_KEY].fillna("")
    assert len(key.drop_duplicates()) == n, len(key.drop_duplicates())
    return set(map(tuple, key.drop_duplicates().values))


def wide_to_long(df, kind, aliases, canon, value, extra=()):
    a = activity_frame(df)
    rest = df.iloc[:, 6:]
    keep = {c: rest.pop(c) for c in extra if c in rest}
    names = {}
    for c in rest.columns:
        n = norm_name(c)
        n = aliases.get(n, n)
        assert canon is None or n in canon, (kind, c)
        names[c] = n
    rest = rest.rename(columns=names)
    w = pd.concat([a, rest], axis=1)
    for k, v in keep.items():
        w[k.lower()] = v.values
    out = melt(w, ACTIVITY, kind, value, keep=[k.lower() for k in keep])
    return tidy(out)


def detail_to_long(rows, kind, aliases, canon, sub_names):
    """Two-row header (name row 3, sub-header row 4) over blocks of varying width -> long."""
    head, sub, body = rows[2], rows[3], rows[4:]
    body = [r for r in body if any(c is not None for c in r[:6])]
    recs = []
    cur = None
    blocks = {}
    for j in range(6, len(head)):
        if head[j] is not None:
            n = norm_name(head[j])
            cur = aliases.get(n, n)
            assert canon is None or cur in canon, (kind, head[j])
            blocks[cur] = {}
        s = clean(sub[j])
        if s is None:
            continue
        col = sub_names[s]
        blocks[cur][col] = j
    for r in body:
        act = [clean(r[i]) for i in range(6)]
        for name, cols in blocks.items():
            rec = dict(zip(ACTIVITY, act))
            rec[kind] = name
            for col in sub_names.values():
                rec[col] = clean(r[cols[col]]) if col in cols else None
            recs.append(rec)
    df = pd.DataFrame(recs, dtype=object)
    if "score" in df:
        df["score"] = pd.to_numeric(df["score"].where(df["score"].map(lambda v: isinstance(v, (int, float)) or (isinstance(v, str) and v.isdigit()))), errors="coerce").astype("Int64")
    for c in df.columns:
        if c != "score":
            df[c] = df[c].map(lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) else str(v))
    return df


def sheet_table(rows, header_row, columns, first=0):
    hdr = rows[header_row]
    body = rows[header_row + 1:]
    df = pd.DataFrame([r[first:first + len(columns)] for r in body], columns=columns)
    return tidy(df.astype(object).where(df.notna(), None).map(lambda v: v if v is None or isinstance(v, (int, float)) else str(v)))


def snake(s):
    s = clean(s).lower()
    s = re.sub(r"[^a-z0-9]+", "_", s).strip("_")
    return s


def build_new(src, out, tables):
    T = {}
    d6 = src.csv("ENCORE files/06. Dependency mat ratings.csv")
    d7 = src.csv("ENCORE files/07. Pressure mat ratings.csv")
    ES = [norm_name(c) for c in d6.columns[6:]]
    PR = [norm_name(c) for c in d7.columns[6:]]
    assert len(ES) == 25 and len(PR) == 13, (len(ES), len(PR))
    esset, prset = set(ES), set(PR)

    T["dependency_links"] = ("03. Dependency links.csv", wide_to_long(
        src.csv("ENCORE files/03. Dependency links.csv"), "ecosystem_service", ES_ALIASES, esset, "link",
        extra=["References"]))
    T["pressure_links"] = ("05. Pressure links.csv", wide_to_long(
        src.csv("ENCORE files/05. Pressure links.csv"), "pressure", PRESSURE_ALIASES, prset, "link",
        extra=["References"]))
    T["dependency_materiality"] = ("06. Dependency mat ratings.csv", wide_to_long(
        d6, "ecosystem_service", ES_ALIASES, esset, "materiality"))
    T["pressure_materiality"] = ("07. Pressure mat ratings.csv", wide_to_long(
        d7, "pressure", PRESSURE_ALIASES, prset, "materiality"))
    keys = [check_activity_key(T[k][1]) for k in ("dependency_links", "pressure_links",
                                                    "dependency_materiality", "pressure_materiality")]

    T["dependency_materiality_detail"] = ("08. Dependency materiality detail.xlsx, sheet Dependency calculations",
        detail_to_long(src.sheet("ENCORE files/08. Dependency materiality detail.xlsx", "Dependency calculations"),
                       "ecosystem_service", ES_ALIASES, esset,
                       {"Loss of functionality": "loss_of_functionality", "Financial cost": "financial_cost",
                        "Score": "score", "Rating": "materiality", "MRIO category": "mrio_category",
                        # Water flow regulation alone is scored on four components (blended method).
                        "1.1 Reliance on water supply (MRIO category)": "water_supply_mrio_category",
                        "1.2 Reliance on flood control": "flood_control_loss_of_functionality",
                        "2.1 Financial cost of water supply": "water_supply_financial_cost",
                        "2.2 Financial cost of flood control": "flood_control_financial_cost"}))
    T["pressure_materiality_detail"] = ("09. Pressure materiality detail.xlsx, sheet Pressure materiality detail",
        detail_to_long(src.sheet("ENCORE files/09. Pressure materiality detail.xlsx", "Pressure materiality detail"),
                       "pressure", PRESSURE_ALIASES, prset,
                       {"Scale": "scale", "Typical magnitude": "typical_magnitude", "Score": "score",
                        "Rating": "materiality"}))
    keys += [check_activity_key(T[k][1]) for k in ("dependency_materiality_detail", "pressure_materiality_detail")]
    assert all(k == keys[0] for k in keys), "activity sets differ between files"

    # 02: ecosystem-service definitions, with category heading rows and footnotes.
    raw = src.csv("ENCORE files/02. Ecosystem services definitions.csv", header=None)
    recs, cat, l1 = [], None, None
    for a, b, c in raw.iloc[2:, :3].itertuples(index=False):
        a, b, c = clean(a), clean(b), clean(c)
        if a and not b and not c and a.endswith("services") and a.split()[0] in ("Provisioning", "Regulating", "Cultural"):
            cat = a
            continue
        if a and (a.startswith("Source:") or a.startswith("Note:")):
            continue
        if not (a or b or c):
            continue
        if a:
            l1 = a
        n = norm_name(l1)
        recs.append({"service_category": cat, "ecosystem_service": ES_ALIASES.get(n, n), "level_1_name": l1,
                     "level_2_name": b, "definition": c})
    es = pd.DataFrame(recs)
    assert set(es.ecosystem_service) == esset, set(es.ecosystem_service) ^ esset
    T["ecosystem_services"] = ("02. Ecosystem services definitions.csv", es)

    p = tidy(src.csv("ENCORE files/04. Pressure definitions.csv"))
    p.columns = ["upstream_name", "definition"]
    p = p[~p.upstream_name.fillna("").str.startswith("Source:")].dropna(subset=["upstream_name"])
    p.insert(0, "pressure", p.upstream_name.map(lambda n: PRESSURE_ALIASES.get(norm_name(n), norm_name(n))))
    assert set(p.pressure) == prset, set(p.pressure) ^ prset
    T["pressures"] = ("04. Pressure definitions.csv", p.reset_index(drop=True))

    c = tidy(src.csv("ENCORE files/10. Ecosystem components definitions.csv"))
    c.columns = ["ecosystem_component", "description"]
    T["ecosystem_components"] = ("10. Ecosystem components definitions.csv", c)

    e = tidy(src.csv("ENCORE files/11. Ecosystem services and ecosystem components.csv"))
    e.columns = ["upstream_name", "ecosystem_component", "rating", "ecosystem_type", "relevance",
                 "link_assessment", "justification"]
    e.insert(0, "ecosystem_service", e.upstream_name.map(lambda n: ES_ALIASES.get(norm_name(n), norm_name(n))))
    assert set(e.ecosystem_service) <= esset, set(e.ecosystem_service) - esset
    e["relevance"] = e.relevance.astype("Int64")
    T["ecosystem_service_components"] = ("11. Ecosystem services and ecosystem components.csv", e)

    m = tidy(src.csv("ENCORE files/12. Mechanisms of change in state definitions.csv"))
    m.columns = ["mechanism", "description"]
    T["mechanisms"] = ("12. Mechanisms of change in state definitions.csv", m)

    pm = tidy(src.csv("ENCORE files/13. Pressures to components.csv"))
    pm.columns = ["upstream_name", "mechanism", "ecosystem_component", "link_description", "timescale",
                  "direct_or_indirect", "spatial_characteristics", "reference", "long_reference", "article_link"]
    pm.insert(0, "pressure", pm.upstream_name.map(
        lambda n: None if norm_name(n) is None else PRESSURE_ALIASES.get(norm_name(n), norm_name(n))))
    assert set(pm.pressure.dropna()) <= prset, set(pm.pressure.dropna()) - prset
    T["pressure_mechanisms"] = ("13. Pressures to components.csv", pm)

    for f, k, side in (("15. Upstream links.csv", "upstream_links", "upstream"),
                       ("16. Downstream links.csv", "downstream_links", "downstream")):
        v = tidy(src.csv("ENCORE files/" + f))
        v.columns = ["isic_section", "isic_division", "isic_group_or_class", "isic_level",
                     "tier_1_activity", "tier_1_isic_level", "tier_2_activity", "tier_2_isic_level"]
        T[k] = (f, v)

    n = src.csv("ENCORE files/17. Explanatory notes.csv", header=None).iloc[2:, :3]
    n.columns = ["note_number", "subject", "note"]
    n = tidy(n)
    n["note_number"] = n.note_number.astype("Int64")
    T["explanatory_notes"] = ("17. Explanatory notes.csv", n)

    # Crosswalks
    for f, k in (("EXIOBASE - NACE Rev. 2 - ISIC Rev. 4 - ISIC Rev. 5.csv", "crosswalk_exiobase_nace_isic"),
                 ("ICB - NACE Rev. 2 - ISIC Rev. 4 - ISIC Rev. 5.csv", "crosswalk_icb_nace_isic"),
                 ("NACE Rev. 2 - NACE Rev. 2.1 - ISIC Rev. 4 - ISIC Rev. 5.csv", "crosswalk_nace2_nace21_isic")):
        x = tidy(src.csv("Crosswalk tables/" + f))
        x.columns = [CROSSWALK_COLS[snake(c)] for c in x.columns]
        T[k] = ("Crosswalk tables/" + f, x)
    x = tidy(src.csv("Crosswalk tables/List of impact drivers and list of pressures.csv"))
    x.columns = ["impact_driver_2018_2023", "pressure_2024", "notes"]
    x = x[~((x.impact_driver_2018_2023 == "Impact drivers") & (x.pressure_2024 == "Pressures"))].reset_index(drop=True)
    T["crosswalk_impact_drivers_pressures"] = ("Crosswalk tables/List of impact drivers and list of pressures.csv", x)
    rows = src.sheet("Crosswalk tables/Ecosystem services categorizations.xlsx", "ES Categorizations")
    x = sheet_table(rows, 1, ["number_2018_2023", "ecosystem_service_2018_2023", "number_2024",
                              "ecosystem_service_2024", "notes"])
    for col in ("number_2018_2023", "number_2024"):
        x[col] = pd.to_numeric(x[col]).astype("Int64")
    T["crosswalk_ecosystem_services"] = ("Crosswalk tables/Ecosystem services categorizations.xlsx", x)
    rows = src.sheet("Crosswalk tables/GICS - ENCORE production processes - ISIC .xlsx", "Crosswalk ISIC-NACE-GICS")
    x = sheet_table(rows, 0, ["nace_class", "gics_sector", "gics_sub_industry_code", "gics_sub_industry",
                              "production_process_2018_2023", "isic_unique_code", "isic_class", "isic_group",
                              "isic_division", "isic_section"])
    x["gics_sub_industry_code"] = pd.to_numeric(x.gics_sub_industry_code).astype("Int64")
    T["crosswalk_gics_isic"] = ("Crosswalk tables/GICS - ENCORE production processes - ISIC .xlsx", x)

    docs = ["01. Overview - IMPORTANT (READ ME).xlsx", "14. Note on value chain links.csv"]
    docs = [("ENCORE files/" + d) for d in docs] + [
        "Explanatory Note_June2024.pdf", "Frequently Asked Questions_June2024.pdf",
        "Summary of changes from July 2024 to May 2026.pdf", "Crosswalk tables/Guidance on crosswalks (READ ME).pdf"]
    write(out, NEW, T, src, docs, tables)


CROSSWALK_COLS = {
    "exiobase": "exiobase_sector",
    "icb_sector": "icb_sector",
    "coverage_of_icb_sector": "icb_sector_coverage",
    "nace_rev_2_class": "nace_2_class", "nace_2_class": "nace_2_class",
    "nace_rev_2_group": "nace_2_group", "nace_rev_2_division": "nace_2_division",
    "nace_section": "nace_2_section", "nace_2_section": "nace_2_section",
    "nace_rev_2_code": "nace_2_code",
    "nace_2_1_class": "nace_2_1_class", "nace_2_1_code": "nace_2_1_code",
    "isic_rev_4_class": "isic_4_class", "isic_rev_4_group": "isic_4_group",
    "isic_rev_4_division": "isic_4_division", "isic_rev_4_section": "isic_4_section",
    "isic_rev_4_unique_code": "isic_unique_code",
    "isic_rev_5_class": "isic_5_class", "isic_rev_5_group": "isic_5_group",
    "isic_rev_5_division": "isic_5_division", "isic_rev_5_section": "isic_5_section",
    "isic_rev_5_unique_code": "isic_5_unique_code",
}


def build_old(src, out, tables):
    T = {}
    rows = src.sheet("ENCORE dependencies database.xlsx", "ENCORE dependencies database")
    hdr = [clean(h) for h in rows[1]]
    df = pd.DataFrame(rows[2:], columns=hdr).map(clean).dropna(how="all")
    df.columns = ["sector", "subindustry", "process"] + hdr[3:-2] + ["references", "completeness"]
    T["dependency_links"] = ("ENCORE dependencies database.xlsx", tidy(melt(
        df, ["sector", "subindustry", "process"], "ecosystem_service", "link", keep=["references", "completeness"])))
    rows = src.sheet("ENCORE impacts database_Mar 2023.xlsx", "ENCORE impacts database")
    hdr = [clean(h) for h in rows[1]]
    df = pd.DataFrame(rows[2:], columns=hdr).map(clean).dropna(how="all")
    df.columns = ["sector", "subindustry", "process"] + hdr[3:-1] + ["references"]
    T["impact_links"] = ("ENCORE impacts database_Mar 2023.xlsx", tidy(melt(
        df, ["sector", "subindustry", "process"], "impact_driver", "link", keep=["references"])))
    rows = src.sheet("ENCORE impacts materiality_Detail_Mar 2023.xlsx", "Impacts materiality detail")
    head, sub = rows[0], rows[1]
    recs = []
    blocks, cur = {}, None
    for j in range(3, len(head)):
        if head[j] is not None:
            cur = clean(head[j]); blocks[cur] = {}
        if sub[j] is not None:
            blocks[cur][clean(sub[j]).lower()] = j
    for r in rows[2:]:
        if all(c is None for c in r[:3]):
            continue
        for name, cols in blocks.items():
            rec = {"sector": clean(r[0]), "subindustry": clean(r[1]), "process": clean(r[2]), "impact_driver": name}
            for k in ("frequency", "timeframe", "severity", "score", "rating"):
                v = clean(r[cols[k]])
                rec[k] = v if k == "score" else (None if v is None else str(v))
            rec["materiality"] = rec.pop("rating")
            recs.append(rec)
    d = pd.DataFrame(recs)
    d["score"] = pd.to_numeric(d.score, errors="coerce").astype("Int64")
    T["impact_materiality_detail"] = ("ENCORE impacts materiality_Detail_Mar 2023.xlsx", d)

    def csvt(f, cols):
        x = tidy(src.csv(f))
        assert len(x.columns) == len(cols), (f, list(x.columns))
        x.columns = cols
        return (f, x)
    T["dependency_materiality"] = csvt("ENCORE dependency materialities.csv",
                                       ["process", "ecosystem_service", "materiality", "justification"])
    T["impact_materiality"] = csvt("ENCORE impacts materiality_Mar 2023_Transposed.csv",
                                   ["sector", "subindustry", "process", "impact_driver", "materiality"])
    T["processes"] = csvt("sectors_subindustries_and_processes.csv", ["sector", "subindustry", "process"])
    T["ecosystem_services"] = csvt("ecosystem_services.csv", ["ecosystem_service", "description", "category",
                                                              "category_description"])
    T["benefits"] = csvt("benefits.csv", ["ecosystem_service", "benefit"])
    T["assets"] = csvt("assets.csv", ["asset", "description", "data_needs"])
    T["ecosystem_service_assets"] = csvt("ecosystem_services_assets_join.csv",
                                         ["ecosystem_service", "asset", "importance", "justification"])
    T["drivers"] = csvt("drivers of environmental change.csv", ["driver", "description", "data_needs"])
    T["asset_drivers"] = csvt("assets_driver_of_environmental_change_join.csv",
                              ["ecosystem_service", "asset", "driver", "influence", "justification",
                               "likely_response", "effect_on_variability", "human_or_natural",
                               "timescale", "spatial_characteristics"])
    T["impact_drivers"] = csvt("impact_drivers.csv", ["impact_driver", "description"])
    write(out, OLD, T, src, ["IMPORTANT - READ ME.txt"], tables)


def write(out, edition, T, src, docs, tables):
    d = Path(out) / edition
    (d / "docs").mkdir(parents=True, exist_ok=True)
    for key, (source, df) in T.items():
        for c in df.columns:
            if df[c].dtype == object:
                df[c] = df[c].astype("string")
        df.to_parquet(d / f"{key}.parquet", index=False, compression="zstd")
        tables.append({"edition": edition, "table": key, "source": source, "rows": len(df),
                       "columns": [[c, str(df[c].dtype)] for c in df.columns]})
    for f in docs:
        name = f.split("/")[-1]
        (d / "docs" / name).write_bytes(src.raw(f))
        tables.append({"edition": edition, "doc": f"docs/{name}", "source": f})


def main(new_zip, old_zip, out):
    tables = []
    build_new(Src(new_zip, NEW_DIR), out, tables)
    build_old(Src(old_zip, OLD_DIR), out, tables)
    Path(out, "manifest.json").write_text(json.dumps(tables, indent=1) + "\n")
    for t in tables:
        if "table" in t:
            print(f"{t['edition']:24s} {t['table']:36s} {t['rows']:7d}")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
