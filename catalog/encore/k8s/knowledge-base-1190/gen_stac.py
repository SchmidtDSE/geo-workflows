#!/usr/bin/env python3
"""STAC for the ENCORE knowledge base (#1190): the collections encore/knowledge-base-2026-05 and
encore/knowledge-base-2023, the new public-encore bucket node, their READMEs, and the root
catalog with one child link added.

Usage: gen_stac.py WORK OUT

WORK holds:
  out/manifest.json, out/<edition>/...   written by build_encore.py
  provenance.json                        written by the stage job: the two staged zips' size and sha256
  root.json                              the live root catalog
OUT receives catalog.json, README.md, root.json and <edition>/{collection.json, README.md}.
Counts, column types and distinct values are read from the parquet here, never typed in.
"""
import datetime as dt
import hashlib
import json
import sys
from pathlib import Path
from urllib.parse import quote

import pandas as pd

BUCKET = "public-encore"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
SITE = "https://encorenature.org/en"
METHOD = "https://encorenature.org/en/data-and-methodology/methodology"
DATA_PAGE = "https://encorenature.org/en/data-and-methodology/data"
LEGAL = "https://encorenature.org/en/legal"
DOI = "10.34892/dz3x-y059"
DOWNLOADED = "December 2026"

MAT = ("VH=Very high, H=High, M=Medium, L=Low, VL=Very low, N/A=not applicable (no link between the "
       "activity and this ecosystem service or pressure), ND=no data (a link is expected but there was "
       "not enough evidence to establish or rate it)")

ACT = {
    "isic_unique_code": "ENCORE's code for the economic activity, built from the ISIC Rev. 4 hierarchy (section letter, "
                        "division, group, class), for example A_1_14_141 for raising of cattle and buffaloes. It is not "
                        "unique on its own: the nine electricity activities ENCORE splits out of ISIC class 3510 "
                        "(fossil fuels, nuclear, hydropower and so on) all carry D_35_351. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_section": "ISIC Rev. 4 section of the economic activity. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_division": "ISIC Rev. 4 division of the economic activity. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_group": "ISIC Rev. 4 group of the economic activity. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_class": "ISIC Rev. 4 class of the economic activity, or ENCORE's subdivision of it (the electricity "
                  "activities). Empty where the activity is assessed at group level. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_level": "ISIC level at which ENCORE assessed the activity: Group or Class (written 'ISIC Group' and "
                  "'ISIC Class' in the value chain tables).",
}

NEW_COLS = {
    **ACT,
    "ecosystem_service": "Ecosystem service, one of the 25 ENCORE uses (based on the UN SEEA Ecosystem Accounting, "
                         "level 1). Spelled as in ENCORE's dependency materiality file in every table here, so the "
                         "tables join on it; upstream spells a few names differently from file to file.",
    "pressure": "Pressure on nature, one of the 13 ENCORE uses (based on the Natural Capital Protocol). Spelled as in "
                "ENCORE's pressure materiality file in every table here, so the tables join on it. Empty in "
                "pressure_mechanisms for natural hazards that no pressure links to.",
    "upstream_name": "The ecosystem service or pressure name exactly as this table's upstream file spells it, where it "
                     "may differ from the harmonised name beside it.",
    "link": "ENCORE's description of how the economic activity depends on the ecosystem service, or how it "
            "creates the pressure. N/A where there is no link, ND where a link is expected but there was not "
            "enough evidence to describe it.",
    "references": "Sources ENCORE cites for the activity's links, as one text field. It is the same on every row of an activity.",
    "materiality": "Materiality rating of the dependency or pressure. Values: " + MAT + ".",
    "loss_of_functionality": "Dependency rating component: how much the activity would lose if the service were "
                             "disrupted. Limited, Moderate or Severe (scores 1 to 3), or N/A, ND. Empty for water flow "
                             "regulation, which uses the four columns below instead, and for the cultural services, "
                             "which are rated Very high by rule.",
    "financial_cost": "Dependency rating component: the cost to the activity of adapting to a disruption of the "
                      "service. Low, Moderate or Severe (scores 1 to 3), or N/A, ND.",
    "score": "Sum of the component scores behind the materiality rating: 2 to 6 for most dependencies (2 VL, 3 L, "
             "4 M, 5 H, 6 VH); 4 to 12 for pressures, with magnitude weighted three times output size (4 VL, 5-6 L, "
             "7-8 M, 9-10 H, 11-12 VH). Water flow regulation sums four components. Empty where upstream gives "
             "N/A, ND or only a rating.",
    "mrio_category": "For the services rated with ENCORE's blended method (biomass provisioning, soil quality "
                     "regulation, pollination): the activity's reliance on the service, set from quantitative "
                     "indicators in the EE-MRIO input-output database, which fixes the loss of functionality score. "
                     "Values: 1=Limited, 2=Moderate, 3=Severe, N/A=not applicable, ND=no data.",
    "water_supply_mrio_category": "Water flow regulation only: the activity's reliance on water supply, set from "
                                  "EE-MRIO indicators. Values: 1=Limited, 2=Moderate, 3=Severe.",
    "flood_control_loss_of_functionality": "Water flow regulation only: reliance on flood control (Limited, Moderate, Severe).",
    "water_supply_financial_cost": "Water flow regulation only: financial cost of a disruption to water supply (Low, Moderate, Severe).",
    "flood_control_financial_cost": "Water flow regulation only: financial cost of a disruption to flood control (Low, Moderate, Severe).",
    "scale": "Pressure rating component: size of the activity's total financial output, from EE-MRIO. High, Medium "
             "or Low output (scores 1 to 3), or N/A, ND. Empty for pressures rated with quantitative data only.",
    "typical_magnitude": "Pressure rating component: typical magnitude of the pressure the activity creates in a "
                         "year. Low, Medium or High (scores 1 to 3), or N/A, ND.",
    "service_category": "SEEA Ecosystem Accounting category of the service. Values: Provisioning services, "
                        "Regulating and maintenance services, Cultural services.",
    "level_1_name": "Level 1 ecosystem service name as written in ENCORE's definitions file (SEEA EA wording).",
    "level_2_name": "Level 2 ecosystem service within the level 1 service, where SEEA EA defines one.",
    "definition": "Definition as ENCORE gives it.",
    "description": "Definition as ENCORE gives it.",
    "ecosystem_component": "Ecosystem component, one of the eight ENCORE uses (for example Water, Species, Atmosphere).",
    "rating": "Rating letter ENCORE gives to the role of the ecosystem component in providing the service: A, R "
              "or G. ENCORE's files and documentation for this edition do not say what the letters stand for.",
    "ecosystem_type": "Ecosystem type (IUCN Global Ecosystem Typology biome groupings, as ENCORE names them).",
    "relevance": "Whether the component is relevant to providing the service in this ecosystem type. Values: 1=relevant, 0=not relevant.",
    "link_assessment": "ENCORE's assessment of the link between service, component and ecosystem type. Values: "
                       "Y=yes, N=no, P=partial. These are ENCORE's codes; its documentation does not spell them out.",
    "justification": "ENCORE's justification for the rating.",
    "mechanism": "Mechanism of change in the state of nature (for example Droughts, Pollutants concentration change).",
    "link_description": "How the pressure acts on the ecosystem component through the mechanism.",
    "timescale": "Timescale over which the effect plays out, as ENCORE states it.",
    "direct_or_indirect": "Whether the pressure acts directly or indirectly. Values: Direct, Indirect, Direct and Indirect.",
    "spatial_characteristics": "Spatial extent of the effect, as ENCORE states it.",
    "reference": "Short citations for the link.",
    "long_reference": "Full citations for the link.",
    "article_link": "Links to the cited articles.",
    "isic_group_or_class": "ISIC group or class of the direct-operations activity. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "tier_1_activity": "Economic activity one tier up (upstream table: it supplies the direct operations) or down "
                       "(downstream table: it buys from them) the value chain, mostly at ISIC division level.",
    "tier_1_isic_level": "ISIC level of the tier 1 activity: ISIC Division, ISIC Group or ISIC Class.",
    "tier_2_activity": "Economic activity two tiers up or down the value chain, linked to the tier 1 activity.",
    "tier_2_isic_level": "ISIC level of the tier 2 activity: ISIC Division, ISIC Group or ISIC Class.",
    "note_number": "Number of the note.",
    "subject": "Subject of the note.",
    "note": "The note.",
    "exiobase_sector": "EXIOBASE 3 industry, with its EXIOBASE number. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "icb_sector": "Industry Classification Benchmark (ICB) sector. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "icb_sector_coverage": "Share of the ICB sector that maps to this NACE class, as a fraction, or a note such as 'Added manually'.",
    "nace_2_class": "NACE Rev. 2 class. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "nace_2_group": "NACE Rev. 2 group. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "nace_2_division": "NACE Rev. 2 division. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "nace_2_section": "NACE Rev. 2 section letter. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "nace_2_code": "NACE Rev. 2 class code. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "nace_2_1_class": "NACE Rev. 2.1 class. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "nace_2_1_code": "NACE Rev. 2.1 class code. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "nace_class": "NACE Rev. 2 class. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_4_class": "ISIC Rev. 4 class. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_4_group": "ISIC Rev. 4 group. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_4_division": "ISIC Rev. 4 division. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_4_section": "ISIC Rev. 4 section. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_5_class": "ISIC Rev. 5 class. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_5_group": "ISIC Rev. 5 group. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_5_division": "ISIC Rev. 5 division. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_5_section": "ISIC Rev. 5 section. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "isic_5_unique_code": "Unique code of the ISIC Rev. 5 class, built like isic_unique_code. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "impact_driver_2018_2023": "Impact driver in the 2018-2023 version of ENCORE.",
    "pressure_2024": "Corresponding pressure in the 2024 and later versions.",
    "notes": "ENCORE's notes on the correspondence.",
    "number_2018_2023": "Number of the ecosystem service in the 2018-2023 version.",
    "ecosystem_service_2018_2023": "Ecosystem service in the 2018-2023 version (based on CICES V4.3).",
    "number_2024": "Number of the ecosystem service in the 2024 and later versions.",
    "ecosystem_service_2024": "Ecosystem service in the 2024 and later versions (based on SEEA EA).",
    "gics_sector": "GICS sector. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "gics_sub_industry_code": "GICS sub-industry code. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "gics_sub_industry": "GICS sub-industry name. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
    "production_process_2018_2023": "Production process used in the 2018-2023 version of ENCORE. Names follow the published classification system (e.g. the UN ISIC, Eurostat NACE, MSCI/S&P GICS or FTSE ICB lists), so they are not listed here.",
}

OLD_COLS = {
    "sector": "GICS sector, as the 2018-2023 version organised activities.",
    "subindustry": "GICS sub-industry.",
    "process": "ENCORE production process (the unit of analysis in the 2018-2023 version).",
    "ecosystem_service": "Ecosystem service, as named in the 2018-2023 version (based on CICES V4.3).",
    "impact_driver": "Impact driver, as named in the 2018-2023 version.",
    "link": "ENCORE's description of how the production process depends on the ecosystem service, or how it "
            "drives the impact. Empty where there is no link.",
    "references": "Sources ENCORE cites for the process's links, as one text field. It is the same on every row of a process.",
    "completeness": "ENCORE's rating of how complete the information for the process is: Green, Amber or Red. "
                    "ENCORE's files do not define the three levels further.",
    "materiality": "Materiality rating. Values: VH=Very high, H=High, M=Medium, L=Low, VL=Very low, ND=no data.",
    "frequency": "Impact rating component: how frequently the impact occurs (Low, Medium, High), or ND.",
    "timeframe": "Impact rating component: how long the impact lasts (<1 year, 1-10 years, >10 years), or ND.",
    "severity": "Impact rating component: severity of the impact (Low, Medium, High), or ND.",
    "score": "Sum of the impact rating components behind the materiality rating. Empty where upstream gives ND.",
    "justification": "ENCORE's justification for the rating or link.",
    "description": "Definition as ENCORE gives it.",
    "category": "How the ecosystem service supports production. Values: Direct Physical Input, Enables Production "
                "Process, Mitigates Direct Impacts, Protection from Disruption.",
    "category_description": "Definition of the group in the column before it.",
    "benefit": "Benefit the ecosystem service provides.",
    "asset": "Natural capital asset (the 2018-2023 counterpart of the ecosystem components), for example Water, Species.",
    "data_needs": "Data ENCORE suggests for assessing the asset or driver.",
    "importance": "Rating letter ENCORE gives to the importance of the asset for the service: A, R or G. ENCORE's "
                  "files and documentation do not say what the letters stand for.",
    "driver": "Driver of environmental change (for example Droughts, Pollution).",
    "influence": "Rating letter ENCORE gives to the influence of the driver on the asset: A, R or G. ENCORE's files "
                 "and documentation do not say what the letters stand for.",
    "likely_response": "Likely response of the asset to the driver.",
    "effect_on_variability": "Effect of the driver on the variability of the service.",
    "human_or_natural": "Whether the driver is human action or natural variation.",
    "timescale": "Timescale of the effect, as ENCORE states it.",
    "spatial_characteristics": "Spatial extent of the effect, as ENCORE states it.",
}

CODED = {"materiality", "mrio_category", "water_supply_mrio_category", "isic_level", "service_category", "link_assessment", "direct_or_indirect",
         "relevance", "category", "human_or_natural", "tier_1_isic_level",
         "tier_2_isic_level", "ecosystem_component", "ecosystem_service", "pressure"}

TABLES = {
    "knowledge-base-2026-05": {
        "dependency_links": "How each of the 271 economic activities depends on each of the 25 ecosystem services: one row per activity and service, with ENCORE's description of the link (N/A for none, ND for no data) and the activity's references.",
        "dependency_materiality": "Materiality rating (Very low to Very high) of each activity's dependency on each ecosystem service: one row per activity and service.",
        "dependency_materiality_detail": "The component scores behind each dependency materiality rating: loss of functionality, financial cost, and for the blended-method services an EE-MRIO category; water flow regulation has four components of its own.",
        "pressure_links": "Which pressures on nature each economic activity creates: one row per activity and pressure, with ENCORE's description (N/A for none, ND for no data).",
        "pressure_materiality": "Materiality rating (Very low to Very high) of each pressure each activity creates: one row per activity and pressure.",
        "pressure_materiality_detail": "The component scores behind each pressure materiality rating: size of the activity's output and typical magnitude of the pressure.",
        "ecosystem_services": "The 25 ecosystem services with their SEEA EA category, level 2 services and definitions.",
        "pressures": "The 13 pressures with their definitions.",
        "ecosystem_components": "The eight ecosystem components with their definitions.",
        "ecosystem_service_components": "Which ecosystem components provide each ecosystem service in each ecosystem type.",
        "mechanisms": "The mechanisms of change in the state of nature, with their definitions.",
        "pressure_mechanisms": "How each pressure changes ecosystem components through mechanisms of change, with timescale, spatial extent and references. Rows with no pressure are natural hazards (volcanoes).",
        "upstream_links": "Key upstream value chain links: for each direct-operations activity, the activities that supply it (tier 1) and their suppliers (tier 2), the five with the most value added at each step, from the EE-MRIO input-output model.",
        "downstream_links": "Key downstream value chain links: for each direct-operations activity, the activities that buy from it (tier 1) and their buyers (tier 2), from the EE-MRIO input-output model.",
        "explanatory_notes": "ENCORE's explanatory notes on interpreting the water-related ecosystem services.",
        "crosswalk_exiobase_nace_isic": "Crosswalk from EXIOBASE industries to NACE Rev. 2, ISIC Rev. 4 and ISIC Rev. 5.",
        "crosswalk_icb_nace_isic": "Crosswalk from ICB sectors to NACE Rev. 2, ISIC Rev. 4 and ISIC Rev. 5.",
        "crosswalk_nace2_nace21_isic": "Crosswalk from NACE Rev. 2 to NACE Rev. 2.1, ISIC Rev. 4 and ISIC Rev. 5.",
        "crosswalk_impact_drivers_pressures": "Crosswalk from the impact drivers of the 2018-2023 version to the pressures of this version.",
        "crosswalk_ecosystem_services": "Crosswalk from the ecosystem services of the 2018-2023 version (CICES) to those of this version (SEEA EA).",
        "crosswalk_gics_isic": "Crosswalk from GICS sub-industries and the production processes of the 2018-2023 version to NACE and ISIC.",
    },
    "knowledge-base-2023": {
        "dependency_links": "How each production process depends on each ecosystem service: one row per process and service, with ENCORE's description, references and completeness rating. This table names services more finely than the 21 rated in dependency_materiality (for example Surface water and Ground water).",
        "dependency_materiality": "Materiality rating of each process's dependency on each ecosystem service, with justification.",
        "impact_links": "How each production process drives each impact driver: one row per process and driver, with ENCORE's description and references.",
        "impact_materiality": "Materiality rating of each impact driver for each process.",
        "impact_materiality_detail": "The component scores behind each impact materiality rating: frequency, timeframe and severity.",
        "processes": "The sectors, sub-industries and production processes of this version.",
        "ecosystem_services": "The ecosystem services rated in this version, with definitions and how they support production.",
        "benefits": "The benefits each ecosystem service provides.",
        "assets": "The natural capital assets, with definitions and data needs.",
        "ecosystem_service_assets": "Which natural capital assets provide each ecosystem service, with importance and justification.",
        "drivers": "The drivers of environmental change, with definitions and data needs.",
        "asset_drivers": "How each driver of environmental change affects each asset and the services it provides.",
        "impact_drivers": "The impact drivers, with definitions.",
    },
}

DOC_TITLES = {
    "01. Overview - IMPORTANT (READ ME).xlsx": "Overview of the knowledge base (read me)",
    "14. Note on value chain links.csv": "Note on the value chain links",
    "Explanatory Note_June2024.pdf": "Explanatory note on the updated knowledge base",
    "Frequently Asked Questions_June2024.pdf": "Frequently asked questions",
    "Summary of changes from July 2024 to May 2026.pdf": "Summary of changes from July 2024 to May 2026",
    "Guidance on crosswalks (READ ME).pdf": "Guidance on the crosswalk tables",
    "IMPORTANT - READ ME.txt": "Read me (terms and citation)",
}
MEDIA = {".pdf": "application/pdf", ".csv": "text/csv", ".txt": "text/plain",
         ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"}

CITATION = ("ENCORE Partners (Global Canopy, UNEP FI, and UNEP-WCMC) (2026). ENCORE: Exploring Natural Capital "
            f"Opportunities, Risks and Exposure. [On-line], {DOWNLOADED}, Cambridge, UK: the ENCORE Partners. "
            f"Available at: https://encorenature.org. DOI: https://doi.org/{DOI}")


def multihash(p):
    return "1220" + hashlib.sha256(Path(p).read_bytes()).hexdigest()


def stac_type(t):
    return {"string": "string", "str": "string", "Int64": "int64", "int64": "int64", "float64": "double"}[t]


def main(work, out):
    W, O = Path(work), Path(out)
    manifest = json.loads((W / "out" / "manifest.json").read_text())
    prov = json.loads((W / "provenance.json").read_text())
    root = json.loads((W / "root.json").read_text())
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    summary = {}

    for edition, cols_desc in (("knowledge-base-2026-05", NEW_COLS), ("knowledge-base-2023", OLD_COLS)):
        E = W / "out" / edition
        entries = [m for m in manifest if m["edition"] == edition]
        tables = [m for m in entries if "table" in m]
        docs = [m for m in entries if "doc" in m]
        assert {t["table"] for t in tables} == set(TABLES[edition]), {t["table"] for t in tables} ^ set(TABLES[edition])
        dictionary, assets = {}, {}
        for t in tables:
            name = t["table"]
            path = E / f"{name}.parquet"
            df = pd.read_parquet(path)
            assert len(df) == t["rows"]
            cols = []
            for c in df.columns:
                typ = stac_type(str(df[c].dtype))
                cols.append({"name": c, "type": typ})
                if c not in cols_desc:
                    raise SystemExit(f"undocumented column {edition}/{name}.{c}")
                e = dictionary.setdefault(c, {"name": c, "type": typ, "description": cols_desc[c]})
                if c in CODED:
                    vals = set(e.get("values", [])) | {v.item() if hasattr(v, "item") else v for v in df[c].dropna().unique()}
                    e["values"] = sorted(vals, key=str)
            key = name.replace("_", "-") + "-parquet"
            assets[key] = {
                "href": f"{PUB}/{edition}/{name}.parquet", "type": "application/vnd.apache.parquet",
                "title": name.replace("_", " ").capitalize(),
                "description": f"{TABLES[edition][name]} {len(df):,} rows. From the upstream file {t['source']}.",
                "roles": ["data"], "table:columns": cols, "created": now,
                "file:size": path.stat().st_size, "file:checksum": multihash(path),
            }
            summary.setdefault(edition, {})[name] = len(df)
        for d in docs:
            path = E / d["doc"]
            fname = path.name
            key = "doc-" + "".join(ch if ch.isalnum() else "-" for ch in path.stem.lower()).strip("-")
            key = "-".join(filter(None, key.split("-")))
            assets[key] = {
                "href": f"{PUB}/{edition}/{quote(d['doc'])}", "type": MEDIA[path.suffix],
                "title": DOC_TITLES[fname],
                "description": f"Upstream documentation file '{fname}', as ENCORE distributes it with the data.",
                "roles": ["metadata"], "created": now,
                "file:size": path.stat().st_size, "file:checksum": multihash(path),
            }
        # Ecosystem-service and pressure codes are names; their values arrays are the full name lists.
        for e in dictionary.values():
            if "values" in e and e["name"] in ("ecosystem_service", "pressure", "ecosystem_component"):
                e["description"] += " Values: " + "; ".join(e["values"]) + "."

        z = prov["ENCORE_data.zip" if edition == "knowledge-base-2026-05" else "ENCORE_archive_data.zip"]
        raw = (f"The files came from ENCORE's data download, which needs a free ENCORE account. Carl Boettiger "
               f"downloaded them in {DOWNLOADED} as {z['name']} ({z['bytes']:,} bytes, sha256 {z['sha256']}), "
               f"staged for conversion at s3://{BUCKET}/raw/encore/{z['name']} and deleted after the build.")
        if edition == "knowledge-base-2026-05":
            title = "ENCORE knowledge base: business dependencies and pressures on nature (May 2026)"
            version = "May 2026"
            interval = [["2026-05-01T00:00:00Z", "2026-05-31T23:59:59Z"]]
            description = (
                "ENCORE (Exploring Natural Capital Opportunities, Risks and Exposure), by Global Canopy, UNEP FI "
                "and UNEP-WCMC, rates how much 271 economic activities depend on 25 ecosystem services and which "
                "of 13 pressures on nature each activity creates, with a materiality rating from Very low to Very "
                "high for each. It is built for screening the nature-related dependencies and impacts of "
                "businesses and portfolios, as in the Evaluate step of the TNFD LEAP approach. Economic activities "
                "follow ISIC Rev. 4 (groups and classes), ecosystem services the UN SEEA Ecosystem Accounting, and "
                "pressures the Natural Capital Protocol. The collection also holds ENCORE's links between "
                "ecosystem services, ecosystem components and ecosystem types; between pressures, mechanisms of "
                "change and components; the key upstream and downstream value chain links of each activity; and "
                "crosswalks from EXIOBASE, ICB, NACE, GICS and the 2018-2023 ENCORE categories to ISIC.\n\n"
                "This is the edition ENCORE labels 'Version: May 2026': the knowledge base first published in "
                "July 2024, with the materiality ratings and value chain links revised in September 2025 (see the "
                "summary of changes) and the EXIOBASE and ICB crosswalks added in May 2026. The previous, "
                "2018-2023 version is the collection encore/knowledge-base-2023.\n\n"
                "Each table is one parquet file. ENCORE ships the dependency and pressure tables as wide matrices "
                "with one column per ecosystem service or pressure; here they are long, one row per activity and "
                "service or pressure, with every value kept. Ecosystem service and pressure names are spelled "
                "slightly differently from file to file upstream; every table here uses the spelling of the "
                "materiality files, and keeps the upstream spelling beside it where it differed. Text that "
                "upstream saved with broken character encoding has been repaired.\n\n"
                "An activity is identified by isic_group and isic_class together (isic_class is empty for "
                "activities assessed at group level). isic_unique_code alone is not unique, and upstream's "
                "pressure materiality file gives four food-processing activities their group code (C_10_101 to "
                "C_10_104) where the other files give the class code, so join tables on the two names:\n\n"
                "```sql\nSELECT d.isic_group, d.isic_class, d.ecosystem_service, d.materiality AS dependency,\n"
                "       p.pressure, p.materiality AS pressure_materiality\n"
                f"FROM read_parquet('{PUB}/{edition}/dependency_materiality.parquet') d\n"
                f"JOIN read_parquet('{PUB}/{edition}/pressure_materiality.parquet') p\n"
                "  USING (isic_group, isic_class)\n"
                "WHERE d.isic_class = 'Growing of rice' AND d.materiality IN ('H', 'VH')\n"
                "  AND p.materiality IN ('H', 'VH');\n```\n\n"
                "Materiality ratings take the values " + MAT + ". ENCORE's materiality is a screening "
                "indication for a typical activity worldwide, not an assessment of any one company or place.\n\n"
                + raw + "\n\n"
                "Licence: CC BY-SA 4.0 (ENCORE Terms and Conditions, sections 2.2 and 10). Commercial use is "
                "allowed with attribution, and derived data must be shared under the same licence. ENCORE asks "
                "that any publication or analysis using the data cite: " + CITATION + ". ENCORE's data and map "
                "pages also show third-party spatial layers under their own terms; they are not part of this "
                "collection."
            )
        else:
            rd = lambda n: pd.read_parquet(E / f"{n}.parquet")
            m = {"combos": len(rd("processes")), "procs": rd("processes").process.nunique(),
                 "services": rd("dependency_materiality").ecosystem_service.nunique(),
                 "link_services": rd("dependency_links").ecosystem_service.nunique(),
                 "drivers": rd("impact_links").impact_driver.nunique()}
            title = "ENCORE knowledge base, 2018-2023 version (superseded)"
            version = "2018-2023"
            interval = [["2018-01-01T00:00:00Z", "2023-12-31T23:59:59Z"]]
            description = (
                "The version of the ENCORE knowledge base (Global Canopy, UNEP FI, UNEP-WCMC) in use from 2018 to "
                "2023, which ENCORE still offers as archive data. It is superseded by encore/knowledge-base-2026-05: "
                "use that collection for current work, and this one to reproduce or compare with analyses made on "
                "the older version.\n\n"
                f"This version rates {m['combos']} GICS sector, sub-industry and production process combinations "
                f"({m['procs']} distinct production processes) rather than ISIC activities, against "
                f"{m['services']} ecosystem services based on CICES V4.3 ({m['link_services']} finer service "
                f"names in the dependency link table) and {m['drivers']} impact drivers. It links ecosystem services to natural capital assets and "
                "drivers of environmental change. The crosswalk tables in encore/knowledge-base-2026-05 map its "
                "processes, ecosystem services and impact drivers to the current version. Its ratings were "
                "qualitative only. The impact files are labelled February and March 2023.\n\n"
                "Each table is one parquet file. ENCORE ships the dependency and impact link tables and the impact "
                "materiality detail as wide spreadsheets; here they are long, one row per process and ecosystem "
                "service or impact driver, with every value kept. Text that upstream saved with broken character "
                "encoding has been repaired.\n\n"
                "```sql\nSELECT process, ecosystem_service, materiality\n"
                f"FROM read_parquet('{PUB}/{edition}/dependency_materiality.parquet')\n"
                "WHERE materiality IN ('H', 'VH') ORDER BY process;\n```\n\n"
                + raw + "\n\n"
                "Licence: CC BY-SA 4.0, as its read-me states. Cite: " + CITATION.replace("(2026)", "(2023)") + "."
            )
        collection = {
            "type": "Collection",
            "stac_version": "1.1.0",
            "stac_extensions": [
                "https://stac-extensions.github.io/table/v1.2.0/schema.json",
                "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
                "https://stac-extensions.github.io/file/v2.1.0/schema.json",
                "https://stac-extensions.github.io/version/v1.2.0/schema.json",
                "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
            ],
            "id": f"encore/{edition}",
            "title": title,
            "description": description,
            "version": version,
            "license": "CC-BY-SA-4.0",
            "providers": [
                {"name": "ENCORE Partners (Global Canopy, UNEP FI and UNEP-WCMC)", "roles": ["producer", "licensor"],
                 "url": "https://encorenature.org"},
                {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
            ],
            "keywords": ["ENCORE", "natural capital", "ecosystem services", "dependencies", "pressures",
                         "materiality", "TNFD", "nature-related risk", "ISIC", "business and biodiversity"],
            "extent": {"spatial": {"bbox": [[-180, -90, 180, 90]]}, "temporal": {"interval": interval}},
            "created": now,
            "updated": now,
            "sci:doi": DOI,
            "sci:citation": CITATION if edition == "knowledge-base-2026-05" else CITATION.replace("(2026)", "(2023)"),
            "table:columns": list(dictionary.values()),
            "links": [
                {"rel": "self", "href": f"{PUB}/{edition}/collection.json", "type": "application/json"},
                {"rel": "root", "href": ROOT, "type": "application/json"},
                {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
                {"rel": "license", "href": LEGAL, "type": "text/html", "title": "ENCORE Terms and Conditions"},
                {"rel": "about", "href": METHOD, "type": "text/html", "title": "ENCORE data and methodology"},
                {"rel": "via", "href": DATA_PAGE, "type": "text/html", "title": "ENCORE data download"},
                {"rel": "cite-as", "href": f"https://doi.org/{DOI}", "type": "text/html", "title": "ENCORE DOI"},
                {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
                {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
            ],
            "assets": assets,
        }
        other = "knowledge-base-2023" if edition == "knowledge-base-2026-05" else "knowledge-base-2026-05"
        collection["links"].append({"rel": "successor-version" if edition == "knowledge-base-2023" else "predecessor-version",
                                    "href": f"../{other}/collection.json", "type": "application/json"})
        if edition == "knowledge-base-2023":
            collection["deprecated"] = True

        rows = "".join(f"| `{n}` | {summary[edition][n]:,} | {TABLES[edition][n]} |\n" for n in TABLES[edition])
        doclist = "".join(f"- [{a['title']}]({a['href']})\n" for a in assets.values() if "metadata" in a["roles"])
        readme = (f"# {title}\n\n{description}\n\n## Tables\n\n| Table | Rows | Contents |\n|---|---:|---|\n{rows}\n"
                  f"Each table is at `{PUB}/{edition}/<table>.parquet`. This is tabular data with no geometry, so "
                  f"there are no map tiles or H3 cells.\n\n## DuckDB\n\n```sql\n"
                  f"SELECT * FROM read_parquet('{PUB}/{edition}/{list(TABLES[edition])[1]}.parquet') LIMIT 10;\n```\n\n"
                  f"## Upstream documentation\n\n{doclist}\n## Source\n\nENCORE: {SITE}. Methodology: {METHOD}. "
                  f"Terms: {LEGAL}.\n")
        (O / edition).mkdir(parents=True, exist_ok=True)
        (O / edition / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
        (O / edition / "README.md").write_text(readme)

    node = {
        "type": "Catalog",
        "stac_version": "1.1.0",
        "id": "encore",
        "title": "ENCORE knowledge base",
        "description": ("The ENCORE knowledge base (Exploring Natural Capital Opportunities, Risks and Exposure), by "
                        "Global Canopy, UNEP FI and UNEP-WCMC: how economic activities depend on ecosystem services "
                        "and which pressures they put on nature, with materiality ratings. Tables only, in the "
                        "current edition (May 2026) and the superseded 2018-2023 version."),
        "links": [
            {"rel": "self", "href": f"{PUB}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": ROOT, "type": "application/json"},
            {"rel": "child", "href": "./knowledge-base-2026-05/collection.json", "type": "application/json",
             "title": "ENCORE knowledge base (May 2026)"},
            {"rel": "child", "href": "./knowledge-base-2023/collection.json", "type": "application/json",
             "title": "ENCORE knowledge base, 2018-2023 version (superseded)"},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
    }
    node_readme = (f"# ENCORE knowledge base\n\n{node['description']}\n\n| Collection | Contents |\n|---|---|\n"
                   f"| [May 2026](./knowledge-base-2026-05/collection.json) | {len(TABLES['knowledge-base-2026-05'])} tables: "
                   f"dependencies, pressures, materiality ratings, value chain links and crosswalks for 271 ISIC activities |\n"
                   f"| [2018-2023 (superseded)](./knowledge-base-2023/collection.json) | {len(TABLES['knowledge-base-2023'])} tables "
                   f"for 195 GICS production-process combinations |\n")
    href = f"{PUB}/catalog.json"
    if not any(l.get("href") == href for l in root["links"]):
        root["links"].append({"rel": "child", "id": "encore", "href": href, "type": "application/json",
                              "title": node["title"]})
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    (O / "README.md").write_text(node_readme)
    (O / "root.json").write_text(json.dumps(root, indent=1, ensure_ascii=False) + "\n")
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
