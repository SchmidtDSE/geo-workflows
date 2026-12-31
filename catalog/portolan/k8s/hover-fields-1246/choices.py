"""Hover-field choices for #1246, checked against the inventory; writes spec.json.

    python3 inventory.py <issue body> > inventory.json && python3 choices.py

Each list leads with the feature's name or id where it has one, keeps the field the style
colours by, and adds what a reader wants on hover. Field names match the PMTiles exactly.
"""
import json
import sys

C = {
 ("blm/special-tar-sand-areas", "style-special-tar-sand-areas-name"): ["NAME", "area_ac"],
 ("ca-dac", "style-dac-blockgroup-dac23"): ["GEOID20", "DAC23", "MHI23", "Pop23"],
 ("ca-dac", "style-dac-place-dac23"): ["PlaceNames", "DAC23", "MHI23", "Pop23"],
 ("ca-dac", "style-eda-blockgroup-flag-mhi-p"): ["GEOID20", "Flag_MHI_P", "MHI23", "PopDensity"],
 ("ca-dac", "style-eda-county-flag-mhi-p"): ["NAMELSAD20", "Flag_MHI_P", "MHI23", "PopDensity"],
 ("ca-dac", "style-eda-place-flag-mhi-p"): ["NAMELSAD", "Flag_MHI_P", "MHI2023", "PopDensity"],
 ("ca-dac", "style-eda-tract-flag-mhi-p"): ["GEOID20", "Flag_MHI_P", "MHI23", "PopDensity"],
 ("ca30x30/2024/conserved-areas-terrestrial", "style-conserved-areas-terrestrial-regap"): ["UNIT_NAME", "MNG_AGNCY", "reGAP", "Acres"],
 ("ca30x30/fmmp-2022", "style-fmmp-2022-polygon-ty"): ["county_nam", "polygon_ty", "polygon_ac", "upd_year"],
 ("cdfw/fish-passage-pad", "style-fish-passage-pad-barstatus"): ["SiteName", "StreamName", "BarStatus", "SiteType"],
 ("census/census-2025/roads", "style-roads-mtfcc"): ["FULLNAME", "MTFCC", "RTTYP"],
 ("census/census-2026/elsd", "style-elsd-HIGRADE"): ["NAME", "LOGRADE", "HIGRADE"],
 ("census/census-2026/scsd", "style-scsd-LOGRADE"): ["NAME", "LOGRADE", "HIGRADE"],
 ("coastal/ccn-carbon-cores-v1-7", "style-ccn-carbon-cores-v1-7-habitat"): ["site_id", "habitat", "country", "stock_0_30cm_mgha", "year"],
 ("coastal/coastal-typology-durr-2011", "style-catchments-fin-typ"): ["SEANAME", "OCEANNAME", "FIN_TYP", "BASINAREA"],
 ("coastal/kelp-zones-eger-2026", "style-kelp-zones-eger-2026-kelptype"): ["kelptype", "major_minor"],
 ("commodities/cacao-ucayali", "style-cacao-ucayali-cobertura"): ["COBERTURA", "ECOSISTEMA", "DIST", "AREA"],
 ("connectivity/regional-connectivity-linkages", "style-regional-connectivity-linkages-proj-name"): ["Proj_Name", "Area_acres", "Proj_Desc"],
 ("connectivity/wildlife-movement-barriers", "style-wildlife-movement-barriers-priority-2024"): ["Segment_Name", "Priority_2024", "County", "Target_Species"],
 ("coral-reefs/unep-wcmc-coral-reefs/points", "style-points-loc-def"): ["NAME", "LOC_DEF", "DATA_TYPE", "VERIF"],
 ("cpad/ca-land-ownership-2026", "style-ca-land-ownership-2026-own-level"): ["Own_Agency", "Own_Level", "Own_Group"],
 ("cpad/cced", "style-cced-eholdtyp"): ["sitename", "esmthldr", "eholdtyp", "county"],
 ("cpad/cpad-holdings", "style-holdings-access-typ"): ["SITE_NAME", "AGNCY_NAME", "MNG_AGNCY", "ACCESS_TYP", "COUNTY", "ACRES"],
 ("cpad/cpad-units", "style-units-access-typ"): ["UNIT_NAME", "AGNCY_NAME", "ACCESS_TYP", "COUNTY", "ACRES"],
 ("ecoregion/epa-ecoregions-l3", "style-epa-ecoregions-l3-na-l1name"): ["US_L3NAME", "NA_L2NAME", "NA_L1NAME"],
 ("ecoregion/epa-ecoregions-l4", "style-epa-ecoregions-l4-na-l1name"): ["US_L4NAME", "US_L3NAME", "NA_L1NAME"],
 ("ecoregion/wwf-ecoregions-2017", "style-ecoregion-biome-name"): ["ECO_NAME", "BIOME_NAME", "REALM"],
 ("facts/common-attributes-2026-06", "style-common-attributes-2026-06-purpose-code"): ["ACTIVITY", "PURPOSE_CODE", "FISCAL_YEAR_COMPLETED", "GIS_ACRES", "ADMIN_FOREST"],
 ("fire/calfire-2025/rxburn", "style-rxburn-treatment-type"): ["TREATMENT_NAME", "TREATMENT_TYPE", "AGENCY", "YEAR_", "TREATED_AC"],
 ("fire/fired-events-2001-2021", "style-fired-events-2001-2021-ig-year"): ["id", "ig_year", "ig_date", "tot_ar_km2", "lc_name"],
 ("fire/fpa-fod-1992-2024", "style-fpa-fod-1992-2024-nwcg-cause-classification"): ["FIRE_NAME", "FIRE_YEAR", "NWCG_CAUSE_CLASSIFICATION", "NWCG_GENERAL_CAUSE", "FIRE_SIZE"],
 ("fire/ics-209-plus-1999-2020/wf-incidents", "style-wf-incidents-cause"): ["INCIDENT_NAME", "START_YEAR", "CAUSE", "FINAL_ACRES"],
 ("fire/mtbs-perimeters-1984-2024", "style-mtbs-perimeters-1984-2024-incid-type"): ["Incid_Name", "Incid_Type", "Ig_Date", "BurnBndAc"],
 ("fire/twig-treatment-index-2026-08", "style-twig-treatment-index-2026-08-twig-category"): ["name", "twig_category", "agency", "acres", "treatment_date"],
 ("hawaii/benthic-habitat-2007", "style-benthic-habitat-2007-m-cover"): ["m_cover", "m_struct", "zone", "acres"],
 ("hawaii/crcp-reef-fish-surveys", "style-crcp-reef-fish-surveys-obs-year"): ["SITE", "ISLAND", "OBS_YEAR", "HABITAT_TYPE", "n_observations"],
 ("hawaii/crcp-subsurface-temp", "style-crcp-subsurface-temp-temp-mean-c"): ["OCC_SITEID", "LOCATION", "temp_mean_c", "temp_min_c", "temp_max_c"],
 ("hawaii/cwb-beach-water-quality", "style-cwb-beach-water-quality-n-samples"): ["location_name", "n_samples", "first_sample", "last_sample"],
 ("hawaii/osds", "style-osds-osds-class"): ["tmk", "osds_class", "osds_qty", "layer_island"],
 ("high-seas/bathymetric-features", "style-bathymetric-contours-prominence-percentage"): ["contour name", "prominence_percentage", "contour_depth", "area_sq_km"],
 ("high-seas/bathymetric-features", "style-bathymetric-peaks-prominence"): ["peak_id", "prominence", "depth"],
 ("high-seas/ebsa", "style-ebsa-workshop"): ["NAME", "Workshop", "Area_sqKm_EBSA"],
 ("high-seas/ebsa-2023-high-seas", "style-ebsa-2023-high-seas-high-seas-share"): ["NAME", "Workshop", "high_seas_share", "area_km2"],
 ("high-seas/iho", "style-eez-pol-type"): ["GEONAME", "SOVEREIGN1", "ISO_SOV1", "TERRITORY1", "POL_TYPE", "AREA_KM2"],
 ("high-seas/imma", "style-imma-n-qualifying-sp"): ["title", "n_qualifying_sp", "qualifying_sp", "criteria", "region", "area_sqkm"],
 ("high-seas/megamove/tracked-individuals", "style-tracked-individuals-taxon"): ["species", "scientific_name", "taxon", "nind"],
 ("high-seas/meow", "style-ecoregions-realm"): ["ECOREGION", "PROVINCE", "REALM"],
 ("high-seas/mpa-candidates", "style-mpa-candidates-status"): ["MPA", "Status", "Area", "BBNJlead"],
 ("high-seas/rfmo", "style-rfb-rfb"): ["RFB", "SHAPE_AREA"],
 ("high-seas/rfmo", "style-vme-owner"): ["LOCAL_NAME", "VME_ID", "OWNER", "YEAR"],
 ("high-seas/seafloor-geomorphology", "style-seafloor-geomorphology-feature-type"): ["feature_type", "Geomorphic", "area_km2"],
 ("icca/icca-registry/icca-point", "style-icca-point-gov-type"): ["name_eng", "iso3", "gov_type", "owner_type", "desig_eng", "realm", "comm_name"],
 ("icca/icca-registry/icca-polygon", "style-icca-polygon-gov-type"): ["name_eng", "iso3", "gov_type", "owner_type", "desig_eng", "realm", "comm_name"],
 ("indigenous/landmark/indicative-poly", "style-indicative-poly-form-rec"): ["name", "form_rec", "category", "country", "area_gis"],
 ("indigenous/landmark/iplc-pt", "style-iplc-pt-identity"): ["name", "identity", "category", "country"],
 ("kba/kba-2026-03/sites", "style-sites-kbaclass"): ["IntName", "NatName", "KbaClass", "ISO3", "AreaKM2"],
 ("mesic/mesic-huc12-2026-09", "style-mesic-huc12-2026-09-mgmt-code"): ["name", "huc12", "mgmt_code", "area_vb_ac"],
 ("mesic/mesic-valley-bottoms-2026-09", "style-mesic-valley-bottoms-2026-09-veg-pct"): ["Veg_Pct", "Tree_Pct", "Strm_Type", "Area_ac"],
 ("padus/padus-4-1/proclamation", "style-proclamation-mang-name"): ["Unit_Nm", "Mang_Name", "Des_Tp", "GIS_Acres"],
 ("rivers/american-rivers/campaigns", "style-campaigns-classification"): ["River_Name", "Classification", "Prot_Status", "Miles", "Admin_Agency"],
 ("rivers/american-rivers/ira-watersheds", "style-ira-watersheds-imp"): ["HUC12", "STATE", "IMP", "IDX", "SUM_POP"],
 ("rivers/american-rivers/nri-2016", "style-nri-2016-rev-classi"): ["River", "Reach", "REV_Classi", "GIS_Miles", "State1"],
 ("rivers/american-rivers/nri-2024", "style-nri-2024-classifica"): ["River", "Classifica", "GIS_Miles", "State1", "County", "ORV"],
 ("rivers/american-rivers/wild-scenic-designated", "style-wild-scenic-designated-classifica"): ["GNIS_NAME", "CLASSIFICA", "STATE", "AGENCY", "TOTAL_MILE"],
 ("rivers/american-rivers/wild-scenic-eligible", "style-wild-scenic-eligible-status"): ["RIVER_NAME", "STATUS", "ELIGIBLE", "SUITABLE", "MILES", "STATE1"],
 ("seagrass/unep-wcmc-seagrass/points", "style-points-family"): ["scientific", "FAMILY", "GENUS", "VERIF", "eventDate"],
 ("seagrass/unep-wcmc-seagrass/polygons", "style-polygons-family"): ["vernacular", "scientific", "FAMILY", "habitat", "AREA_SQKM"],
 ("social-vulnerability/2000", "style-county-ustp"): ["COUNTY", "STATE_NAME", "USTP", "Totpop2000"],
 ("social-vulnerability/2000", "style-tract-ustp"): ["FIPS", "COUNTY", "STATE_NAME", "USTP", "Totpop2000"],
 ("social-vulnerability/2010", "style-county-r-pl-themes"): ["LOCATION", "R_PL_THEMES", "E_TOTPOP"],
 ("social-vulnerability/2010", "style-tract-r-pl-themes"): ["LOCATION", "R_PL_THEMES", "E_TOTPOP"],
 ("social-vulnerability/2020", "style-county-rpl-themes"): ["LOCATION", "RPL_THEMES", "E_TOTPOP"],
 ("social-vulnerability/2020", "style-tract-rpl-themes"): ["LOCATION", "RPL_THEMES", "E_TOTPOP"],
 ("social-vulnerability/2022", "style-tribal-ep-pov150"): ["LOCATION", "EP_POV150", "E_TOTPOP"],
 ("tpl/cci-projects", "style-cci-projects-agency-name"): ["project_name", "agency_name", "program_name", "total_program_ggrf_funding", "county"],
 ("tpl/cnra-bond-projects", "style-cnra-bond-projects-prop"): ["title", "prop", "program", "project_status", "total_cost"],
 ("tpl/parkserve-2025/priority-areas-place", "style-priority-areas-place-parkpriority"): ["placeid", "parkpriority", "totpop_cy", "lowincperc"],
 ("tpl/parkserve-2025/priority-areas-urban-area", "style-priority-areas-urban-area-parkneed"): ["name", "parkneed", "popperacre", "tpl_acres"],
 ("tpl/parkserve-2025/service-areas", "style-service-areas-park-size-acres"): ["park_name", "park_size_acres", "name"],
 ("usfs/administrative-forest", "style-administrative-forest-region"): ["FORESTNAME", "REGION", "GIS_ACRES"],
 ("usfs/ids-damage-1997-2025", "style-ids-damage-1997-2025-damage-type"): ["DCA_COMMON_NAME", "DAMAGE_TYPE", "HOST", "SURVEY_YEAR", "ACRES"],
 ("usfs/ids-survey-extent-1999-2025", "style-ids-survey-extent-1999-2025-survey-year"): ["SURVEY_YEAR", "DATA_SOURCE_NAME", "START_DATE", "END_DATE"],
 ("usfs/nfs-surface-ownership", "style-nfs-surface-ownership-ownerclass"): ["NFSLANDUNI", "OWNERCLASS", "GIS_ACRES"],
 ("usfs/ranger-district", "style-ranger-district-region"): ["DISTRICTNA", "FORESTNAME", "REGION", "GIS_ACRES"],
 ("usfs/roadcore-fs", "style-roadcore-fs-oper-maint-level"): ["NAME", "ID", "OPER_MAINT_LEVEL", "SURFACE_TYPE", "GIS_MILES"],
 ("usfs/roadless-areas-2001", "style-roadless-areas-2001-category"): ["NAME", "FOREST", "CATEGORY", "ACRES"],
 ("usfs/roadless-land-status", "style-roadless-land-status-stratum"): ["FOR_NAME", "STRATUM", "ST_NAME", "ACRES"],
 ("usgs-nhd/streams-by-order", "style-streams-by-order-streamorder"): ["GNIS_NAME", "STREAMORDER", "FTYPE", "LENGTHKM"],
 ("usgs-wbd/wbd/hu10", "style-hu10-hutype"): ["name", "huc10", "hutype", "areaacres"],
 ("usgs/kaiparowits-coal-resources/fig22", "style-fig22-overb"): ["OVERB", "DIP", "REL", "COAL_OWN", "SURF", "CNTY"],
 ("utah/bears-ears", "style-benm-era"): ["name", "unit", "era", "status", "acres"],
 ("utah/coal-deposits", "style-coal-deposits-fav-code"): ["KMDA_NAME", "ACREAGE", "FAV_CODE"],
 ("utah/grand-staircase-escalante", "style-gsenm-era"): ["name", "unit", "era", "status", "acres"],
 ("utah/udogm", "style-udogm-mineral-mines-mine-status"): ["Mine_Name", "Mineral_Type", "Mine_Status", "Company", "County", "year"],
 ("utah/udogm", "style-udogm-oil-gas-fields-year"): ["FIELDNAME", "STATUS", "PROD_FORM_", "COUNTY", "DISC_WELL", "year"],
 ("utah/udogm", "style-udogm-coal-permits-status"): ["mine_name", "company", "status", "County", "acres"],
 ("utah/ugs-uranium", "style-ugs-uranium-area-boundaries-name"): ["NAME", "ID"],
 ("wdpa/wdoecm-may-2026", "style-wdoecm-gov-type"): ["NAME_ENG", "DESIG_ENG", "GOV_TYPE", "STATUS", "ISO3", "GIS_AREA"],
}
for y in (2021, 2022, 2023, 2024, 2025):
    C[(f"ca30x30/williamson-act/{y}", f"style-williamson-act-{y}-wa-type")] = ["APN_Number", "WA_Type", "County", "Acreage"]
for y in ("1996", "2007", "2008", "2009", "2010", "2015", "2016", "2017", "2018", "2019", "2020", "composite"):
    C[("coastal/mangrove-typology-v3", f"style-mangrove-typology-{y}-class")] = ["Class", "Type"]
for sp in ("elk", "mule-deer", "pronghorn"):
    for kind in ("crucial", "seasonal"):
        C[(f"wgfd/{sp}-{kind}", f"style-{sp}-{kind}-range")] = ["RANGE", "Acres"]

# Left as they are: nothing more worth showing on hover.
KEEP = {
 ("ca30x30/ecoregion", "style-ecoregion-ca-ecoregi"): "the other columns are source join artifacts or repeat CA_Ecoregi",
 ("coastal/coastal-typology-durr-2011", "style-coastline-fin-typ"): "the other columns are internal record numbers and grid lengths",
 ("swap/california/swap-2025/marine-bioregions", "style-marine-bioregions-name"): "Name is the only attribute",
 ("usgs/kaiparowits-coal-resources/cb_int", "style-cb_int-int"): "INT is the only attribute",
 ("usgs/kaiparowits-coal-resources/csb_struct", "style-csb_struct-elev"): "ELEV is the only attribute",
 ("usgs/kaiparowits-coal-resources/dip", "style-dip-dip"): "DIP is the only attribute",
 ("usgs/kaiparowits-coal-resources/kjh_thk", "style-kjh_thk-thick"): "THICK is the only attribute",
}

inv = {r["collection"]: r for r in json.load(open("inventory.json"))}
targets = {(r["collection"], k) for r in inv.values() for k in r["targets"]}
assert set(C) | set(KEEP) == targets, (targets - set(C) - set(KEEP), set(C) - targets)
assert not set(C) & set(KEEP)
errors, spec = [], []
for (cid, key), fields in sorted(C.items()):
    s = inv[cid]["styles"][key]
    f = inv[cid]["fields"][s["pmtiles"]]
    have = f[s["layer"]] if s["layer"] in f else f[next(iter(f))]
    miss = [x for x in fields if x not in have]
    old = s["tooltip"] or []
    colour = [x for x in old if x in have]
    if miss:
        errors.append(f"{cid} {key}: not in tiles {miss}")
    if key != "style-udogm-coal-permits-status" and not set(colour) <= set(fields):
        errors.append(f"{cid} {key}: drops colour field {colour}")
    if len(fields) < 2 or len(set(fields)) != len(fields):
        errors.append(f"{cid} {key}: bad list {fields}")
    spec.append({"style": s["href"], "pmtiles": s["pmtiles"], "layer": s["layer"],
                 "old": old, "tooltip_fields": fields})
if errors:
    sys.exit("\n".join(errors))
json.dump(spec, open("spec.json", "w"), indent=1)
print(f"{len(spec)} styles to change, {len(KEEP)} kept")
