#!/usr/bin/env python3
"""Harvest CCGP BioSamples from NCBI and join them to the CCGP species list (#1175).

Walks the CCGP umbrella BioProject (PRJNA720569) down through
bioproject_bioproject_u2d links to its leaf BioProjects, links those to
BioSamples, fetches each BioSample's attributes, and joins the organisms to the
CCGP species list for common names, taxonomic group, listing status and PIs.
Ported from scripts/harvest_ncbi.py and scripts/build_data.py in
boettiger-lab/ccgp (fff30a0).

Writes, in OUTDIR:
  biosamples.csv              one row per BioSample, lat/lon blank where NCBI has none
  CCGP_FullSpeciesList.xlsx   the species list as fetched
  provenance.json             access time, checksums and counts

Usage: harvest_biosamples.py OUTDIR
"""
import csv, hashlib, json, sys, time, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

EU = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
ROOT = "720569"
SPECIES_URL = "https://www.ccgproject.org/s/CCGP_FullSpeciesList.xlsx"

GROUP = {"PL": "plant", "MAR-PLANT": "plant", "V-BIRD": "bird", "V-MAMMAL": "mammal",
         "MAR-MAMMAL": "mammal", "V-REPTILE": "herp", "V-AMPHIB": "herp", "V-FISH": "fish",
         "MAR-FISH": "fish", "INVERT": "invert", "MAR-INVERT": "invert"}
# NCBI names that differ from the CCGP list's names
SYNONYM = {"Anarhynchus nivosus": "Charadrius nivosus", "Erythranthe laciniata": "Mimulus laciniatus",
           "Megascapheus bottae": "Thomomys bottae", "Oeneis ivallda": "Oeneis chryxus",
           "Parnassius smintheus": "Parnassius behrii", "Crotalus helleri": "Crotalus oreganus",
           "Pseudacris regilla": "Hyliola regilla"}
MISSING = {"", "not provided", "missing", "not collected", "not applicable", "na", "n/a"}

COLUMNS = ["taxon", "common_name", "taxon_group", "listing_status", "pis", "in_ccgp_list",
           "organism", "taxid", "biosample", "bioproject", "bioproject_uid", "collection_date",
           "geo_loc_name", "lat", "lon", "lat_lon_raw", "tissue", "sex", "isolate",
           "publication_date"]


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def get(endpoint, **params):
    params.setdefault("tool", "geo-workflows-ccgp")
    for attempt in range(6):
        try:
            data = urllib.parse.urlencode(params, doseq=True).encode()
            with urllib.request.urlopen(EU + endpoint, data=data, timeout=120) as r:
                body = r.read()
            time.sleep(0.4)  # NCBI allows 3 requests/s without an API key
            return body
        except Exception as e:
            log("retry", endpoint, e)
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(endpoint)


def children(ids):
    body = json.loads(get("elink.fcgi", dbfrom="bioproject", db="bioproject",
                          id=",".join(ids), linkname="bioproject_bioproject_u2d",
                          retmode="json", cmd="neighbor"))
    out = set()
    for ls in body.get("linksets", []):
        for db in ls.get("linksetdbs", []):
            out.update(db["links"])
    return out


def walk():
    seen, frontier = {ROOT}, {ROOT}
    while frontier:
        nxt = set()
        fl = sorted(frontier)
        for i in range(0, len(fl), 100):
            nxt |= children(fl[i:i + 100])
        frontier = nxt - seen
        seen |= frontier
        log("bioprojects:", len(seen))
    return seen


def accessions(projects):
    """BioProject uid -> accession (PRJNA...)."""
    out = {}
    pl = sorted(projects)
    for i in range(0, len(pl), 200):
        body = json.loads(get("esummary.fcgi", db="bioproject", id=",".join(pl[i:i + 200]),
                              retmode="json"))
        res = body.get("result", {})
        for uid in res.get("uids", []):
            out[uid] = res[uid].get("project_acc", "")
    return out


def biosamples(projects):
    out = {}
    pl = sorted(projects)
    for i in range(0, len(pl), 50):
        body = json.loads(get("elink.fcgi", dbfrom="bioproject", db="biosample",
                              id=pl[i:i + 50], retmode="json"))  # separate id= keeps per-project linksets
        for ls in body.get("linksets", []):
            proj = ls["ids"][0]
            for db in ls.get("linksetdbs", []):
                for s in db["links"]:
                    out.setdefault(s, proj)
        log("biosamples:", len(out))
    return out


def parse_latlon(s):
    if not s:
        return None, None
    p = s.replace(",", " ").split()
    try:
        lat, ns, lon, ew = float(p[0]), p[1].upper(), float(p[2]), p[3].upper()
    except Exception:
        return None, None
    return (-lat if ns == "S" else lat), (-lon if ew == "W" else lon)


def fetch(samples):
    ids = sorted(samples)
    rows = []
    for i in range(0, len(ids), 300):
        root = ET.fromstring(get("efetch.fcgi", db="biosample", id=",".join(ids[i:i + 300])))
        for bs in root.findall("BioSample"):
            a = {x.get("harmonized_name") or x.get("attribute_name"): (x.text or "").strip()
                 for x in bs.findall("Attributes/Attribute")}
            org = bs.find("Description/Organism")
            lat, lon = parse_latlon(a.get("lat_lon"))
            rows.append(dict(
                biosample=bs.get("accession"),
                bioproject_uid=samples.get(bs.get("id"), ""),
                organism=org.get("taxonomy_name") if org is not None else "",
                taxid=org.get("taxonomy_id") if org is not None else "",
                lat=lat, lon=lon, lat_lon_raw=a.get("lat_lon", ""),
                geo_loc_name=a.get("geo_loc_name", ""),
                collection_date=a.get("collection_date", ""),
                tissue=a.get("tissue", ""), sex=a.get("sex", ""),
                isolate=a.get("isolate", "") or a.get("sample_name", ""),
                publication_date=(bs.get("publication_date", "") or "")[:10]))
        log("fetched:", len(rows))
    return rows


def group_of(code):
    code = str(code)
    return GROUP.get(code) or GROUP.get(code.split("-")[0]) or "other"


def species_table(path):
    sp = pd.read_excel(path)
    sp["name"] = sp.GenusSpeciesSuborVar.str.strip()
    sp["binom"] = sp.name.str.split().str[:2].str.join(" ")
    sp["g"] = sp.Group.map(group_of)
    status = sp["State and Federal Listing Status"].fillna("")
    rank = sp["Plants: Heritage Rank; Rare Plant; Other Status"].fillna("")
    sp["status"] = [s if s else r for s, r in zip(status, rank)]
    return sp


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main(outdir):
    out = Path(outdir)
    out.mkdir(parents=True, exist_ok=True)
    accessed = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    xlsx = out / "CCGP_FullSpeciesList.xlsx"
    req = urllib.request.Request(SPECIES_URL, headers={"User-Agent": "geo-workflows-ccgp"})
    with urllib.request.urlopen(req, timeout=120) as r:
        xlsx.write_bytes(r.read())
    sp = species_table(xlsx)
    by_binom = sp.drop_duplicates("binom").set_index("binom")
    genus_group = sp.groupby("Genus").g.first().to_dict()

    projs = walk()
    acc = accessions(projs)
    samples = biosamples(projs)
    bs = pd.DataFrame(fetch(samples))
    n_harvested = len(bs)

    endo = bs.organism.str.contains("endosymbiont|Candidatus", na=False)
    bs = bs[~endo].copy()
    binom = bs.organism.str.split().str[:2].str.join(" ").map(lambda b: SYNONYM.get(b, b))
    listed = binom.isin(by_binom.index)
    bs["taxon"] = binom.where(listed, bs.organism)
    bs["in_ccgp_list"] = listed
    bs["common_name"] = binom.map(by_binom.CommonName).where(listed)
    bs["listing_status"] = binom.map(by_binom.status).where(listed)
    bs["pis"] = binom.map(by_binom.PIs).where(listed).str.replace(r",\s*", ", ", regex=True)
    bs["taxon_group"] = [by_binom.g[b] if l else genus_group.get(t.split()[0], "other")
                         for b, l, t in zip(binom, listed, bs.taxon)]
    bs["bioproject"] = bs.bioproject_uid.map(acc)
    for c in ("collection_date", "geo_loc_name", "tissue", "sex", "isolate"):
        bs[c] = bs[c].where(~bs[c].str.strip().str.lower().isin(MISSING))
    bs = bs.sort_values(["taxon", "biosample"])[COLUMNS]
    bs.to_csv(out / "biosamples.csv", index=False, quoting=csv.QUOTE_NONNUMERIC)

    prov = dict(
        accessed=accessed,
        root_bioproject="PRJNA720569",
        bioprojects=len(projs),
        biosamples_harvested=n_harvested,
        endosymbiont_dropped=int(endo.sum()),
        biosamples=len(bs),
        with_coordinates=int(bs.lat.notna().sum()),
        taxa=int(bs.taxon.nunique()),
        taxa_not_in_ccgp_list=sorted(bs.loc[~bs.in_ccgp_list, "taxon"].unique().tolist()),
        species_list=dict(url=SPECIES_URL, taxa=len(sp), bytes=xlsx.stat().st_size,
                          sha256=sha256(xlsx)),
        csv=dict(bytes=(out / "biosamples.csv").stat().st_size,
                 sha256=sha256(out / "biosamples.csv")),
    )
    (out / "provenance.json").write_text(json.dumps(prov, indent=1))
    print(json.dumps(prov, indent=1))


if __name__ == "__main__":
    main(sys.argv[1])
