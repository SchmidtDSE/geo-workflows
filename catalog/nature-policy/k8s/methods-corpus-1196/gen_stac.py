#!/usr/bin/env python3
"""STAC for the nature-policy methods corpus (#1196): the collection nature-policy/methods-corpus,
the new public-nature-policy bucket node, their READMEs, and the root catalog with one child link.

Usage: gen_stac.py WORK OUT

WORK holds passages.parquet and documents.parquet (as handed over by nature-policy, sha256-checked
by the publish job) and root.json (the live root catalog). OUT receives catalog.json, README.md,
root.json and methods-corpus/{collection.json, README.md}. Counts and values are read from the
parquet here, never typed in.
"""
import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

import pandas as pd

BUCKET = "public-nature-policy"
PUB = f"https://s3-west.nrp-nautilus.io/{BUCKET}"
ROOT = "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"
NAME = "methods-corpus"
BUILD = "https://github.com/SchmidtDSE/nature-policy/blob/0352252721090dcc59fac05180bec7e32beaa1ba/corpus/build.py"
BUILT = "2026-12-20"
VERSION = "2026-12-20-r3"  # third build that day: running heads, page numbers, empty "()" footnote calls,
                           # soft hyphens and table-of-contents backspaces removed
EURLEX_NOTICE = "https://eur-lex.europa.eu/content/legal-notice/legal-notice.html"
EU_DECISION = "https://eur-lex.europa.eu/eli/dec/2011/833/oj"
CC_BY = "https://creativecommons.org/licenses/by/4.0/"


def multihash(p):
    return "1220" + hashlib.sha256(Path(p).read_bytes()).hexdigest()


def stac_type(t):
    return {"object": "string", "string": "string", "str": "string", "int64": "int64", "float64": "double"}[str(t)]


def main(work, out):
    W, O = Path(work), Path(out)
    p = pd.read_parquet(W / "passages.parquet")
    d = pd.read_parquet(W / "documents.parquet")
    assert p.passage_id.is_unique and d.doc_id.is_unique
    assert set(p.doc_id) == set(d.doc_id)
    assert p.groupby("doc_id").size().to_dict() == dict(zip(d.doc_id, d.passages))
    root = json.loads((W / "root.json").read_text())
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    doc_codes = "; ".join(f"{r.doc_id}={r.short} ({r.title})" for r in d.itertuples())
    kinds = sorted(d.kind.unique())
    desc = {
        "passage_id": "Unique passage identifier: the document identifier followed by a five-digit passage number.",
        "doc_id": "Source document. Codes: " + doc_codes + ". Join passages to documents on this column.",
        "ordinal": "Position of the passage within its document, counting from 0.",
        "cite": "Short human-readable citation for the passage, such as 'EUDR Article 16(12)', 'EUDR recital (43)', "
                "'ESRS E5' or 'NPI technical report, p. 78'.",
        "part": "The part of the document the passage sits in: the standard or annex for the ESRS and EUDR, "
                "otherwise the document title.",
        "heading": "Heading of the article or section the passage sits under, where the source has one; empty otherwise.",
        "label": "Paragraph, point or recital number the source gives the passage, or the page label for the Nature "
                 "Positive Initiative documents; empty where there is none.",
        "page": "Page number in the source PDF, for the Nature Positive Initiative documents only; empty for the EU law "
                "texts, which come from HTML.",
        "text": "The passage text, at most about 2,500 characters. Longer articles and sections are split into several passages.",
        "title": "Full title of the source document.",
        "short": "Short name of the source document, as used in the cite column.",
        "kind": "Type of document. Codes: regulation=EU legislation; guidance=Nature Positive Initiative guidance and reports.",
        "edition": "Which version of the document was used: the consolidated text date, Official Journal reference or "
                   "publication month.",
        "year": "Year of the edition used.",
        "url": "Stable landing page of the source document (EUR-Lex or the Zenodo DOI).",
        "licence": "Terms under which the source document may be reused, as stated by its publisher.",
        "citation": "How to cite the source document.",
        "passages": "Number of passages from this document in passages.parquet.",
    }
    assert set(desc) >= set(p.columns) | set(d.columns), set(p.columns) | set(d.columns) - set(desc)
    cols = {}
    for df in (p, d):
        for c in df.columns:
            if c in cols:
                continue
            col = {"name": c, "type": stac_type(df[c].dtype), "description": desc[c]}
            if c == "doc_id":
                col["values"] = sorted(d.doc_id)
            if c == "kind":
                col["values"] = kinds
            cols[c] = col

    assets = {}
    for fname, df, title, what in (
        ("passages.parquet", p, "Passages", f"{len(p):,} text passages, one row each, from {len(d)} documents."),
        ("documents.parquet", d, "Documents", f"The {len(d)} source documents: title, edition, landing page, licence, "
                                              "citation and passage count."),
    ):
        assets[fname.removesuffix(".parquet")] = {
            "href": f"{PUB}/{NAME}/{fname}",
            "type": "application/vnd.apache.parquet",
            "title": title,
            "description": what,
            "roles": ["data"],
            "file:size": (W / fname).stat().st_size,
            "file:checksum": multihash(W / fname),
            "table:row_count": len(df),
            "table:columns": [{"name": c, "type": cols[c]["type"]} for c in df.columns],
        }

    counts = ", ".join(f"{r.short} {r.passages:,}" for r in d.itertuples())
    sources = "\n".join(f"- {r.short}: {r.title}. Edition: {r.edition}. {r.url}. Terms: {r.licence}."
                        for r in d.itertuples())
    title = "Nature policy methods corpus: EUDR, revised ESRS and Nature Positive Initiative passages"
    description = (
        "Passages of text from the EU Deforestation Regulation (EUDR), the revised European Sustainability Reporting "
        "Standards (ESRS) and the Nature Positive Initiative's State of Nature documents, split into short passages "
        "with citations so that a chat assistant or a search can quote the exact article, recital or page. It was "
        "built for the nature-policy app's chat, and anyone can query it.\n\n"
        f"There are {len(p):,} passages ({counts}). Each row of passages.parquet is one passage with its citation "
        "(cite), its place in the document (part, heading, label, and page for the PDFs) and its text. "
        "documents.parquet describes each source document. Join the two on doc_id:\n\n"
        "```sql\nSELECT p.cite, p.text, d.edition, d.url\n"
        f"FROM read_parquet('{PUB}/{NAME}/passages.parquet') p\n"
        f"JOIN read_parquet('{PUB}/{NAME}/documents.parquet') d USING (doc_id)\n"
        "WHERE p.text ILIKE '%geolocation%' ORDER BY p.doc_id, p.ordinal;\n```\n\n"
        "Sources:\n" + sources + "\n\n"
        "The EU law texts were taken from EUR-Lex HTML. Only the Official Journal text of EU law is authentic; the "
        "consolidated EUDR is a documentation tool with no legal effect. The Nature Positive Initiative documents "
        "were taken from their PDFs, page by page, so page headers and figure text appear in some passages.\n\n"
        f"The corpus was built on {BUILT} (revision 3) by the nature-policy project's corpus/build.py ({BUILD}) and is "
        "published here unchanged.\n\n"
        "Licence: mixed, set by each source and recorded per document in documents.licence. The EU law texts may be "
        "reused under the EUR-Lex reuse policy (Commission Decision 2011/833/EU on the reuse of Commission documents), "
        "with acknowledgement of the source. The Nature Positive Initiative documents are CC BY 4.0: credit the "
        "Nature Positive Initiative and cite the document as documents.citation gives it."
    )
    collection = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/table/v1.2.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/version/v1.2.0/schema.json",
            "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json",
        ],
        "id": f"nature-policy/{NAME}",
        "title": title,
        "description": description,
        "version": VERSION,
        "license": "other",
        "providers": [
            {"name": "European Union (EUR-Lex, Publications Office)", "roles": ["producer", "licensor"],
             "url": "https://eur-lex.europa.eu"},
            {"name": "Nature Positive Initiative", "roles": ["producer", "licensor"],
             "url": "https://www.naturepositive.org"},
            {"name": "Boettiger Lab", "roles": ["processor", "host"], "url": "https://boettiger-lab.github.io"},
        ],
        "keywords": ["EUDR", "deforestation", "ESRS", "CSRD", "sustainability reporting", "Nature Positive Initiative",
                     "state of nature", "TNFD", "text corpus", "regulation"],
        "extent": {"spatial": {"bbox": [[-180, -90, 180, 90]]},
                   "temporal": {"interval": [["2023-06-09T00:00:00Z", "2026-10-31T23:59:59Z"]]}},
        "created": now,
        "updated": now,
        "table:columns": list(cols.values()),
        "links": [
            {"rel": "self", "href": f"{PUB}/{NAME}/collection.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "license", "href": EURLEX_NOTICE, "type": "text/html", "title": "EUR-Lex legal notice (reuse of EU law texts)"},
            {"rel": "license", "href": EU_DECISION, "type": "text/html", "title": "Commission Decision 2011/833/EU on the reuse of Commission documents"},
            {"rel": "license", "href": CC_BY, "type": "text/html", "title": "CC BY 4.0 (Nature Positive Initiative documents)"},
            {"rel": "about", "href": BUILD, "type": "text/html", "title": "Corpus build script"},
            *[{"rel": "via", "href": r.url, "type": "text/html", "title": r.short} for r in d.itertuples()],
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
        "assets": assets,
    }
    rows = "".join(f"| `{r.doc_id}` | {r.short} | {r.edition} | {r.passages:,} |\n" for r in d.itertuples())
    readme = (f"# {title}\n\n{description}\n\n## Documents\n\n| doc_id | Document | Edition | Passages |\n"
              f"|---|---|---|---:|\n{rows}\n## Files\n\n- `{PUB}/{NAME}/passages.parquet`\n"
              f"- `{PUB}/{NAME}/documents.parquet`\n\nThis is text with no geometry, so there are no map tiles or H3 cells.\n")
    (O / NAME).mkdir(parents=True, exist_ok=True)
    (O / NAME / "collection.json").write_text(json.dumps(collection, indent=1, ensure_ascii=False) + "\n")
    (O / NAME / "README.md").write_text(readme)

    node = {
        "type": "Catalog",
        "stac_version": "1.1.0",
        "id": "nature-policy",
        "title": "Nature policy",
        "description": ("Data published for the nature-policy app, which helps companies work through nature-related "
                        "regulation and disclosure (EUDR, ESRS, TNFD). It holds a text corpus of the regulations and "
                        "guidance the app's chat quotes."),
        "links": [
            {"rel": "self", "href": f"{PUB}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": ROOT, "type": "application/json"},
            {"rel": "parent", "href": ROOT, "type": "application/json"},
            {"rel": "child", "href": f"./{NAME}/collection.json", "type": "application/json", "title": title},
            {"rel": "describedby", "href": "./README.md", "type": "text/markdown", "title": "README"},
            {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown", "title": "Agent guide"},
        ],
    }
    node_readme = (f"# Nature policy\n\n{node['description']}\n\n| Collection | Contents |\n|---|---|\n"
                   f"| [Methods corpus](./{NAME}/collection.json) | {len(p):,} passages from {len(d)} documents: "
                   "EUDR, revised ESRS, Nature Positive Initiative |\n")
    href = f"{PUB}/catalog.json"
    if not any(l.get("href") == href for l in root["links"]):
        root["links"].append({"rel": "child", "id": "nature-policy", "href": href, "type": "application/json",
                              "title": node["title"]})
    (O / "catalog.json").write_text(json.dumps(node, indent=1, ensure_ascii=False) + "\n")
    (O / "README.md").write_text(node_readme)
    (O / "root.json").write_text(json.dumps(root, indent=1, ensure_ascii=False) + "\n")
    print(json.dumps({"passages": len(p), "documents": len(d)}))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
