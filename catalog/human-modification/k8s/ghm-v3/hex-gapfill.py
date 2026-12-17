#!/usr/bin/env python3
"""Write an Armada job set holding only the hex chunks of a --years recipe that never finished.

    hex-gapfill.py change/ns [--per-job 12]   # writes change/ns/gapfill/armada-<name>-hex.yaml
    ../../../../scripts/armada-run.py change/ns/gapfill --only hex

Job k of the generated hex files (in file order) is completion index k: year YEARS[k // N],
chunk k % N. Every chunk writes hex-chunks/year=<y>/_manifest/chunk-<unit>.parquet whether or
not it found data, so the missing set is the expected set minus the markers on S3: enumerated,
never counted (skill armada-pipeline). Needs only the public listing, no credentials.
Exits 0 when nothing is missing, 1 when it wrote a job set.

Chunks are BUNDLED: each Armada job works through --per-job chunks in turn (default 12, about
15-22 minutes at 30-110 s a chunk), at the same 8Gi footprint. One pod per chunk (~75 s each)
was 29k pods on 2026-12-16, and the etcd writes of that pod churn stopped NRP's control plane for
an hour; NRP asked for jobs of 10+ minutes, spread out. Staying under 30 minutes also keeps the
pods inside the usage check's exemption. A bundle runs every chunk even when one fails, then
exits non-zero; the next gap-fill pass resubmits only what still has no marker.

DEVIATION from generated output (boettiger-lab/datasets#393): the bundling.
`cng-datasets gapfill` does this for one chunks directory; it does not know the year=
partitioning a --years recipe adds, so this walks it per year.
"""
import argparse, copy, glob, os, re, sys, urllib.parse, urllib.request
import yaml

LIST = "https://s3-west.nrp-nautilus.io/{bucket}/?list-type=2&prefix={prefix}"


def keys(bucket, prefix):
    out, token = set(), None
    while True:
        url = LIST.format(bucket=bucket, prefix=urllib.parse.quote(prefix))
        if token:
            url += "&continuation-token=" + urllib.parse.quote(token)
        body = urllib.request.urlopen(url).read().decode()
        out |= set(re.findall(r"<Key>([^<]+)</Key>", body))
        m = re.search(r"<NextContinuationToken>([^<]+)<", body)
        if not m:
            return out
        token = m.group(1)


def bundle(job, template, indices):
    """`job` re-pointed at a list of completion indices, run one after another."""
    job = copy.deepcopy(job)
    body = template.replace("${JOB_COMPLETION_INDEX}", "${IDX}")
    script = ("rc=0\n"
              f"for IDX in {' '.join(map(str, indices))}; do\n"
              "  echo \"== completion index $IDX\"\n"
              f"  ( {body.strip()}\n  ) || {{ echo \"index $IDX failed\" >&2; rc=1; }}\n"
              "done\nexit $rc\n")
    job["podSpec"]["containers"][0]["command"] = ["bash", "-c", script]
    return job


def main(recipe, per_job=12):
    files = sorted(f for f in glob.glob(os.path.join(recipe, "armada-*-hex-[0-9][0-9][0-9][0-9].yaml")))
    docs = [yaml.safe_load(open(f)) for f in files]
    jobs = [j for d in docs for j in d["jobs"]]
    cmd = jobs[0]["podSpec"]["containers"][0]["command"][-1]
    years = re.search(r"YEARS=\(([^)]*)\)", cmd).group(1).split()
    n = int(re.search(r"run year by year, (\d+) per year", cmd).group(1))
    out = re.search(r"--output-parquet s3://([^/]+)/(\S+?)year=", cmd)
    bucket, prefix = out.group(1), out.group(2)
    assert len(jobs) == n * len(years), (len(jobs), n, years)

    # A merged year has no chunks left (merge-chunks deletes them), so the usage file the merge
    # writes beside the dataset is what marks it done.
    ds = prefix.removesuffix("/hex-chunks/")
    merged = keys(bucket, f"{ds}.year=")
    missing = []
    for yi, y in enumerate(years):
        if f"{ds}.year={y}.usage.json" in merged:
            print(f"year={y}: merged")
            continue
        have = keys(bucket, f"{prefix}year={y}/_manifest/")
        miss = [u for u in range(n) if f"{prefix}year={y}/_manifest/chunk-{u}.parquet" not in have]
        print(f"year={y}: {n - len(miss)}/{n} chunks done")
        missing += [yi * n + u for u in miss]
    if not missing:
        return 0
    name = re.match(r"armada-(.+)-hex-\d{4}\.yaml$", os.path.basename(files[0])).group(1)
    k8s = yaml.safe_load(open(os.path.join(recipe, f"{name}-hex.yaml")))
    template = k8s["spec"]["template"]["spec"]["containers"][0]["command"][-1]
    bundles = [bundle(jobs[0], template, missing[i:i + per_job])
               for i in range(0, len(missing), per_job)]
    os.makedirs(os.path.join(recipe, "gapfill"), exist_ok=True)
    path = os.path.join(recipe, "gapfill", f"armada-{name}-hex.yaml")
    with open(path, "w") as fh:
        yaml.safe_dump({**{k: v for k, v in docs[0].items() if k != "jobs"},
                        "jobSetId": docs[0]["jobSetId"] + "-gapfill",
                        "jobs": bundles}, fh, sort_keys=False)
    print(f"{len(missing)} missing chunk(s) in {len(bundles)} job(s) -> {path}")
    return 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("recipe")
    ap.add_argument("--per-job", type=int, default=12)
    a = ap.parse_args()
    sys.exit(main(a.recipe, a.per_job))
