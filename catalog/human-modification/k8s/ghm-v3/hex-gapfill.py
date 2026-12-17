#!/usr/bin/env python3
"""Write an Armada job set holding only the hex chunks of a --years recipe that never finished.

    hex-gapfill.py change/ns            # writes change/ns/gapfill/armada-<name>-hex.yaml
    ../../../../scripts/armada-run.py change/ns/gapfill --only hex

Job k of the generated hex files (in file order) is completion index k: year YEARS[k // N],
chunk k % N. Every chunk writes hex-chunks/year=<y>/_manifest/chunk-<unit>.parquet whether or
not it found data, so the missing set is the expected set minus the markers on S3: enumerated,
never counted (skill armada-pipeline). Needs only the public listing, no credentials.
Exits 0 when nothing is missing, 1 when it wrote a job set.

`cng-datasets gapfill` does this for one chunks directory; it does not know the year=
partitioning a --years recipe adds, so this walks it per year.
"""
import glob, os, re, sys, urllib.parse, urllib.request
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


def main(recipe):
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
    os.makedirs(os.path.join(recipe, "gapfill"), exist_ok=True)
    path = os.path.join(recipe, "gapfill", f"armada-{name}-hex.yaml")
    with open(path, "w") as fh:
        yaml.safe_dump({**{k: v for k, v in docs[0].items() if k != "jobs"},
                        "jobSetId": docs[0]["jobSetId"] + "-gapfill",
                        "jobs": [jobs[i] for i in missing]}, fh, sort_keys=False)
    print(f"{len(missing)} missing chunk(s) -> {path}")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
