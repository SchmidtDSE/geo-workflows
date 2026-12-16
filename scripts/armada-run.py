#!/usr/bin/env python3
"""Run a generated cng-datasets Armada recipe end to end: submit each step in dependency order,
wait on Armada's own job-set state, resubmit failed jobs, and stop on what is still failing.

    scripts/armada-run.py catalog/<dataset>/k8s/<name> -c cirrus            # whole recipe
    scripts/armada-run.py <recipe-dir> -c cirrus --from hex                 # a step + its dependants
    scripts/armada-run.py <recipe-dir> -c cirrus --only checksums           # one step
    scripts/armada-run.py <recipe-dir> --dry-run                            # print the plan

Why it exists (#1104): Armada has no DAG (by design, datasets#39), so steps were submitted by
hand; completion was judged from pods, which Armada deletes minutes after they finish; a
13,000-job hex file is too large for one submit; and Armada retries nothing, so gap-fill was
a hand-written pass. This script does all four the same way every time.

What it relies on:
  * `armadactl watch <queue> <job-set> --exit-if-inactive` exits when nothing in the set is
    active, and its summary line carries exact Succeeded/Failed/Cancelled counts from the event
    stream. That, not `kubectl get pods`, decides whether a step finished.
  * Every run gets its own job-set suffix (`<jobSetId>-<run-id>`), so a rerun never mixes its
    events with an earlier attempt's.
  * Large job files are cut into submits of --batch jobs (default 500) and all submitted at
    once: Armada paces them by free capacity, which in #1104 beat any client-side window.
  * Failed jobs are matched back to their spec by the job id `armadactl submit` prints, in
    order, and resubmitted up to --retries times. Indexed hex jobs past the planner's chunk
    count just exit, so submitting the generator's full count is safe.

It never mints, mounts or deletes credentials, and never submits a setup-bucket step unless the
recipe contains one (private recipes delete it). Needs armadactl (logged in) and PyYAML.
"""
import argparse, concurrent.futures as cf, copy, datetime as dt, glob, os, re, subprocess, sys, tempfile, time
import yaml

# Dependency order. Steps in one stage run concurrently; a stage starts when its `after` steps
# have finished. Steps absent from the recipe are skipped.
DAG = [
    ("setup-bucket", []),
    ("convert", ["setup-bucket"]),
    ("preprocess-cog", ["setup-bucket"]),  # raster: build the WGS84 COG(s)
    ("plan", ["convert"]),
    ("hex", ["plan", "convert", "preprocess-cog"]),
    ("pmtiles", ["convert"]),
    ("pmtiles-parts", ["convert"]),
    ("pmtiles-overview", ["convert"]),
    ("repartition", ["hex"]),
    ("merge", ["hex"]),                    # raster: sub-h0 chunks -> one file per h0
    ("render", ["preprocess-cog"]),
    ("pmtiles-merge", ["pmtiles-parts", "pmtiles-overview"]),
    ("checksums", ["repartition", "merge", "render", "pmtiles", "pmtiles-merge"]),
]
SUMMARY = re.compile(r"Queued:\s*(\d+), Leased:\s*(\d+), Pending:\s*(\d+), Running:\s*(\d+), "
                     r"Succeeded:\s*(\d+), Failed:\s*(\d+), Cancelled:\s*(\d+)")
FAILED_ID = re.compile(r"JobFailedEvent, job id: (\w+)")
SUBMITTED = re.compile(r"Submitted job with id (\w+)")


def log(msg, fh=None):
    line = f"{dt.datetime.now():%H:%M:%S} {msg}"
    print(line, flush=True)
    if fh:
        fh.write(line + "\n"); fh.flush()


def discover(recipe):
    """Map each step to its job file(s). A big step can be split across armada-<name>-<step>-NNNN.yaml
    files (the raster generator writes 500 jobs per file); those make up one step."""
    steps = {}
    for f in sorted(glob.glob(os.path.join(recipe, "armada-*.yaml"))):
        m = re.match(r"armada-(.+?)(?:-\d{4})?\.yaml$", os.path.basename(f))
        for step, _ in sorted(DAG, key=lambda s: -len(s[0])):  # longest suffix first
            if m.group(1).endswith("-" + step):
                steps.setdefault(step, []).append(f)
                break
        else:
            sys.exit(f"armada-run: {f} matches no known step; extend DAG in {__file__}")
    return steps


def effective_deps(step, present, dag=dict(DAG)):
    """Dependencies that exist in the recipe, looking through absent steps: with no
    repartition step, checksums waits on hex (repartition's own dependency) instead."""
    out = set()
    for d in dag[step]:
        out |= {d} if d in present else effective_deps(d, present)
    return out


def error_tail(text):
    """The last 'Final run error' block of a watch log, or its last lines."""
    i = text.rfind("Job failed:")
    if i < 0:
        return "\n".join(text.strip().splitlines()[-4:])
    block = re.split(r"\n\w{3}\s+\d+ \d\d:\d\d:\d\d \|", text[i:], maxsplit=1)[0]
    return block.strip()[:800]


def armadactl(ctx, *args, timeout=None):
    cmd = ["armadactl"] + (["-c", ctx] if ctx else []) + list(args)
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def submit(ctx, doc, jobs, jobset, batch, tmpdir):
    """Submit `jobs` under `jobset` in files of `batch`; return [(job_id, spec)] in order."""
    out = []
    for i in range(0, len(jobs), batch):
        part = jobs[i:i + batch]
        path = os.path.join(tmpdir, f"{jobset}-{i // batch:04d}.yaml")
        with open(path, "w") as fh:
            yaml.safe_dump({**{k: v for k, v in doc.items() if k != "jobs"}, "jobSetId": jobset, "jobs": part},
                           fh, sort_keys=False)
        for attempt in range(3):  # the API can drop a call (10 s deadline, k3s restart, ...)
            r = armadactl(ctx, "submit", path, timeout=120)
            ids = SUBMITTED.findall(r.stdout + r.stderr)
            if r.returncode == 0 and len(ids) == len(part):
                break
            if ids:  # partial submit: never resubmit blindly, that would duplicate jobs
                sys.exit(f"armada-run: {path}: {len(ids)} of {len(part)} jobs submitted; inspect before rerunning\n{r.stderr}")
            time.sleep(10 * (attempt + 1))
        else:
            sys.exit(f"armada-run: submit failed for {path}:\n{r.stdout}{r.stderr}")
        out += list(zip(ids, part))
    return out


def watch(ctx, queue, jobset, expected):
    """Block until all `expected` jobs in the set have ended; return (counts, failed ids, tail).
    Requiring every job to be accounted for guards against an early exit when the event
    stream has not yet caught up with the submit (nothing active is not the same as done)."""
    while True:
        r = armadactl(ctx, "watch", queue, jobset, "--exit-if-inactive")
        text = r.stdout + r.stderr
        sums = SUMMARY.findall(text)
        if r.returncode == 0 and sums:
            q, l, p, run, ok, bad, cancel = map(int, sums[-1])
            if q + l + p + run == 0 and ok + bad + cancel >= expected:
                return ({"succeeded": ok, "failed": bad, "cancelled": cancel},
                        set(FAILED_ID.findall(text)), error_tail(text))
        time.sleep(15)  # watch dropped, or events still arriving: reattach


def load_step(paths):
    """One job-set doc for a step, joining the jobs of a step split across files."""
    docs = [yaml.safe_load(open(p)) for p in paths]
    return {**docs[0], "jobs": [j for d in docs for j in d["jobs"]]}


def run_step(step, paths, a, run_id, fh, tmpdir):
    doc = load_step(paths)
    queue, base = doc["queue"], doc["jobSetId"]
    pending = [copy.deepcopy(j) for j in doc["jobs"]]
    for attempt in range(a.retries + 1):
        jobset = f"{base}-{run_id}" + (f"-r{attempt}" if attempt else "")
        log(f"[{step}] submitting {len(pending)} job(s) as {jobset}", fh)
        submitted = submit(a.context, doc, pending, jobset, a.batch, tmpdir)
        counts, failed_ids, tail = watch(a.context, queue, jobset, len(submitted))
        log(f"[{step}] {jobset}: {counts}", fh)
        if counts["cancelled"]:
            log(f"[{step}] {counts['cancelled']} job(s) cancelled; not retrying a cancellation", fh)
            return False
        if not counts["failed"]:
            return True
        by_id = dict(submitted)
        pending = [by_id[i] for i in failed_ids if i in by_id]
        if len(pending) != counts["failed"]:
            log(f"[{step}] {counts['failed']} failed but {len(pending)} matched to specs; stopping\n{tail}", fh)
            return False
        log(f"[{step}] {len(pending)} failed; last error:\n{tail}", fh)
        if len(pending) > a.max_retry_jobs:
            log(f"[{step}] more than {a.max_retry_jobs} failures looks systematic, not transient; stopping", fh)
            return False
    log(f"[{step}] still failing after {a.retries} retr{'y' if a.retries == 1 else 'ies'}", fh)
    return False


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("recipe")
    ap.add_argument("-c", "--context", help="armadactl context (e.g. cirrus); default: current")
    ap.add_argument("--from", dest="start", help="run this step and the steps that depend on it")
    ap.add_argument("--only", action="append", help="run only these steps (repeatable)")
    ap.add_argument("--batch", type=int, default=500, help="jobs per submit call (default 500)")
    ap.add_argument("--retries", type=int, default=2, help="resubmit failed jobs this many times (default 2)")
    ap.add_argument("--max-retry-jobs", type=int, default=50,
                    help="stop instead of retrying when more jobs than this fail in one pass (default 50)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    steps = discover(a.recipe)
    if "repartition" in steps and "hex" not in steps:  # a big hex file is often .gitignored
        sys.exit(f"armada-run: {a.recipe} has repartition but no armada-*-hex.yaml; regenerate it first")
    order = [s for s, _ in DAG if s in steps]
    after = {s: effective_deps(s, set(steps)) for s in steps}
    if a.only:
        order = [s for s in order if s in a.only]
    elif a.start:
        if a.start not in order:
            sys.exit(f"armada-run: --from {a.start}: not in recipe ({', '.join(order)})")
        keep = {a.start}
        for s in order:  # DAG order is topological, so one pass collects every descendant
            if after[s] & keep:
                keep.add(s)
        order = [s for s in order if s in keep]
    done = set(steps) - set(order)  # steps skipped by --from/--only count as finished

    run_id = dt.datetime.now().strftime("%m%d%H%M%S")
    for s in order:
        jobs = len(load_step(steps[s])["jobs"])
        files = ", ".join(os.path.basename(p) for p in steps[s])
        print(f"  {s:18s} {jobs:6d} job(s)  after: {', '.join(d for d in after[s] if d in order) or '-'}  ({files})")
    if a.dry_run:
        return
    logpath = os.path.join(a.recipe, f".armada-run-{run_id}.log")
    with open(logpath, "w") as fh, tempfile.TemporaryDirectory() as tmpdir, cf.ThreadPoolExecutor() as pool:
        log(f"run {run_id}: {' -> '.join(order)} (log {logpath})", fh)
        running = {}
        while order or running:
            for s in [s for s in order if all(d in done for d in after[s])]:
                order.remove(s)
                running[pool.submit(run_step, s, steps[s], a, run_id, fh, tmpdir)] = s
            if not running:
                sys.exit(f"armada-run: blocked; remaining steps {order} wait on unfinished dependencies")
            fin, _ = cf.wait(running, return_when=cf.FIRST_COMPLETED)
            for f in fin:
                s = running.pop(f)
                if not f.result():
                    log(f"FAILED at {s}; steps that depend on it were not run. Fix, then --from {s}", fh)
                    pool.shutdown(wait=True, cancel_futures=True)
                    sys.exit(1)
                done.add(s)
                log(f"[{s}] done", fh)
        log(f"run {run_id}: all steps succeeded", fh)


if __name__ == "__main__":
    main()
