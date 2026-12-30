#!/usr/bin/env python3
"""Run a generated hexbuild Armada recipe end to end: submit each step in dependency order,
wait on Armada's own job-set state, resubmit failed jobs, and stop on what is still failing.

    scripts/armada-run.py catalog/<dataset>/k8s/<name> -c cirrus            # whole recipe
    scripts/armada-run.py <recipe-dir> -c cirrus --from hex                 # a step + its dependants
    scripts/armada-run.py <recipe-dir> -c cirrus --only checksums           # one step
    scripts/armada-run.py <recipe-dir> --dry-run                            # print the plan
    scripts/armada-run.py <recipe-dir> -c main --per-job 12                 # 12 short jobs per pod

Why it exists (#1104): Armada has no DAG (by design, hexbuild#39), so steps were submitted by
hand; completion was judged from pods, which Armada deletes minutes after they finish; a
13,000-job hex file is too large for one submit; and Armada retries nothing, so gap-fill was
a hand-written pass. This script does all four the same way every time.

What it relies on:
  * `armadactl watch <queue> <job-set> --exit-if-inactive` exits when nothing in the set is
    active, and its summary line carries exact Succeeded/Failed/Cancelled counts from the event
    stream. That, not `kubectl get pods`, decides whether a step finished.
  * Every run gets its own job-set suffix (`<jobSetId>-<run-id>`), so a rerun never mixes its
    events with an earlier attempt's.
  * Jobs are fed to Armada through a window: at most --max-in-flight (default 200) of a step's
    jobs are submitted and unfinished at any moment, and the next batch goes in as earlier ones
    end. Submitting everything at once and letting Armada pace it (the #1104 design) is what
    flooded NRP: its queues run with Armada's default settings, so nothing paces small pods,
    and on 2026-12-16 23k jobs submitted in two minutes became pods whose etcd churn stopped
    the control plane for an hour (hexbuild#393). NRP asked for at most ~200 pods at once and
    jobs of 10+ minutes.
  * --per-job K bundles K consecutive jobs into one pod that runs their commands in turn (same
    pod size, K times the runtime, 1/K the pods). A bundle runs every command even when one
    fails, then exits non-zero, and a failed bundle is retried whole. A step that would submit
    more than --max-jobs pods (default 1000) is refused: bundle it, or raise the limit
    knowingly. A step the generator already bundled (hexbuild 0.22.6+ `--chunks-per-job`, jobs
    carrying CNG_UNIT_SCRIPT; hexbuild#411) is left as it is.
  * The window needs this process alive while a step is being fed. If it dies, what was
    submitted runs to completion and nothing more is submitted: it fails safe, never floods.
    Rerunning the step resubmits all of it, so for chunked hex resume with a gap-fill instead.
  * Failed jobs are matched back to their spec by the job id `armadactl submit` prints, in
    order, and resubmitted up to --retries times. Indexed hex jobs past the planner's chunk
    count just exit, so submitting the generator's full count is safe.

It never mints, mounts or deletes credentials, and never submits a setup-bucket step unless the
recipe contains one (private recipes delete it). Needs armadactl (logged in) and PyYAML.
"""
import argparse, concurrent.futures as cf, copy, datetime as dt, glob, math, os, re, shlex, subprocess, sys, tempfile, threading, time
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


def submit(ctx, doc, jobs, jobset, batch, tmpdir, tag=0):
    """Submit `jobs` under `jobset` in files of `batch`; return [(job_id, spec)] in order."""
    out = []
    for i in range(0, len(jobs), batch):
        part = jobs[i:i + batch]
        path = os.path.join(tmpdir, f"{jobset}-{tag + i:06d}.yaml")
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


class Tracker:
    """Follow one job set's event stream in the background and count jobs that have ended.
    Counting from submitted - ended (not from the stream's Queued/Running fields) means a
    stream that lags the submit can only overstate what is in flight, never understate it."""

    def __init__(self, ctx, queue, jobset):
        self.cmd = ["armadactl"] + (["-c", ctx] if ctx else []) + ["watch", queue, jobset]
        self.ended, self.proc, self.stopped = 0, None, False
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        while not self.stopped:
            self.proc = subprocess.Popen(self.cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            for line in self.proc.stdout:
                m = SUMMARY.search(line)
                if m:
                    self.ended = max(self.ended, sum(map(int, m.groups()[4:])))
            self.proc.wait()
            time.sleep(15)  # stream dropped: reattach (it replays the set from the start)

    def stop(self):
        self.stopped = True
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()


def argv(job):
    c = job["podSpec"]["containers"][0]
    return list(c.get("command") or []) + list(c.get("args") or [])


def prebundled(jobs):
    """True when the generator already runs several chunks per job (hexbuild#411): such a job
    loops over CNG_UNIT_SCRIPT, and bundling it again would multiply its runtime."""
    return any(e.get("name") == "CNG_UNIT_SCRIPT"
               for j in jobs for e in j["podSpec"]["containers"][0].get("env") or [])


def per_job(jobs, k):
    """The bundle size to apply to a step: 1 for a step the generator already bundled."""
    return 1 if prebundled(jobs) else k


def bundle(jobs, k, step):
    """Merge each run of k consecutive jobs into one job that runs their commands in turn.
    Only jobs that differ in nothing but their first container's command/args can share a pod."""
    if k > 1 and prebundled(jobs):
        print(f"armada-run: [{step}] the generator already runs several chunks per job; "
              f"not bundling it again with --per-job {k}", file=sys.stderr)
        return jobs
    if k <= 1:
        return jobs

    def shape(j):
        j = copy.deepcopy(j)
        c = j["podSpec"]["containers"][0]
        c.pop("command", None); c.pop("args", None)
        return j

    ref = shape(jobs[0])
    if any(shape(j) != ref for j in jobs[1:]):
        sys.exit(f"armada-run: [{step}] jobs differ in more than their command; cannot bundle with --per-job")
    out = []
    for i in range(0, len(jobs), k):
        part = jobs[i:i + k]
        script = "rc=0\n" + "".join(
            f"echo '== job {i + n + 1} of {len(jobs)}'\n"
            f"{shlex.join(argv(j))} || {{ echo 'job {i + n + 1} failed' >&2; rc=1; }}\n"
            for n, j in enumerate(part)) + "exit $rc\n"
        j = copy.deepcopy(part[0])
        c = j["podSpec"]["containers"][0]
        c.pop("args", None)
        c["command"] = ["bash", "-c", script]
        out.append(j)
    return out


def feed(a, doc, jobs, queue, jobset, tmpdir, step, fh):
    """Submit `jobs` so that no more than a.max_in_flight are unfinished at once."""
    if a.max_in_flight >= len(jobs):
        return submit(a.context, doc, jobs, jobset, a.batch, tmpdir)
    tracker, out, last = Tracker(a.context, queue, jobset), [], 0.0
    try:
        while len(out) < len(jobs):
            room = a.max_in_flight - (len(out) - tracker.ended)
            if room > 0:
                part = jobs[len(out):len(out) + min(room, a.batch)]
                out += submit(a.context, doc, part, jobset, a.batch, tmpdir, tag=len(out))
            elif time.time() - last > 600:
                log(f"[{step}] {len(out)}/{len(jobs)} submitted, {tracker.ended} ended", fh)
                last = time.time()
            time.sleep(15)
    finally:
        tracker.stop()
    return out


def load_step(paths):
    """One job-set doc for a step, joining the jobs of a step split across files."""
    docs = [yaml.safe_load(open(p)) for p in paths]
    return {**docs[0], "jobs": [j for d in docs for j in d["jobs"]]}


def run_step(step, paths, a, run_id, fh, tmpdir):
    doc = load_step(paths)
    queue, base = doc["queue"], doc["jobSetId"]
    pending = bundle([copy.deepcopy(j) for j in doc["jobs"]], a.per_job, step)
    for attempt in range(a.retries + 1):
        jobset = f"{base}-{run_id}" + (f"-r{attempt}" if attempt else "")
        log(f"[{step}] feeding {len(pending)} job(s) as {jobset}, at most {a.max_in_flight} in flight", fh)
        submitted = feed(a, doc, pending, queue, jobset, tmpdir, step, fh)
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
    ap.add_argument("--max-in-flight", type=int, default=200,
                    help="most jobs of one step submitted and unfinished at once (default 200)")
    ap.add_argument("--per-job", type=int, default=1,
                    help="bundle this many consecutive jobs into each pod, run in turn (default 1)")
    ap.add_argument("--max-jobs", type=int, default=1000,
                    help="refuse a step that would submit more pods than this (default 1000); "
                         "aim for pods of 10+ minutes with --per-job")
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
    too_many = []
    for s in order:
        step_jobs = load_step(steps[s])["jobs"]
        jobs = len(step_jobs)
        pods = math.ceil(jobs / max(per_job(step_jobs, a.per_job), 1))
        files = ", ".join(os.path.basename(p) for p in steps[s])
        print(f"  {s:18s} {jobs:6d} job(s) -> {pods:6d} pod(s)  after: {', '.join(d for d in after[s] if d in order) or '-'}  ({files})")
        if pods > a.max_jobs:
            too_many.append(f"{s} ({pods} pods)")
    if too_many:
        sys.exit(f"armada-run: {', '.join(too_many)} over --max-jobs {a.max_jobs}. Thousands of short pods "
                 "overload NRP's control plane (hexbuild#393): bundle with --per-job so each pod runs 10+ "
                 "minutes, or raise --max-jobs if the pods are already long.")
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
