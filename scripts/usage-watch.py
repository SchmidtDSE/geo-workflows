#!/usr/bin/env python3
"""Watch running pods against NRP's usage policy and stop a job before it breaks it.

NRP checks every running pod older than 30 minutes that is not opportunistic: memory use within
20-150% of the request (pods requesting over 2 GiB), CPU within 20-200% (over 1 core), GPU above
40%. Past 4 pods outside, its admission webhook locks the whole account, and then even
suspending the offending job is refused. So this acts early: from --min-age minutes (default
10), a pod whose use is outside the ranges counts, while there is still time to stop it.

    usage-watch.py                       # one pass over geo-workflows; exit 1 on any finding
    usage-watch.py --follow              # every 5 minutes until interrupted
    usage-watch.py --follow --enforce    # also suspend the Job that owns a pod found outside

Run `--follow --enforce` (in tmux, or as a background task) for as long as any
non-opportunistic job you submitted is running. Use comes from NRP's Prometheus, averaged over
the last 10 minutes; the portal's measurement may differ, so treat a value near a boundary as
outside. Suspending ends the job's running pods; resubmit at opportunistic priority or with
requests sized to the measured use (scripts/check-job-policy.py).
"""
import argparse
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

PROM = "https://prometheus.nrp-nautilus.io/api/v1/query"
GIB = 1024 ** 3
WINDOW = "10m"
# The policy's bands, narrowed so a pod near an edge counts as outside.
MEM_BAND = (25, 140)
CPU_BAND = (25, 190)
GPU_FLOOR = 45


def cpu_cores(q):
    q = str(q)
    return float(q[:-1]) / 1000 if q.endswith("m") else float(q)


def mem_bytes(q):
    q = str(q)
    units = {"Ki": 1024, "Mi": 1024 ** 2, "Gi": GIB, "Ti": 1024 ** 4,
             "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12}
    for u in sorted(units, key=len, reverse=True):
        if q.endswith(u):
            return float(q[: -len(u)]) * units[u]
    return float(q)


def prom(query):
    url = PROM + "?" + urllib.parse.urlencode({"query": query})
    with urllib.request.urlopen(url, timeout=60) as r:
        data = json.load(r)
    out = {}
    for row in data["data"]["result"]:
        m = row["metric"]
        key = (m.get("namespace") or m.get("exported_namespace"), m.get("pod") or m.get("exported_pod"))
        out[key] = out.get(key, 0.0) + float(row["value"][1])
    return out


def kubectl(*args):
    return subprocess.run(["kubectl", *args], capture_output=True, text=True)


def owning_job(pod):
    for ref in pod["metadata"].get("ownerReferences", []):
        if ref.get("kind") == "Job":
            return ref["name"]
    return pod["metadata"].get("labels", {}).get("job-name")


def scan(ns, min_age):
    res = kubectl("-n", ns, "get", "pods", "-o", "json")
    if res.returncode:
        sys.exit(f"cannot read pods in {ns}: {res.stderr.strip()}")
    sel = f'namespace="{ns}",container!=""'
    mem = prom(f'sum by (namespace, pod) (avg_over_time(container_memory_working_set_bytes{{{sel}}}[{WINDOW}]))')
    cpu = prom(f'sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{{{sel}}}[{WINDOW}]))')
    gpu = prom(f'avg by (namespace, pod) (avg_over_time(DCGM_FI_DEV_GPU_UTIL{{namespace="{ns}"}}[{WINDOW}]))')
    now = datetime.now(timezone.utc)
    found = []
    for pod in json.loads(res.stdout)["items"]:
        spec, status = pod["spec"], pod.get("status", {})
        name = pod["metadata"]["name"]
        if status.get("phase") != "Running" or spec.get("priority", 0) < 0 or not status.get("startTime"):
            continue
        age = (now - datetime.fromisoformat(status["startTime"].replace("Z", "+00:00"))).total_seconds() / 60
        if age < min_age:
            continue
        rc = rm = rg = 0.0
        for c in spec.get("containers", []):
            r = c.get("resources", {}).get("requests", {})
            rc += cpu_cores(r.get("cpu", 0))
            rm += mem_bytes(r.get("memory", 0))
            rg += float(r.get("nvidia.com/gpu", 0))
        bad, notes = [], []
        if rm > 2 * GIB:
            pct = 100 * mem.get((ns, name), 0.0) / rm
            notes.append(f"mem {pct:.0f}% of {rm / GIB:g}Gi")
            if not MEM_BAND[0] <= pct <= MEM_BAND[1]:
                bad.append("memory")
        if rc > 1:
            pct = 100 * cpu.get((ns, name), 0.0) / rc
            notes.append(f"cpu {pct:.0f}% of {rc:g}")
            if not CPU_BAND[0] <= pct <= CPU_BAND[1]:
                bad.append("cpu")
        if rg > 0:
            g = gpu.get((ns, name))
            notes.append(f"gpu {g if g is not None else '?'}%")
            if g is None or g < GPU_FLOOR:
                bad.append("gpu")
        if bad:
            found.append((name, owning_job(pod), age, ", ".join(notes), bad))
    return found


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-n", "--namespace", default="geo-workflows")
    ap.add_argument("--min-age", type=float, default=10, help="minutes (NRP exempts pods under 30)")
    ap.add_argument("--follow", action="store_true")
    ap.add_argument("--interval", type=float, default=5, help="minutes between passes")
    ap.add_argument("--enforce", action="store_true", help="suspend the Job owning a pod found outside")
    a = ap.parse_args()
    while True:
        found = scan(a.namespace, a.min_age)
        stamp = datetime.now(timezone.utc).strftime("%H:%M:%SZ")
        if not found:
            print(f"{stamp} {a.namespace}: no running pod outside the policy", flush=True)
        jobs = set()
        for name, job, age, notes, bad in found:
            print(f"{stamp} OUTSIDE {a.namespace}/{name} age {age:.0f}m {notes} ({', '.join(bad)}) job={job}", flush=True)
            if job:
                jobs.add(job)
        if a.enforce:
            for job in sorted(jobs):
                r = kubectl("-n", a.namespace, "patch", "job", job, "--type=merge", "-p", '{"spec":{"suspend":true}}')
                print(f"{stamp} suspend job/{job}: " + (r.stdout.strip() or r.stderr.strip()), flush=True)
        if not a.follow:
            return 1 if found else 0
        time.sleep(60 * a.interval)


if __name__ == "__main__":
    sys.exit(main())
