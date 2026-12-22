#!/usr/bin/env python3
"""Refuse a pod spec that could put the account outside NRP's usage policy.

NRP checks every running pod older than 30 minutes that is not opportunistic: memory use must
stay within 20-150% of the request (pods requesting over 2 GiB), CPU within 20-200% (pods
requesting over 1 core), GPU above 40%. Past 4 pods outside the ranges, NRP's admission webhook
locks the whole account, and repeated violations can get it banned. Our rule is zero.

A pod spec passes only if one of these holds:

  1. it runs at `priorityClassName: opportunistic` (exempt from the check; the right class for
     pods under about an hour; pass `--priority-class opportunistic` to cng-datasets);
  2. it is small: at most 1 CPU and 2 GiB requested, and no GPU (exempt on every resource);
  3. it carries a measurement from a probe run, as a pod-template annotation

         geo-workflows/measured-use: "cpu=1.2 mem=1.9Gi"

     and its requests sit inside the policy with margin: measured memory at least 40% of the
     memory request, measured CPU at least 40% of the CPU request (when over the exempt size).
     The measurement is the average over the probe pod's run (`kubectl top` or Prometheus),
     not a guess. A GPU pod always needs one.

Anything else is refused. A cng-datasets hex fan-out at the generator's default priority and
memory is refused until it is probed or made opportunistic: that shape put the account out of
policy on 2026-12-22.

    check-job-policy.py FILE...          # YAML manifests (Job, Pod, CronJob, Deployment, ...;
                                         # a ConfigMap's embedded manifests are checked too)
    check-job-policy.py --base origin/main   # catalog YAMLs this branch changed

Exit status 1 when any pod spec is refused.
"""
import pathlib
import re
import subprocess
import sys

import yaml

ANNOTATION = "geo-workflows/measured-use"
MARGIN = 0.40          # measured / request must be at least this (policy floor is 0.20)
CEIL = 1.50            # measured / request above this is outside the policy too
GIB = 1024 ** 3


def cpu_cores(q) -> float:
    q = str(q)
    return float(q[:-1]) / 1000 if q.endswith("m") else float(q)


def mem_bytes(q) -> float:
    q = str(q)
    units = {"Ki": 1024, "Mi": 1024 ** 2, "Gi": GIB, "Ti": 1024 ** 4,
             "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12}
    for u in sorted(units, key=len, reverse=True):
        if q.endswith(u):
            return float(q[: -len(u)]) * units[u]
    return float(q)


def templates(doc):
    """Yield (label, pod-template metadata, pod spec) for every pod a manifest makes."""
    if not isinstance(doc, dict):
        return
    kind, spec = doc.get("kind"), doc.get("spec") or {}
    name = f"{kind}/{(doc.get('metadata') or {}).get('name', '?')}"
    if kind == "Pod":
        yield name, doc.get("metadata") or {}, spec
    elif kind in ("Job", "Deployment", "StatefulSet", "DaemonSet", "ReplicaSet"):
        t = spec.get("template") or {}
        yield name, t.get("metadata") or {}, t.get("spec") or {}
    elif kind == "CronJob":
        t = ((spec.get("jobTemplate") or {}).get("spec") or {}).get("template") or {}
        yield name, t.get("metadata") or {}, t.get("spec") or {}
    elif kind == "ConfigMap":
        for key, text in (doc.get("data") or {}).items():
            if key.endswith((".yaml", ".yml")):
                for inner in safe_docs(text):
                    for label, meta, ps in templates(inner):
                        yield f"{name}[{key}] {label}", meta, ps


def safe_docs(text):
    try:
        return [d for d in yaml.safe_load_all(text) if d]
    except yaml.YAMLError:
        return []


def parse_measured(value: str):
    out = {}
    for part in str(value).split():
        k, _, v = part.partition("=")
        if k == "cpu":
            out["cpu"] = cpu_cores(v)
        elif k == "mem":
            out["mem"] = mem_bytes(v)
    return out


def check_pod(meta: dict, spec: dict) -> list[str]:
    """Return the reasons a pod spec is refused (empty when it passes)."""
    if spec.get("priorityClassName") == "opportunistic":
        return []
    req_cpu = req_mem = req_gpu = 0.0
    for c in (spec.get("containers") or []):
        r = (c.get("resources") or {}).get("requests") or {}
        lim = (c.get("resources") or {}).get("limits") or {}
        # Kubernetes copies a limit into an unset request.
        req_cpu += cpu_cores(r.get("cpu", lim.get("cpu", 0)))
        req_mem += mem_bytes(r.get("memory", lim.get("memory", 0)))
        req_gpu += float(r.get("nvidia.com/gpu", lim.get("nvidia.com/gpu", 0)))
    checked_cpu, checked_mem = req_cpu > 1, req_mem > 2 * GIB
    if not (checked_cpu or checked_mem or req_gpu):
        return []
    size = f"requests {req_cpu:g} CPU, {req_mem / GIB:g} GiB" + (f", {req_gpu:g} GPU" if req_gpu else "")
    measured = (meta.get("annotations") or {}).get(ANNOTATION)
    if not measured:
        return [f"default priority and {size}, with no {ANNOTATION} annotation. Run it at "
                f"priorityClassName: opportunistic (pods under about an hour), or probe a "
                f"pod and record its measured use"]
    m = parse_measured(measured)
    bad = []
    for res, req, on, unit, scale in (("mem", req_mem, checked_mem, "GiB", GIB),
                                      ("cpu", req_cpu, checked_cpu, "CPU", 1)):
        if not on:
            continue
        if res not in m:
            bad.append(f"{ANNOTATION} lacks {res}= ({size})")
            continue
        ratio = m[res] / req
        if not MARGIN <= ratio <= CEIL:
            bad.append(f"measured {res} {m[res] / scale:.2f} {unit} is {100 * ratio:.0f}% of the "
                       f"{req / scale:g} {unit} request; size the request so use is "
                       f"{100 * MARGIN:.0f}-{100 * CEIL:.0f}% of it")
    return bad


def check_file(path: pathlib.Path) -> list[str]:
    try:
        docs = [d for d in yaml.safe_load_all(path.read_text()) if d]
    except (yaml.YAMLError, OSError) as e:
        return [f"{path}: cannot parse ({e.__class__.__name__}); refusing"]
    out = []
    for doc in docs:
        for label, meta, spec in templates(doc):
            for reason in check_pod(meta, spec):
                out.append(f"{path}: {label}: {reason}")
    return out


def changed(base: str) -> list[pathlib.Path]:
    res = subprocess.run(["git", "diff", "--name-only", "--diff-filter=AMR", f"{base}...HEAD"],
                         capture_output=True, text=True, check=True).stdout
    return [pathlib.Path(p) for p in res.split()
            if p.startswith("catalog/") and re.search(r"\.ya?ml$", p)
            and not pathlib.Path(p).name.startswith("armada-")]


def main(argv: list[str]) -> int:
    if argv[1:2] == ["--base"] and len(argv) == 3:
        paths = changed(argv[2])
    elif argv[1:] and not argv[1].startswith("-"):
        paths = [pathlib.Path(a) for a in argv[1:]]
    else:
        print(__doc__, file=sys.stderr)
        return 2
    bad = []
    for p in paths:
        if p.is_file():
            bad += check_file(p)
    for b in bad:
        print(b)
    if bad:
        print(f"\n{len(bad)} pod spec(s) refused: they could put the account outside NRP's usage "
              f"policy. See scripts/check-job-policy.py and skill pod-preemption.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
