#!/usr/bin/env python3
"""Apply a Job, then the ConfigMap it mounts, owned by that Job, so the ConfigMap is
deleted with it (NRP policy: Kubernetes objects are not storage; an object one Job needs
carries an ownerReference to it). Jobs here set ttlSecondsAfterFinished, so the
ConfigMap goes when the finished Job does.

    # a cng-datasets recipe: the orchestrator mounts <name>-yamls from configmap.yaml
    scripts/job-configmap.py catalog/<ds>/k8s/<name>/workflow.yaml \
        --configmap catalog/<ds>/k8s/<name>/configmap.yaml

    # a hand-rolled job that mounts a short script
    scripts/job-configmap.py catalog/<ds>/k8s/<name>/<job>.yaml \
        --name <job>-script --from-file catalog/<ds>/k8s/<name>/fix.py

A ConfigMap holds configuration only: Job manifests and short scripts. Never data, STAC
files or inputs, which go to S3 or are generated inside the job; the helper refuses one
over 256 KiB. Prefer fetching a committed script from GitHub at a pinned commit over a
ConfigMap at all (AGENTS.md, "Getting files into a job").

The Job is applied first. Its pod waits in ContainerCreating until the ConfigMap exists,
which takes a second; kubelet retries the mount.
"""
import argparse
import json
import os
import pathlib
import subprocess
import sys


def _yaml():
    import yaml  # PyYAML; imported here so the module loads without it
    return yaml

MAX_BYTES = 256 * 1024


def kubectl(*args, stdin=None):
    p = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if p.returncode:
        sys.exit(f"kubectl {' '.join(args)}: {p.stderr.strip()}")
    return p.stdout


def job_doc(path):
    jobs = [d for d in _yaml().safe_load_all(open(path)) if d and d.get("kind") == "Job"]
    if len(jobs) != 1:
        sys.exit(f"{path}: expected exactly one Job, found {len(jobs)}")
    return jobs[0]


def mounted(job):
    spec = job["spec"]["template"]["spec"]
    return {v["configMap"]["name"] for v in spec.get("volumes") or [] if "configMap" in v}


def build_configmap(args, ns):
    if args.configmap:
        docs = [d for d in _yaml().safe_load_all(open(args.configmap)) if d]
        if len(docs) != 1 or docs[0].get("kind") != "ConfigMap":
            sys.exit(f"{args.configmap}: expected exactly one ConfigMap")
        cm = docs[0]
    else:
        if not args.name or not args.from_file:
            sys.exit("give --configmap, or --name with --from-file")
        data = {}
        for f in args.from_file:
            key, _, path = f.rpartition("=") if "=" in f else (os.path.basename(f), "", f)
            data[key or os.path.basename(path)] = open(path).read()
        cm = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": args.name},
              "data": data}
    cm["metadata"]["namespace"] = ns
    size = sum(len(v.encode()) for v in (cm.get("data") or {}).values()) \
        + sum(len(v) for v in (cm.get("binaryData") or {}).values())
    if size > MAX_BYTES:
        sys.exit(f"ConfigMap {cm['metadata']['name']} is {size // 1024} KiB, over "
                 f"{MAX_BYTES // 1024} KiB: a ConfigMap is not storage. Put data and STAC on "
                 f"S3, or generate them in the job.")
    return cm


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("job", help="YAML file holding the one Job that mounts the ConfigMap")
    ap.add_argument("--configmap", help="ConfigMap YAML file (e.g. a generated configmap.yaml)")
    ap.add_argument("--name", help="ConfigMap name, with --from-file")
    ap.add_argument("--from-file", action="append", default=[],
                    help="[key=]path, repeatable, as kubectl create configmap --from-file")
    ap.add_argument("-n", "--namespace", default=None,
                    help="default: the Job's metadata.namespace, else geo-workflows")
    ap.add_argument("--dry-run", action="store_true", help="print the ConfigMap, apply nothing")
    args = ap.parse_args()

    policy = pathlib.Path(__file__).with_name("check-job-policy.py")
    checked = [args.job] + ([args.configmap] if args.configmap else [])
    if subprocess.run([sys.executable, str(policy), *checked]).returncode != 0:
        sys.exit("refused: a pod spec could break NRP's usage policy (see above)")

    job = job_doc(args.job)
    ns = args.namespace or job["metadata"].get("namespace") or "geo-workflows"
    cm = build_configmap(args, ns)
    name = cm["metadata"]["name"]
    if name not in mounted(job):
        sys.exit(f"{args.job}: Job {job['metadata']['name']} does not mount ConfigMap {name}")

    if args.dry_run:
        cm["metadata"]["ownerReferences"] = [{"apiVersion": "batch/v1", "kind": "Job",
                                              "name": job["metadata"]["name"], "uid": "<uid>"}]
        print(_yaml().safe_dump(cm, sort_keys=False))
        return

    kubectl("apply", "-n", ns, "-f", args.job)
    uid = kubectl("get", "job", job["metadata"]["name"], "-n", ns, "-o", "jsonpath={.metadata.uid}")
    cm["metadata"]["ownerReferences"] = [{"apiVersion": "batch/v1", "kind": "Job",
                                          "name": job["metadata"]["name"], "uid": uid}]
    kubectl("apply", "-n", ns, "-f", "-", stdin=json.dumps(cm))
    print(f"job/{job['metadata']['name']} applied; configmap/{name} owned by it (uid {uid})")


if __name__ == "__main__":
    main()
