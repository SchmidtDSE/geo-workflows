#!/usr/bin/env python3
"""A catalog recipe must not create an unowned ConfigMap (NRP policy: Kubernetes objects are
not storage; an object one Job needs is owned by that Job or deleted with it).

Flags, in changed catalog files, a `kubectl create configmap` or a `kubectl apply` of a
configmap.yaml. Use scripts/job-configmap.py, which applies the Job and then the ConfigMap
with an ownerReference to it, or fetch committed scripts from GitHub at a pinned commit and
keep data and STAC on S3 (AGENTS.md, "Getting files into a job").

A generated configmap.yaml is exempt: its banner quotes the kubectl commands it replaces.

    check-configmap-storage.py --base origin/main     # catalog files this branch changed
    check-configmap-storage.py --all                  # every catalog file

Ratchets like check-stac-publish-guard.py: with --base, only the files a PR touches.
"""
import pathlib
import re
import subprocess
import sys

SUFFIXES = {".yaml", ".yml", ".sh", ".md", ".py", ".txt"}
CREATE = re.compile(r"kubectl\s+create\s+(configmap|cm)\b")
APPLY = re.compile(r"kubectl\s+apply\b[^\n]*configmap[^\s]*\.ya?ml")


def changed(base: str) -> list[pathlib.Path]:
    out = subprocess.run(["git", "diff", "--name-only", "--diff-filter=AMR", f"{base}...HEAD"],
                         capture_output=True, text=True, check=True).stdout
    return [pathlib.Path(p) for p in out.split() if p.startswith("catalog/")]


def findings(path: pathlib.Path, text: str) -> list[str]:
    if path.name == "configmap.yaml":
        return []
    out = []
    for i, line in enumerate(text.splitlines(), 1):
        if CREATE.search(line):
            out.append(f"{path}:{i}: `kubectl create configmap` makes a ConfigMap no Job owns")
        elif APPLY.search(line):
            out.append(f"{path}:{i}: `kubectl apply` of a configmap.yaml makes a ConfigMap "
                       f"no Job owns")
    return out


def main(argv: list[str]) -> int:
    if argv[1:3] and argv[1] == "--base":
        paths = changed(argv[2])
    elif argv[1:] == ["--all"]:
        paths = sorted(pathlib.Path("catalog").rglob("*"))
    else:
        print(__doc__, file=sys.stderr)
        return 2
    bad = []
    for p in paths:
        if p.suffix in SUFFIXES and p.is_file():
            bad += findings(p, p.read_text(errors="replace"))
    for b in bad:
        print(b)
    if bad:
        print("\nUse scripts/job-configmap.py <job.yaml> --configmap <file> (or --name/--from-file), "
              "so the ConfigMap is deleted with its Job. Better: fetch committed scripts from "
              "GitHub at a pinned commit and keep data and STAC on S3 (AGENTS.md).")
        return 1
    print(f"ok: {sum(1 for p in paths if p.suffix in SUFFIXES and p.is_file())} catalog file(s) checked")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
