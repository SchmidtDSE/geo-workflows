#!/usr/bin/env python3
"""PreToolUse guard: nothing is submitted to the cluster that could break NRP's usage policy.

Runs scripts/check-job-policy.py on every manifest a Bash command would apply
(`kubectl apply|create|replace -f FILE`, `scripts/job-configmap.py JOB --configmap CM`) and
blocks the command when a pod spec is refused. A pod spec read from stdin, a heredoc or
`kubectl run` / `kubectl create job|deployment` cannot be checked, so it is blocked too: write
the manifest to a file first. Server-side dry runs pass.

This is a command-string guard: it stops accidents, not deliberate evasion. The rule it
enforces is in AGENTS.md ("NRP usage policy") and skill pod-preemption.
"""
import json
import os
import pathlib
import re
import shlex
import subprocess
import sys

try:
    data = json.load(sys.stdin)
except Exception:
    sys.exit(0)
if data.get("tool_name") != "Bash":
    sys.exit(0)
cmd = (data.get("tool_input") or {}).get("command") or ""
cwd = pathlib.Path(data.get("cwd") or os.getcwd())
root = pathlib.Path(os.environ.get("CLAUDE_PROJECT_DIR") or cwd)
CHECKER = root / "scripts" / "check-job-policy.py"


def block(reason: str):
    sys.stderr.write(
        f"BLOCKED by geo-workflows usage-policy guard: {reason}\n"
        "Every non-opportunistic pod over 1 CPU or 2 GiB must carry a measured-use annotation "
        "that its requests fit (scripts/check-job-policy.py). Pods under about an hour run at "
        "priorityClassName: opportunistic. Fix the manifest; do not work around this guard.\n")
    sys.exit(2)


# Split on shell separators so each kubectl invocation is judged on its own.
segments = re.split(r"&&|\|\||;|\n|\|", cmd)
files = []
for seg in segments:
    try:
        words = shlex.split(seg, comments=True)
    except ValueError:
        words = seg.split()
    if not words:
        continue
    joined = " ".join(words)
    if "kubectl" in words:
        i = words.index("kubectl")
        rest = words[i + 1:]
        verbs = [w for w in rest if not w.startswith("-")]
        verb = verbs[0] if verbs else ""
        if "--dry-run=server" in rest or "--dry-run=client" in rest:
            continue
        if verb == "run":
            block("`kubectl run` makes a pod the guard cannot check; write a manifest file.")
        if verb == "create" and len(verbs) > 1 and verbs[1] in ("job", "deployment", "cronjob", "deploy"):
            block(f"`kubectl create {verbs[1]}` makes pods the guard cannot check; write a manifest file.")
        if verb in ("apply", "create", "replace"):
            for j, w in enumerate(rest):
                val = None
                if w in ("-f", "--filename") and j + 1 < len(rest):
                    val = rest[j + 1]
                elif w.startswith("--filename="):
                    val = w.split("=", 1)[1]
                elif w.startswith("-f") and len(w) > 2:
                    val = w[2:]
                if val is None:
                    continue
                if val == "-":
                    block("a manifest from stdin cannot be checked; write it to a file and apply the file.")
                if re.match(r"https?://", val):
                    block("a manifest from a URL cannot be checked; download it and apply the file.")
                files.append(val)
    if any(w.endswith("job-configmap.py") for w in words) and "--dry-run" not in words:
        k = next(n for n, w in enumerate(words) if w.endswith("job-configmap.py"))
        args = words[k + 1:]
        for j, w in enumerate(args):
            if j == 0 and not w.startswith("-"):
                files.append(w)
            elif w == "--configmap" and j + 1 < len(args):
                files.append(args[j + 1])

if not files:
    sys.exit(0)

paths = []
for f in files:
    p = pathlib.Path(os.path.expanduser(f))
    p = p if p.is_absolute() else cwd / p
    if p.is_dir():
        paths += sorted(p.glob("*.yaml")) + sorted(p.glob("*.yml"))
    elif p.is_file():
        paths.append(p)
    else:
        block(f"{f} does not exist yet, so it cannot be checked; apply it in a separate command.")

if not CHECKER.is_file():
    block(f"{CHECKER} is missing, so the manifests cannot be checked.")
res = subprocess.run([sys.executable, str(CHECKER), *map(str, paths)], capture_output=True, text=True)
if res.returncode != 0:
    block("\n" + (res.stdout + res.stderr).strip())
sys.exit(0)
