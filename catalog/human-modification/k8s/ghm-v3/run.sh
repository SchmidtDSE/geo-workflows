#!/usr/bin/env bash
# Run gHM v3 recipes end to end (#1178): preprocess-cog (k8s) -> hex (Armada) -> merge + render (k8s)
# -> checksums (k8s). The one-pod steps stay on k8s at opportunistic priority: their generated 16-32Gi
# requests are far above use, which NRP's usage check would flag on a positive-priority Armada pod.
#   run.sh change/aa static/ns ...    # one or more recipes;  -P N to run N at once (default 3)
set -uo pipefail
cd "$(dirname "$0")"
REPO=$(git rev-parse --show-toplevel)
NS=geo-workflows
P=3; [ "${1:-}" = -P ] && { P=$2; shift 2; }

job_done() {  # wait for a k8s Job to finish; fail if it failed
  while :; do
    c=$(kubectl -n $NS get job "$1" -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type} {end}' 2>/dev/null)
    case "$c" in *Complete*) return 0;; *Failed*) echo "job $1 FAILED" >&2; return 1;; esac
    sleep 60
  done
}
k8s_step() {  # apply a fresh copy of a recipe's k8s step and wait for it
  local r=$1 step=$2 name; name="ghm-v3-${r/\//-}-$step"
  kubectl -n $NS delete job "$name" --ignore-not-found --wait=true >/dev/null
  kubectl apply -f "$r/$name.yaml" >/dev/null && job_done "$name"
}
raw_ready() {  # every raw input the recipe's preprocess step names is staged
  local f
  for f in $(grep -o 'raw/ghm-v3/HMv[^"\\ ]*' "$1"/*-preprocess-cog.yaml | sed 's/.*raw/raw/' | sort -u); do
    for y in $(grep -o 'YEARS=([0-9 \\]*)' "$1"/*-preprocess-cog.yaml | grep -o '[0-9]\{4\}'); do
      curl -sfI "https://s3-west.nrp-nautilus.io/public-human-modification/${f//\$\{YEAR\}/$y}" >/dev/null || return 1
    done
  done
}
one() {
  local r=$1; log() { echo "$(date +%H:%M:%S) [$r] $*"; }
  until raw_ready "$r"; do sleep 300; done
  log preprocess-cog;   k8s_step "$r" preprocess-cog || { log FAILED preprocess-cog; return 1; }
  log hex;              python3 "$REPO/scripts/armada-run.py" "$r" --only hex >/dev/null || { log FAILED hex; return 1; }
  log merge+render
  k8s_step "$r" merge & m=$!; k8s_step "$r" render & n=$!
  wait $m || { log FAILED merge; return 1; }; wait $n || { log FAILED render; return 1; }
  log checksums;        k8s_step "$r" checksums || { log FAILED checksums; return 1; }
  log done
}
export -f one job_done k8s_step raw_ready; export NS REPO
printf '%s\n' "$@" | xargs -P "$P" -I{} bash -c 'one {}'
