#!/usr/bin/env bash
# Run gHM v3 recipes end to end (#1178): preprocess-cog (k8s) -> hex (Armada) -> merge + render (k8s)
# -> checksums (k8s). Rerunnable: it skips COGs already built and gap-fills the hex (hex-gapfill.py). The one-pod steps stay on k8s at opportunistic priority: their generated 16-32Gi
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
    for y in $(grep -h 'for YEAR in' "$1"/ghm-v3-*-merge.yaml | grep -o '[0-9]\{4\}'); do
      curl -sfI "https://s3-west.nrp-nautilus.io/public-human-modification/${f//\$\{YEAR\}/$y}" >/dev/null || return 1
    done
  done
}
cogs_ready() {  # every COG this recipe's preprocess step writes is already on S3
  local r=$1 ds y; ds="ghm-v3/$r"
  for y in $(grep -h 'for YEAR in' "$r"/ghm-v3-*-merge.yaml | grep -o '[0-9]\{4\}'); do
    curl -sfI "https://s3-west.nrp-nautilus.io/public-human-modification/$ds-$y-cog.tif" >/dev/null || return 1
  done
}
merged() {  # every year already merged (merge-chunks writes <dataset>.year=<y>.usage.json)
  local r=$1 y
  for y in $(grep -h 'for YEAR in' "$r"/ghm-v3-*-merge.yaml | grep -o '[0-9]\{4\}'); do
    curl -sfI "https://s3-west.nrp-nautilus.io/public-human-modification/ghm-v3/$r.year=$y.usage.json" >/dev/null || return 1
  done
}
hex_step() {  # gap-fill rounds: the first submits every chunk, later ones only what never finished.
  # Chunks go 12 to an Armada job (hex-gapfill.py), and only one recipe submits at a time (the
  # lock), so the queue sees a few hundred 15-20 minute jobs at once, never thousands (NRP,
  # 2026-12-16: 29k one-minute pods overloaded the control plane).
  local r=$1 i
  exec 9>/tmp/ghm-v3-hex.lock; flock 9
  for i in 1 2 3 4 5; do
    python3 hex-gapfill.py "$r" >/dev/null && { flock -u 9; return 0; }
    python3 "$REPO/scripts/armada-run.py" "$r/gapfill" --only hex --retries 0 >/dev/null
  done
  python3 hex-gapfill.py "$r" >/dev/null; local rc=$?
  flock -u 9; return $rc
}
one() {
  local r=$1; log() { echo "$(date +%H:%M:%S) [$r] $*"; }
  until raw_ready "$r"; do sleep 300; done
  if cogs_ready "$r"; then log "COGs present, skipping preprocess-cog"
  else log preprocess-cog; k8s_step "$r" preprocess-cog || { log FAILED preprocess-cog; return 1; }; fi
  if merged "$r"; then log "hex already merged"; k8s_step "$r" render || { log FAILED render; return 1; }
  else
    log hex;              hex_step "$r" || { log FAILED hex; return 1; }
    log merge+render
    k8s_step "$r" merge & m=$!; k8s_step "$r" render & n=$!
    wait $m || { log FAILED merge; return 1; }; wait $n || { log FAILED render; return 1; }
  fi
  log checksums;        k8s_step "$r" checksums || { log FAILED checksums; return 1; }
  log done
}
export -f one job_done k8s_step raw_ready cogs_ready hex_step merged; export NS REPO
printf '%s\n' "$@" | xargs -P "$P" -I{} bash -c 'one {}'
