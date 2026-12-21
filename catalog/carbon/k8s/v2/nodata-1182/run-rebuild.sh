#!/usr/bin/env bash
# Rebuild the ten carbon hex layers one at a time (#1182): delete the layer's old hex/,
# run its generated workflow, then check every hex index succeeded. Stops on the first failure.
# Usage: run-rebuild.sh [layer ...]   (default: all ten, in the order below)
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
NS=geo-workflows
V2=catalog/carbon/k8s/v2
LAYERS=("$@")
[ ${#LAYERS[@]} -gt 0 ] || LAYERS=(vulnerable-carbon-2018 vulnerable-carbon-2010 vulnerable-carbon-2024
  manageable-carbon-2010 manageable-carbon-2018 manageable-carbon-2024
  irrecoverable-carbon-2018 irrecoverable-carbon-2022 irrecoverable-carbon-2023 irrecoverable-carbon-2024)

state() { kubectl -n $NS get job "$1" -o jsonpath='{.status.conditions[?(@.status=="True")].type}' 2>/dev/null || true; }
wait_for() {  # wait_for <job> <timeout seconds>; 0 when complete, 1 when failed or timed out
  local t=0
  while [ $t -lt "$2" ]; do
    case " $(state "$1") " in *" Complete "*) return 0 ;; *" Failed "*) return 1 ;; esac
    sleep 60; t=$((t + 60))
  done
  return 1
}

for d in "${LAYERS[@]}"; do
  echo "=== $d $(date -u +%FT%TZ)"
  sed "s/LAYER_NAME/$d/g" $V2/nodata-1182/purge-hex.yaml | kubectl apply -f -
  wait_for carbon-1182-purge-$d 1800 || { echo "purge of $d failed"; exit 1; }
  kubectl -n $NS logs job/carbon-1182-purge-$d | tail -2

  scripts/job-configmap.py $V2/$d/workflow.yaml --configmap $V2/$d/configmap.yaml
  sleep 120
  wait_for $d-hex 21600 || { echo "hex of $d failed"; kubectl -n $NS get job $d-hex -o jsonpath='{.status}'; exit 1; }
  ok=$(kubectl -n $NS get job $d-hex -o jsonpath='{.status.succeeded}')
  [ "$ok" = 122 ] || { echo "hex of $d: only $ok of 122 indexes succeeded"; exit 1; }

  # The orchestrator gives the hex step 2 hours; a longer fan-out ends it before checksums.
  if ! wait_for $d-workflow 600; then
    echo "workflow job stopped early; running checksums directly"
    kubectl apply -n $NS -f $V2/$d/$d-checksums.yaml
  fi
  wait_for $d-checksums 7200 || { echo "checksums of $d failed"; exit 1; }
  echo "=== $d done $(date -u +%FT%TZ)"
done
