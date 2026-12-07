#!/usr/bin/env bash
# HydroBASINS levels 1-6 as one h6 hex table (#1130).
#
# The level-0N/ manifests are generated (see each banner) with the convert,
# PMTiles, checksums, setup-bucket and orchestrator manifests deleted: the
# source GeoParquets are already published, so only plan -> hex -> repartition
# runs, writing an intermediate s3://public-hydrobasins/level_0N/hex/.
# stack.yaml then stacks the six into levels-h6/hex/ and removes the
# intermediates. Levels run one at a time (one k8s hex job at once).
set -euo pipefail
cd "$(dirname "$0")"
NS=geo-workflows

wait_job() { kubectl -n $NS wait "job/$1" --for=condition=complete --timeout="${2:-3600}s"; }

for n in 1 2 3 4 5 6; do
  d=level-0$n
  kubectl -n $NS apply -f $d/$d-plan.yaml
  wait_job $d-plan
  MSG=$(kubectl -n $NS get pods -l job-name=$d-plan \
    -o jsonpath='{.items[*].status.containerStatuses[0].state.terminated.message}')
  CHUNKS=$(echo "$MSG" | tr ' ' '\n' | sed -n 's/^chunks=\([0-9][0-9]*\)$/\1/p' | tail -1)
  [ -n "$CHUNKS" ] && [ "$CHUNKS" -ge 1 ] || { echo "$d: no chunk count in '$MSG'"; exit 1; }
  PAR=$(( CHUNKS < 50 ? CHUNKS : 50 ))
  echo "$d: $CHUNKS chunks"
  kubectl patch --local -f $d/$d-hex.yaml --type merge \
    -p "{\"spec\":{\"completions\":$CHUNKS,\"parallelism\":$PAR}}" -o yaml \
    | kubectl -n $NS apply -f -
  wait_job $d-hex 7200
  kubectl -n $NS apply -f $d/$d-repartition.yaml
  wait_job $d-repartition
done

kubectl -n $NS apply -f stack.yaml
wait_job hydrobasins-levels-h6-stack
kubectl -n $NS logs job/hydrobasins-levels-h6-stack
