#!/usr/bin/env bash
# Rebuild s3://public-carbon/rollup-h8 after the ten layers are rebuilt (#1182):
# delete the old rollup, count the h0 partitions the layers now hold, run the rollup job.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
NS=geo-workflows
D=catalog/carbon/k8s/v2/nodata-1182
state() { kubectl -n $NS get job "$1" -o jsonpath='{.status.conditions[?(@.status=="True")].type}' 2>/dev/null || true; }
wait_for() { local t=0; while [ $t -lt "$2" ]; do
  case " $(state "$1") " in *" Complete "*) return 0 ;; *" Failed "*) return 1 ;; esac
  sleep 60; t=$((t + 60)); done; return 1; }

n=$(for d in irrecoverable-carbon-2018 irrecoverable-carbon-2022 irrecoverable-carbon-2023 irrecoverable-carbon-2024 \
    manageable-carbon-2010 manageable-carbon-2018 manageable-carbon-2024 vulnerable-carbon-2010 vulnerable-carbon-2018 vulnerable-carbon-2024; do
  curl -fsS "https://s3-west.nrp-nautilus.io/public-carbon/?list-type=2&prefix=$d/hex/" | grep -o 'h0=[0-9]*' ; done | sort -u | wc -l)
echo "h0 partitions across the ten layers: $n"
[ "$n" -gt 0 ] && [ "$n" -le 122 ]

kubectl apply -f $D/purge-rollup.yaml
wait_for carbon-1182-purge-rollup-h8 1800 || { echo "purge failed"; exit 1; }
kubectl -n $NS logs job/carbon-1182-purge-rollup-h8 | tail -2

sed "s/COMPLETIONS/$n/" $D/rollup-h8.yaml | kubectl apply -f -
wait_for carbon-1182-rollup-h8 10800 || { echo "rollup failed"; exit 1; }
ok=$(kubectl -n $NS get job carbon-1182-rollup-h8 -o jsonpath='{.status.succeeded}')
[ "$ok" = "$n" ] || { echo "rollup: only $ok of $n indexes succeeded"; exit 1; }
echo "rollup-h8 done: $n partitions $(date -u +%FT%TZ)"
