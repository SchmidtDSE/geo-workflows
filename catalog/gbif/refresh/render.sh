#!/bin/bash
# Print one GBIF refresh build Job (#1266), from build-job.yaml or a registry sidecar template.
#   render.sh <step> <release> <snapshot> <repo_src> [completions] [limit_files]
# step: index | plan | sort | append | finish | publishers | obis-datasets.
# Env UNITS, BUCKET_ROWS and POD_ROWS override the defaults (200, 25M, 50M), for test builds.
# sort and append take their completions from the plan (pods= and h0s= in its termination message).
# Sizes are measured (#695, SchmidtDSE/hexbuild#442): DuckDB held to 10GiB in a 12Gi pod sorts a
# 29M-row bucket in about 8 min with 20 GiB of spill, and a 90M-row range in 5 min with 35 GiB.
set -euo pipefail
step=$1 release=$2 snapshot=$3 repo=$4 completions=${5:-} limit=${6:-0}
here=$(dirname "$0")
units=${UNITS:-200}
case $step in
  #          completions     parallel cpu memory mem   disk  deadline maxfailed
  index)  v=("$units"       50       4   12Gi   10GiB 40Gi  14400    10) ;;
  plan)   v=(1              1        2   4Gi    3GiB  10Gi  3600     0) ;;
  sort)   v=("$completions" 50       4   12Gi   10GiB 60Gi  21600    10) ;;
  append) v=("$completions" 30       2   6Gi    3GiB  10Gi  14400    10) ;;
  finish) v=(1              1        4   12Gi   10GiB 40Gi  7200     0) ;;
  publishers|obis-datasets)
    exec sed -e "s/__RELEASE__/$release/g" "$here/$step.yaml" ;;
  *) echo "unknown step $step" >&2; exit 2 ;;
esac
[ -n "${v[0]}" ] || { echo "$step needs a completion count" >&2; exit 2; }
par=$(( v[0] < v[1] ? v[0] : v[1] ))
maxf=$(( v[0] < v[7] ? v[0] : v[7] ))  # Kubernetes refuses more than completions
overlap=0.9; [ "$limit" = 0 ] || overlap=0  # a test build of a few files shares few keys
sed -e "s#__REPO_SRC__#$repo#g" -e "s/__RELEASE__/$release/g" -e "s/__SNAPSHOT__/$snapshot/g" \
    -e "s/__STEP__/$step/g" -e "s/__UNITS__/$units/g" -e "s/__LIMIT_FILES__/$limit/g" -e "s/__MIN_OVERLAP__/$overlap/g" \
    -e "s/__BUCKET_ROWS__/${BUCKET_ROWS:-25000000}/g" -e "s/__POD_ROWS__/${POD_ROWS:-50000000}/g" \
    -e "s/__COMPLETIONS__/${v[0]}/g" -e "s/__PARALLELISM__/$par/g" -e "s/__CPU__/${v[2]}/g" \
    -e "s/__MEMORY__/${v[3]}/g" -e "s/__MEM__/${v[4]}/g" -e "s/__DISK__/${v[5]}/g" \
    -e "s/__DEADLINE__/${v[6]}/g" -e "s/__MAX_FAILED__/$maxf/g" "$here/build-job.yaml"
