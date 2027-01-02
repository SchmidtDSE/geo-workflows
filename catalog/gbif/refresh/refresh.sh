#!/bin/bash
# GBIF refresh driver (#1266), run by the gbif-refresh CronJob or by hand.
#
#   1. detect: the newest snapshot in s3://gbif-open-data-us-east-1/occurrence/ against the
#      published collection's version. Stop if it is not newer, or if that release already has
#      a build-status.json (a finished build; delete the status file to build it again).
#   2. build:  index -> plan -> sort -> append, with the two registry sidecars, then finish,
#      which validates and writes s3://public-gbif/<release>/build-status.json.
#   3. stop.   Publishing the STAC waits for sign-off (#1266, decided 2026-12-31).
#
# A failed step stops the run. Running the driver again resumes: it adopts a step Job that is
# running or complete, replaces a failed one, and every step skips the outputs it already wrote.
# The driver Job retries itself (backoffLimit 3), so an evicted driver picks up where it was.
#
# Env: REPO_SRC (raw GitHub URL at a commit), optional SNAPSHOT (build this one instead of the
# newest, e.g. 2027-01-01), LIMIT_FILES (test runs: index only the first N source files; give
# RELEASE too, a prefix nothing publishes, such as 2027-01-test).
set -euo pipefail
NS=geo-workflows
: "${REPO_SRC:?}"
W=/tmp/gbif-refresh
mkdir -p $W
for f in render.sh build-job.yaml publishers.yaml obis-datasets.yaml; do
  curl -fsSL --retry 5 --retry-all-errors "$REPO_SRC/catalog/gbif/refresh/$f" -o "$W/$f"
done
chmod +x $W/render.sh

# ---- 1. detect
newest=$(curl -fsS "https://gbif-open-data-us-east-1.s3.amazonaws.com/?list-type=2&prefix=occurrence/&delimiter=/" \
  | grep -oE '<Prefix>occurrence/[0-9]{4}-[0-9]{2}-[0-9]{2}/</Prefix>' | grep -oE '[0-9]{4}-[0-9]{2}-[0-9]{2}' | sort | tail -1)
published=$(curl -fsS https://s3-west.nrp-nautilus.io/public-gbif/collection.json \
  | grep -oE '"version": *"[0-9-]+"' | head -1 | grep -oE '[0-9]{4}-[0-9]{2}-[0-9]{2}')
SNAPSHOT=${SNAPSHOT:-$newest}
RELEASE=${RELEASE:-${SNAPSHOT%-*}}
LIMIT_FILES=${LIMIT_FILES:-0}
echo "newest snapshot $newest, published $published; building $SNAPSHOT as release $RELEASE"
[[ "$SNAPSHOT" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "no snapshot found"; exit 1; }
if [ "$LIMIT_FILES" = 0 ] && [[ ! "$SNAPSHOT" > "$published" ]]; then
  echo "nothing newer than the published $published; nothing to do"; exit 0
fi
status=$(curl -s -o /dev/null -w '%{http_code}' "https://s3-west.nrp-nautilus.io/public-gbif/$RELEASE/build-status.json")
if [ "$status" = 200 ]; then
  echo "release $RELEASE already has a build-status.json; nothing to do"
  curl -fsS "https://s3-west.nrp-nautilus.io/public-gbif/$RELEASE/build-status.json"; exit 0
fi

# ---- 2. build
wait_job() {  # wait_job <job> <timeout seconds>
  local job=$1 timeout=$2 waited=0 state
  while :; do
    state=$(kubectl get job "$job" -n $NS -o jsonpath='{.status.conditions[?(@.status=="True")].type}') \
      || state=unknown  # a transient API error: look again next minute
    case " $state " in
      *" Complete "*) echo "✓ $job complete"; return 0 ;;
      *" Failed "*) echo "✗ $job failed; inspect with: kubectl -n $NS get pods -l job-name=$job"; exit 1 ;;
    esac
    [ "$waited" -ge "$timeout" ] && { echo "✗ $job did not finish within ${timeout}s"; exit 1; }
    sleep 60; waited=$((waited + 60))
  done
}
room() {  # room <pods>: keep the namespace at or under 200 pods with ours added (AGENTS.md)
  local want=$1 used i
  for i in $(seq 1 72); do
    used=$(kubectl get pods -n $NS --no-headers --field-selector=status.phase!=Succeeded,status.phase!=Failed | wc -l)
    [ $((used + want)) -le 200 ] && return 0
    echo "$used pods in $NS; waiting for room for $want more"; sleep 300
  done
  echo "no room for $want pods in 6 hours; giving up"; exit 1
}
start() {  # start <step> [completions]: create the step's Job unless it is running or complete.
  # A driver that was evicted and retried adopts the Jobs it already started. Only a failed Job
  # is replaced, and the new one's pods skip every output the failed one wrote.
  local job=gbif-$RELEASE-$1 st=missing found i
  for i in 1 2 3 4 5; do  # --ignore-not-found: empty when missing, an error only on API trouble
    found=$(kubectl get job "$job" -n $NS --ignore-not-found -o name) && break
    [ "$i" = 5 ] && exit 1; sleep 30
  done
  if [ -n "$found" ]; then
    st=$(kubectl get job "$job" -n $NS -o jsonpath='{.status.conditions[?(@.status=="True")].type}')
  fi
  case " $st " in
    " missing ") ;;
    *" Complete "*) echo "✓ $job already complete"; return 0 ;;
    *" Failed "*) kubectl delete job "$job" -n $NS --wait=true ;;
    *) echo "adopting running $job"; return 0 ;;
  esac
  $W/render.sh "$1" "$RELEASE" "$SNAPSHOT" "$REPO_SRC" "${2:-}" "$LIMIT_FILES" > "$W/$1.yaml"
  room 50
  kubectl create -n $NS -f "$W/$1.yaml"
}
run() {  # run <step> <completions or ''> <timeout>: start the step's Job and wait for it
  start "$1" "$2"
  wait_job "gbif-$RELEASE-$1" "$3"
}
summary() { kubectl get pods -n $NS -l job-name="gbif-$RELEASE-$1" \
  -o jsonpath='{.items[*].status.containerStatuses[0].state.terminated.message}' | tr ' ' '\n'; }

run index "" 43200
run plan "" 3600
pods=$(summary plan | sed -n 's/^pods=\([0-9]*\)$/\1/p' | tail -1)
h0s=$(summary plan | sed -n 's/^h0s=\([0-9]*\)$/\1/p' | tail -1)
[ -n "$pods" ] && [ -n "$h0s" ] || { echo "plan reported no pod or partition count"; exit 1; }
echo "plan: $pods sort pods, $h0s h0 partitions"
run sort "$pods" 43200
for s in publishers obis-datasets; do start "$s"; done
run append "$h0s" 21600
wait_job "gbif-$RELEASE-publishers" 3600
wait_job "gbif-$RELEASE-obis-datasets" 3600
run finish "" 7200
summary finish
echo "release $RELEASE built and validated: s3://public-gbif/$RELEASE/build-status.json. Publishing waits for sign-off."
