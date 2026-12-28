#!/usr/bin/env bash
# Releases good and bad versions on a real cluster and checks what Rollwatch does.
# Usage: test/e2e.sh traffic|pods|leader|outage|metrics
# Needs kubectl pointed at a fresh cluster that has the rollwatch:dev and rollwatch-demo:dev images.
set -euo pipefail
cd "$(dirname "$0")/.."
group=${1:?name a test group}
results=${RESULTS:-results.md}
prom=/api/v1/namespaces/monitoring/services/prometheus:9090/proxy/api/v1/query

ann() { kubectl -n shop get deployment cart -o json | jq -r --arg k "rollwatch/$1" '.metadata.annotations[$k] // ""'; }
stable() { ann stable; }
query() { kubectl get --raw "$prom?query=$(jq -rn --arg q "$1" '$q|@uri')" | jq -r '.data.result[0].value[1] // "0"'; }
fail() { echo "FAIL: $*" >&2; exit 1; }
expect() { [[ "$2" == "$3" ]] || fail "$1: got '$2', want '$3'"; }

# until_true SECONDS DESCRIPTION COMMAND...
until_true() {
  local limit=$1 what=$2 end; shift 2
  end=$((SECONDS + limit))
  until "$@"; do ((SECONDS < end)) || fail "timed out after ${limit}s: $what"; sleep 1; done
}
result_is() { [[ "$(ann result)" == "$1"* ]]; }
result_changed() { [[ "$(ann result)" != "$1" ]]; }
watching() { [[ -n "$(ann watching)" ]]; }
settled() { kubectl -n shop rollout status deployment/cart --timeout=120s >/dev/null; }

# release NAME ENV... changes the pod template. VERSION makes every release a new version.
n=0
release() { n=$((n + 1)); kubectl -n shop set env deployment/cart VERSION="$n" "$@" >/dev/null; }

row() { echo "| $1 | $2 | $3 | $4 |" | tee -a "$results"; }

bad_release() { # NAME REASON ENV...
  local name=$1 reason=$2 before old start failed0 total0; shift 2
  before=$(stable); old=$(ann result)
  failed0=$(query 'sum(client_requests_total{result="failed"})'); total0=$(query 'sum(client_requests_total)')
  start=$SECONDS
  "$@"
  until_true 240 "$name: decision" result_changed "$old"
  local took=$((SECONDS - start))
  [[ "$(ann result)" == rolled-back*": $reason" ]] || fail "$name: result is '$(ann result)'"
  settled
  expect "$name: stable version" "$(stable)" "$before"
  expect "$name: live version" "$(kubectl -n shop get pods -l app=cart -o json | jq -r '[.items[]|select(.metadata.deletionTimestamp==null).metadata.labels["pod-template-hash"]]|unique|join(",")')" "$before"
  sleep 11 # two scrapes, so that the counters are up to date
  local failed total
  failed=$(query 'sum(client_requests_total{result="failed"})'); total=$(query 'sum(client_requests_total)')
  row "$name" "rolled back: $reason" "${took}s" \
    "$(awk -v f="$failed" -v f0="$failed0" -v t="$total" -v t0="$total0" 'BEGIN{if(t<=t0)exit 1; printf "%d of %d (%.1f%%)",f-f0,t-t0,100*(f-f0)/(t-t0)}')"
}

{ echo "| Release | Outcome | Decision time | Failed requests |"; echo "|---|---|---|---|"; } | tee "$results"

echo "== install"
kubectl apply -f deploy/prometheus.yaml -f deploy/rollwatch.yaml -f deploy/demo.yaml
kubectl -n monitoring rollout status deployment/prometheus --timeout=180s
kubectl -n rollwatch rollout status deployment/rollwatch --timeout=120s
until_true 240 "first version promoted" result_is promoted
[[ "$(query 'sum(client_requests_total)')" != 0 ]] || fail "the load generator is not being measured"
echo "first version is stable: $(stable)"

case $group in
traffic)
echo "== good release"
old=$(stable); start=$SECONDS
release
until_true 240 "good release promoted" result_changed "promoted $old"
result_is promoted || fail "good release: $(ann result)"
row "Healthy" "promoted" "$((SECONDS - start))s" "-"

echo "== bad releases"
bad_release "30% errors, probes pass" error-rate release ERROR_RATE=0.3
bad_release "600 ms slower, probes pass" latency release LATENCY=600ms
;;
pods)
bad_release "Crash at startup" pod-failure release CRASH=true
bad_image() { kubectl -n shop set image deployment/cart app=rollwatch-demo:does-not-exist >/dev/null; }
bad_release "Image does not exist" pod-failure bad_image

echo "== incident report"
reports=$(kubectl -n rollwatch get configmap -l app.kubernetes.io/managed-by=rollwatch -o json)
expect "reports" "$(jq '.items|length' <<<"$reports")" 2
crash=$(jq -r '.items[].data["report.md"]|select(contains("cannot connect to database"))' <<<"$reports")
[[ -n "$crash" ]] || fail "no report holds the crash log"
[[ "$crash" != *fake-demo-secret* ]] || fail "the secret was not redacted"
echo "$crash" | tee "${REPORT:-/dev/null}"

;;
leader)
echo "== leader dies during a bad release"
lease() { kubectl -n rollwatch get lease rollwatch -o jsonpath='{.spec.holderIdentity}'; }
first=$(lease)
kill_leader_during() {
  release ERROR_RATE=0.3
  until_true 30 "watching" watching
  kubectl -n rollwatch delete pod "$first" --grace-period=0 --force
}
bad_release "30% errors, leader killed" error-rate kill_leader_during
[[ "$(lease)" != "$first" ]] || fail "the leader did not change"

;;
outage)
echo "== shared outage"
old=$(ann result); before=$(stable)
kubectl -n shop scale deployment/stock --replicas=0
sleep 70 # let the outage fill the query window
release
paused() { [[ "$(kubectl -n shop get deployment cart -o jsonpath='{.spec.paused}')" == true ]]; }
until_true 120 "rollout paused" paused
sleep 30
expect "result during the outage" "$(ann result)" "$old"
expect "stable during the outage" "$(stable)" "$before"
kubectl -n shop scale deployment/stock --replicas=1
until_true 300 "promoted after the outage" result_changed "$old"
result_is promoted || fail "after the outage: $(ann result)"
row "Healthy, but a dependency is down" "paused, then promoted after recovery" "-" "-"

;;
metrics)
echo "== Prometheus down"
old=$(ann result); before=$(stable)
kubectl -n monitoring scale deployment/prometheus --replicas=0
kubectl -n monitoring wait --for=delete pod -l app=prometheus --timeout=90s
release
settled
sleep 60 # twice the observe time
expect "result without metrics" "$(ann result)" "$old"
expect "stable without metrics" "$(stable)" "$before"
kubectl -n monitoring scale deployment/prometheus --replicas=1
until_true 240 "promoted once metrics are back" result_changed "$old"
result_is promoted || fail "after metrics came back: $(ann result)"
row "Healthy, but Prometheus is down" "held, then promoted once metrics returned" "-" "-"

;;
*) fail "unknown group: $group" ;;
esac

echo "== done"
cat "$results"
