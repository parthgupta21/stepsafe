#!/usr/bin/env bash
# Force-kills the worker pod that owns a run, then checks that another pod took over and finished it.
set -Eeuo pipefail
trap 'echo "k8s.sh failed at line $LINENO: $BASH_COMMAND" >&2' ERR

kubectl port-forward service/api 8080:8080 > /dev/null &
forward=$!
trap 'kill $forward' EXIT

api() { curl -sS --fail-with-body --max-time 15 -H "X-API-Key: local-development-key-0123456789abc" -H "Content-Type: application/json" "$@"; }
field() { python3 -c "import json, sys; print(json.load(sys.stdin)['$1'])"; }
sql() { kubectl exec deploy/postgres -- psql -U stepsafe -At -c "$1"; }

for _ in $(seq 30); do
  api localhost:8080/v1/runs > /dev/null 2>&1 && break
  sleep 1
done
run=$(api -H "Idempotency-Key: k8s-$RANDOM" -d '{"steps": 60, "maxStepMillis": 1000}' \
  localhost:8080/v1/workflows/load/runs | field runId)
sleep 5
owner=$(sql "SELECT lease_owner FROM workflow_run WHERE id = '$run'")
pod=""
for name in $(kubectl get pods -l app=worker -o jsonpath='{.items[*].metadata.name}'); do
  if [[ $owner == "$name"* ]]; then
    pod=$name
  fi
done
if [ -z "$pod" ]; then
  echo "Run $run is owned by '$owner', which matches no worker pod" >&2
  exit 1
fi
echo "Run $run is owned by pod $pod"
kubectl delete pod --grace-period=0 --force "$pod"

for _ in $(seq 120); do
  status=$(api "localhost:8080/v1/runs/$run" | field status)
  if [ "$status" = COMPLETED ]; then
    break
  fi
  sleep 1
done
token=$(sql "SELECT lease_token FROM workflow_run WHERE id = '$run'")
echo "Run ended as $status after $((token - 1)) takeover(s)"
if [ "$status" != COMPLETED ] || [ "$token" -lt 2 ]; then
  echo "Expected a completed run with at least one takeover" >&2
  exit 1
fi
