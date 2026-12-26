#!/usr/bin/env bash
# Force-kills the worker pod that owns a run, then checks that another pod took over and finished it.
set -euo pipefail

kubectl port-forward service/api 8080:8080 > /dev/null &
forward=$!
trap 'kill $forward' EXIT
sleep 3

api() { curl -sf -H "X-API-Key: local-development-key-0123456789abc" -H "Content-Type: application/json" "$@"; }
field() { python3 -c "import json, sys; print(json.load(sys.stdin)['$1'])"; }
sql() { kubectl exec deploy/postgres -- psql -U stepsafe -At -c "$1"; }

run=$(api -H "Idempotency-Key: k8s-$RANDOM" -d '{"steps": 60, "maxStepMillis": 1000}' \
  localhost:8080/v1/workflows/load/runs | field runId)
sleep 5
owner=$(sql "SELECT lease_owner FROM workflow_run WHERE id = '$run'")
pod=$(kubectl get pods -l app=worker -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' \
  | while read -r name; do [[ $owner == "$name"* ]] && echo "$name"; done)
echo "Run $run is owned by pod $pod"
kubectl delete pod --grace-period=0 --force "$pod"

for _ in $(seq 120); do
  status=$(api "localhost:8080/v1/runs/$run" | field status)
  [ "$status" = COMPLETED ] && break
  sleep 1
done
token=$(sql "SELECT lease_token FROM workflow_run WHERE id = '$run'")
echo "Run ended as $status after $((token - 1)) takeover(s)"
[ "$status" = COMPLETED ] && [ "$token" -ge 2 ]
