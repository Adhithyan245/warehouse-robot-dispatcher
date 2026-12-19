#!/usr/bin/env bash
# Chaos test: kill a robot worker pod in the middle of a load test, then let
# the load test's reconciliation say whether any task was lost or done twice.
#
# What the kill does: the pod dies without finishing its batch, so the
# messages it held stay invisible until their 30 s visibility timeout runs
# out, and their ledger claims stay held until the 30 s lease expires. Then
# another robot picks them up. Nothing should be lost; a few tasks may reach
# the DLQ early, because the killed delivery still counts toward
# maxReceiveCount.
#
# Usage: TASKS=2000 KILL_AFTER_S=5 ./scripts/chaos_test.sh
set -euo pipefail
NS=dispatcher
TASKS=${TASKS:-2000}
KILL_AFTER_S=${KILL_AFTER_S:-5}
cd "$(dirname "$0")/.."

kubectl -n "$NS" delete job loadtest --ignore-not-found --wait=true
sed "s/value: \"2000\"/value: \"$TASKS\"/" k8s/loadtest-job.yaml | kubectl apply -f -

echo "waiting for the load test to finish submitting ..."
for _ in $(seq 1 180); do
  if kubectl -n "$NS" logs job/loadtest 2>/dev/null | grep -q "waiting for the queue to drain"; then break; fi
  sleep 2
done
sleep "$KILL_AFTER_S"

VICTIM=$(kubectl -n "$NS" get pods -l app=worker --field-selector=status.phase=Running \
  -o jsonpath='{.items[0].metadata.name}')
echo "killing $VICTIM mid-run (no grace period, like a robot losing power)"
kubectl -n "$NS" delete pod "$VICTIM" --grace-period=0 --force

echo "waiting for the load test to drain and reconcile ..."
for _ in $(seq 1 600); do
  OK=$(kubectl -n "$NS" get job loadtest -o jsonpath='{.status.succeeded}')
  BAD=$(kubectl -n "$NS" get job loadtest -o jsonpath='{.status.failed}')
  if [ -n "$OK" ] || [ -n "$BAD" ]; then break; fi
  sleep 2
done
kubectl -n "$NS" logs job/loadtest | grep -v "^RESULTS_JSON " || true
kubectl -n "$NS" logs job/loadtest | sed -n 's/^RESULTS_JSON //p' > chaos-results.json || true
echo "killed worker: $VICTIM"

if [ "${OK:-0}" = "1" ]; then
  echo "CHAOS TEST PASSED: no task lost or completed twice"
else
  echo "CHAOS TEST FAILED (or timed out)"
  exit 1
fi
