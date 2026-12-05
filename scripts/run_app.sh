#!/usr/bin/env bash
# Submit one pipeline run, wait for it, save driver log + metrics locally.
# usage: scripts/run_app.sh NAME EXECUTORS [pipeline args...]
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG=$PWD/kubeconfig.yaml
NAME=$1
NS=spark-jobs
mkdir -p results/logs results/runs

kubectl -n $NS create configmap ghcn-app --from-file=jobs/ghcn_pipeline.py --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n $NS delete sparkapplication "$NAME" --ignore-not-found >/dev/null
python3 scripts/sparkapp.py "$@" | kubectl apply -f -

start=$(date +%s)
while true; do
  state=$(kubectl -n $NS get sparkapplication "$NAME" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  case "$state" in
    COMPLETED|FAILED|SUBMISSION_FAILED|FAILING) break ;;
  esac
  sleep 15
done
end=$(date +%s)
echo "$NAME finished: $state after $((end - start))s (incl. pod scheduling)"

kubectl -n $NS logs "$NAME-driver" > "results/logs/$NAME.log" 2>&1 || true
grep -E "=== stage|Error|Traceback" "results/logs/$NAME.log" | tail -30 || true
kubectl -n $NS exec ghcn-shell -- cat "/data/runs/$NAME/metrics.json" > "results/runs/$NAME.json" 2>/dev/null || true
echo "{\"name\":\"$NAME\",\"state\":\"$state\",\"wall_seconds\":$((end - start))}" > "results/runs/$NAME.wall.json"
kubectl -n $NS delete sparkapplication "$NAME" >/dev/null
[ "$state" = "COMPLETED" ]
