#!/usr/bin/env bash
# Copy exported CSVs + metrics of all runs from the cluster volume into results/.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG=$PWD/kubeconfig.yaml
mkdir -p results/runs
for r in $(kubectl -n spark-jobs exec ghcn-shell -- ls /data/runs); do
  mkdir -p "results/runs/$r"
  kubectl -n spark-jobs exec ghcn-shell -- tar -C "/data/runs/$r" -cf - metrics.json $(kubectl -n spark-jobs exec ghcn-shell -- sh -c "cd /data/runs/$r && ls -d export 2>/dev/null") \
    | tar -C "results/runs/$r" -xf -
done
# executors that actually registered, per run (from driver logs)
for f in results/logs/*.log; do
  n=$(grep -c "Registered executor NettyRpcEndpointRef" "$f" || true)
  echo "$(basename "$f" .log) $n"
done > results/registered_executors.txt
ls -R results/runs | head -50
