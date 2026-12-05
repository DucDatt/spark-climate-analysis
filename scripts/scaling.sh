#!/usr/bin/env bash
# Strong-scaling experiment: same pipeline & data, 6 -> 4 -> 2 -> 1 executors (2 cores each).
#  - ETL workload: the 12 most recent yearly files (2014-2025). gzip is not
#    splittable, so 1 file = 1 task; 12 files divide evenly over 2/4/12 cores.
#    Output goes to a scratch dir that is deleted afterwards.
#  - Analysis stages read the canonical Parquet lake (all years) built by the full run.
#  - The CSV-vs-Parquet "format" stage is measured only in the full run.
# usage: scripts/scaling.sh [executor counts...]   (default: 6 4 2 1)
set -uo pipefail
cd "$(dirname "$0")/.."
COUNTS=${*:-6 4 2 1}
STAGES=etl,normals,anomaly,trend,heatwave,models,kmeans
for E in $COUNTS; do
  scripts/run_app.sh "ghcn-scale-e$E" "$E" \
    --stages "$STAGES" \
    --etl-years "${ETL_YEARS:-2014-2025}" \
    --etl-out "/data/scratch/e$E/daily" --cleanup-etl \
    --max-stations "${MAX_STATIONS:-800}" --model-partitions 96 \
    || echo "run e$E failed"
done
