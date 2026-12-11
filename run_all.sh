#!/usr/bin/env bash
# Runs sections 2-5. Requires data/raw/food_inspections.csv (src/s0_download.py).
set -euo pipefail
cd "$(dirname "$0")/src"
for step in s1_csv_to_parquet s2_lakehouse s3_analysis s4_incremental; do
  echo "== $step"
  python "$step.py"
done
