#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
for step in check_input batch_processing train_model streaming_job build_report; do
  echo; echo "================  $step  ================"
  python src/${step}.py $( [ "$step" = "streaming_job" ] && echo "--interval 2" )
done
echo; echo "DONE. Open output/reports/pipeline_report.md"
