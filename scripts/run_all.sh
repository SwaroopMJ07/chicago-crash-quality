#!/usr/bin/env bash
source "$(dirname "$0")/_common.sh"
for step in start download assess clean verify badbatch report; do
  echo; echo "################ $step ################"
  bash "scripts/$step.sh"
done
echo; echo "Done. Main report: output/quality-report.txt   Figures: output/figures/"
