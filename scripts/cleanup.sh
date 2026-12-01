#!/usr/bin/env bash
# Teardown. Default: remove derived outputs + Docker image, KEEP raw data and the report.
#   bash scripts/cleanup.sh          -> remove clean/quarantine data, temp files, Docker image
#   bash scripts/cleanup.sh --all    -> also remove raw data and all outputs
source "$(dirname "$0")/_common.sh"
echo "== Disk before"; df -h / | tail -1
rm -rf data/clean data/quarantine output/badbatch output/_rerun
if [ "${1:-}" = "--all" ]; then chmod -R u+w data 2>/dev/null || true; rm -rf data output; fi
docker image rm "$IMAGE" 2>/dev/null || true
docker builder prune -f >/dev/null 2>&1 || true
echo "== Disk after"; df -h / | tail -1
echo "Remember: shelve or stop the Jetstream2 instance in Exosphere when you are finished."
