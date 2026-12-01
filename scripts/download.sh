#!/usr/bin/env bash
# The ONLY step that uses the network. The date window is set in config/cleaning-plan.json
source "$(dirname "$0")/_common.sh"
if [ -f data/raw/manifest.json ]; then echo "Raw data already present (delete data/raw to re-download)."; cat data/raw/manifest.json; exit 0; fi
run bridge download
chmod a-w data/raw/*.csv   # raw zone is read-only from now on
ls -lh data/raw
