#!/usr/bin/env bash
# Shared settings. Runs the container as YOUR user (not root) so output files belong to you.
set -euo pipefail
cd "$(dirname "$0")/.."
IMAGE="i535-crash-quality:1.0"
run() {   # run <network: none|bridge> <subcommand> [args]
  local net="$1"; shift
  docker run --rm --network "$net" --user "$(id -u):$(id -g)" \
    --memory 4g --cpus 2 \
    -v "$PWD":/work "$IMAGE" "$@"
}
