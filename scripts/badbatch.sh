#!/usr/bin/env bash
# Runs with --network none: the container cannot reach the Internet.
source "$(dirname "$0")/_common.sh"
run none badbatch
