#!/usr/bin/env bash
source "$(dirname "$0")/_common.sh"
echo "== Disk space before build"; df -h / | tail -1
docker build -t "$IMAGE" .
docker image ls "$IMAGE"
mkdir -p data output
echo "== Tool versions inside the container"
docker run --rm --entrypoint python "$IMAGE" -c "import sys,pandas,numpy,matplotlib;print('python',sys.version.split()[0],'| pandas',pandas.__version__,'| numpy',numpy.__version__,'| matplotlib',matplotlib.__version__)"
