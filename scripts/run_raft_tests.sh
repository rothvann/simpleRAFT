#!/usr/bin/env bash
set -euo pipefail

image="raft-test"

docker build -f Dockerfile.raft_test -t "$image" .
docker run --rm "$image"
