#!/bin/bash
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# Usage, from the checkout: CONTAINER=podman cicd-tests/live/run.sh slurm|torque|flux
# Runs <scheduler>.sh in the stock image that <scheduler>.Dockerfile pins, with the checkout read-only at /qtop
# and this folder at /live, so it can sit anywhere (LIVE_DIR in the Makefile).
set -euo pipefail
live=$(cd "$(dirname "$0")" && pwd)
image=$(sed -n 's/^FROM //p' "$live/$1.Dockerfile")
exec "${CONTAINER:-docker}" run --rm --hostname "$1host" --ulimit memlock=-1:-1 -v "$PWD:/qtop:ro" -v "$live:/live:ro" "$image" bash "/live/$1.sh"
