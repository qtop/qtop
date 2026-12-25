#!/bin/bash
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# Usage: CONTAINER=podman cicd/ci/live/run.sh slurm|torque|flux
# Runs cicd/ci/live/<scheduler>.sh in the stock image that <scheduler>.Dockerfile pins, with this checkout read-only at /qtop.
set -euo pipefail
live=$(cd "$(dirname "$0")" && pwd)
image=$(sed -n 's/^FROM //p' "$live/$1.Dockerfile")
exec "${CONTAINER:-docker}" run --rm --hostname "$1host" --ulimit memlock=-1:-1 -v "$live/../../..:/qtop:ro" "$image" bash "/qtop/cicd/ci/live/$1.sh"
