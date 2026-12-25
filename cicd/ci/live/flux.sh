#!/bin/bash
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# Live Flux for qtop: a one-broker test instance in the fluxrm/flux-sched image (test brokers share
# one host name, which qtop refuses), with running and bulk-submitted jobs. Run as the image's user.
set -euo pipefail
flux start --test-size=1 bash -euo pipefail -c '
  for n in 1 2 3; do flux submit -n 2 sleep 900 >/dev/null; done
  flux bulksubmit -n 1 sleep {} ::: 900 901 902 >/dev/null
  sleep 3; flux jobs -a
  cd /qtop
  PYTHONDONTWRITEBYTECODE=1 python3 tools/live_check.py --backend flux \
    --jobs "$(flux jobs -n -o {id} | wc -l)" --nodes "$(flux getattr size)" \
    --users "$(flux jobs -n -o {username} | sort -u | paste -sd,)"
'
