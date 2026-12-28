#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Record what qtop -E exports from each committed sample: its job, node and queue counts and a digest.

tests/plugins/expected-states.json holds one line per sample; the conformance test compares every
export with it. The digest is SHA-256 over canonical JSON (sorted keys, no spaces), so another
implementation of qtop, in any language, can check itself against the same file. Run
make dev-expected-states after a change meant to alter what qtop reads: it rewrites the file, names the
samples that changed and saves each full export, those canonical bytes, as <sha256>.json in
--export-dir. Named by content, the exports of every version can share one directory, such as
expected-states/ in the qtop-artifacts repository, and the recorded digest finds each one there.
"""

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from validate_scheduler_samples import ROOT, SAMPLES_ROOT, discover_cases, registered_schedulers

EXPECTED_STATES = SAMPLES_ROOT / "expected-states.json"


def canonical(state):
    """Return an exported state as canonical JSON bytes: sorted keys, no spaces, ASCII."""
    return json.dumps(state, sort_keys=True, separators=(",", ":")).encode("ascii")


def state_digest(state):
    """Return the counts and SHA-256 of the canonical JSON of an exported state."""
    return dict({key: len(state[key]) for key in ("jobs", "nodes", "queues")}, sha256=hashlib.sha256(canonical(state)).hexdigest())


def replay_cases():
    """Return the sample cases that read committed traces (the generated demos have none)."""
    return [case for case in discover_cases(registered_schedulers(), SAMPLES_ROOT / "slurm_samples") if "-s" in case["args"]]


def export_state(case, scratch):
    """Run qtop -E on the case's traces, with scratch as HOME and save path; return the exported state, its dates read as UTC."""
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", case["scheduler"], "-s", str(case["source"]), "-c", "OFF", "-E", "-O", "-o", "savepath=" + scratch]
    run = subprocess.run(command, cwd=str(ROOT), env=dict(os.environ, HOME=scratch, TZ="UTC0"), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, universal_newlines=True)
    if run.returncode:
        raise SystemExit("%s failed:\n%s" % (case["name"], run.stderr))
    (export,) = Path(scratch).glob("qtop_json_*.json")
    return json.loads(export.read_text(encoding="utf-8"))


def main(argv=None):
    """Rewrite the expected-states file, save each full export by its digest and name the samples that changed."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--export-dir", default=str(ROOT / "artifacts" / "expected-states"), help="where each export is saved as <sha256>.json")
    EXPORT_DIR = Path(parser.parse_args(argv).export_dir).resolve()
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    old = json.loads(EXPECTED_STATES.read_text(encoding="utf-8")) if EXPECTED_STATES.exists() else {}
    new = {}
    for case in replay_cases():
        with tempfile.TemporaryDirectory(prefix="qtop-expected-") as scratch:
            state = export_state(case, scratch)
        new[case["name"]] = state_digest(state)
        (EXPORT_DIR / (new[case["name"]]["sha256"] + ".json")).write_bytes(canonical(state))
    lines = ",\n".join(" %s: %s" % (json.dumps(name), json.dumps(entry)) for name, entry in sorted(new.items()))
    EXPECTED_STATES.write_text("{\n%s\n}\n" % lines, encoding="utf-8")
    changed = ["\n  %s %s" % (name, new[name]["sha256"]) for name in new if old.get(name) != new[name]]
    print("%d samples, %d changed%s; full exports in %s" % (len(new), len(changed), "".join(changed), EXPORT_DIR))
    return 0


if __name__ == "__main__":
    sys.exit(main())
