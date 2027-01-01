#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Check cluster-state compatibility between this checkout and a release, in both directions.

Each committed scheduler sample is collected into a state and validated by the other side:

- newer reads older: states a release writes must validate here. Always required.
- older reads newer: states written here must validate in the release. A failure is allowed only
  when docs/cluster-state-model.md's "Compatibility across releases" table has a row for this
  version (the break is then documented), or with --allow-forward-break.

The release runs from a temporary git worktree; nothing is installed. Usage:

    python tools/state_compat.py [--base v0.9.20261126] [--allow-forward-break]
"""

import argparse
import json
import os
import re
import subprocess  # nosec B404 - runs git and this interpreter, argv lists, never a shell
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TABLE = ROOT / "docs" / "cluster-state-model.md"

## Runs inside either tree (cwd = that tree): export the samples' states, or validate states.
HELPER = r"""
import json, logging, sys, tempfile
sys.path.insert(0, "tools")
logging.disable(logging.WARNING)  # the samples' own parser warnings are not this check's result
mode, out = sys.argv[1], sys.argv[2]
if mode == "export":
    from qtop_py import configuration, core_api
    from qtop_py.schedulers import registry
    from qtop_py.snapshot import Snapshot
    from validate_scheduler_samples import discover_cases
    backends = registry.discover_qtop_batch_systems()
    config = configuration.with_backend_defaults({})
    written = {}
    for case in discover_cases(sorted(backends), "tests/plugins/slurm_samples"):
        if "-s" not in case["args"]:
            continue
        with tempfile.TemporaryDirectory() as workdir:
            state = core_api.collect(backends[case["scheduler"]], workdir, core_api.BackendOptions(SOURCEDIR=str(case["source"])), config=config).state
        written[case["name"]] = Snapshot.from_cluster_state(state).to_cluster_state()  # as qtop saves it
    json.dump(written, open(out, "w"))
else:
    from qtop_py.core_cluster_state import validate_cluster_state
    results = {}
    for name, state in json.load(open(mode)).items():
        try:
            validate_cluster_state(state)
            results[name] = ""
        except Exception as error:  # noqa: BLE001 - report every rejection by name
            results[name] = "%s: %s" % (type(error).__name__, error)
    json.dump(results, open(out, "w"))
"""


def run(tree, *arguments):
    """Run HELPER in tree with this interpreter; raise on failure."""
    env = dict(os.environ, PYTHONPATH=str(tree))
    subprocess.run([sys.executable, "-c", HELPER] + list(arguments), cwd=str(tree), env=env, check=True, stdout=subprocess.DEVNULL)  # nosec B603


def last_release():
    """Return the newest v* tag reachable from HEAD."""
    return subprocess.check_output(["git", "describe", "--tags", "--abbrev=0", "--match", "v*", "HEAD"], cwd=str(ROOT), universal_newlines=True).strip()


def documented_break(version):
    """True if the compatibility table has a row for version."""
    return bool(re.search(r"^\| %s \|" % re.escape(version), TABLE.read_text(encoding="utf-8"), re.M))


def compare(base, scratch):
    """Return (older reads newer, newer reads older) results: {sample: "" or the rejection}."""
    release = scratch / "release"
    subprocess.check_call(["git", "worktree", "add", "--quiet", "--detach", "--", str(release), base], cwd=str(ROOT))
    try:
        run(ROOT, "export", str(scratch / "head.json"))
        run(release, "export", str(scratch / "release.json"))
        run(release, str(scratch / "head.json"), str(scratch / "forward.json"))
        run(ROOT, str(scratch / "release.json"), str(scratch / "backward.json"))
    finally:
        subprocess.call(["git", "worktree", "remove", "--force", str(release)], cwd=str(ROOT))
    return json.loads((scratch / "forward.json").read_text()), json.loads((scratch / "backward.json").read_text())


def main():
    """Compare with the release; return 1 on an undocumented or backward break."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", help="release tag or commit to compare with (default: the newest v* tag)")
    parser.add_argument("--allow-forward-break", action="store_true", help="accept that the release cannot read states written here")
    args = parser.parse_args()
    sys.path.insert(0, str(ROOT))
    from qtop_py import __version__

    base = args.base or last_release()
    with tempfile.TemporaryDirectory(prefix="qtop-state-compat-") as scratch:
        forward, backward = compare(base, Path(scratch))
    here = "v%s (this checkout)" % __version__  # named like the release tag it will get
    for label, results in (("%s reads %s" % (base, here), forward), ("%s reads %s" % (here, base), backward)):
        failed = {name: error for name, error in results.items() if error}
        print("%s: %d/%d samples" % (label, len(results) - len(failed), len(results)))
        for name, error in sorted(failed.items()):
            print("  %s: %s" % (name, error))
    status = 0
    if any(backward.values()):
        print("state-compat: this qtop must read every state %s writes; keep an upgrade-on-read for it" % base)
        status = 1
    if any(forward.values()) and not (args.allow_forward_break or documented_break(__version__)):
        print("state-compat: %s cannot read states from %s; add a %s row to the compatibility table in %s" % (base, here, __version__, TABLE.relative_to(ROOT)))
        status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
