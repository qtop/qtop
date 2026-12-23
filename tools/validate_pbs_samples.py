#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Run qtop against archived PBS samples, save rendered output and check job and node counts.

Usage:
    python tools/validate_pbs_samples.py /path/to/pbs-samples --limit 100 --output artifacts/pbs-rendered
"""

import argparse
import json
import re
import subprocess
import tempfile
from pathlib import Path

try:
    from tools.private_output import private_output_dir
except ImportError:  # run as a script: tools/ itself is sys.path[0]
    from private_output import private_output_dir

DEFAULT_OUTPUT = Path("artifacts/pbs-rendered")

GOLDEN_PBS_SAMPLES = (
    "gef_yBVifVBTyE44AKnehzSrvA",
    "gef_y2pQK8d9fstnQElgx8wuCw",
    "gef_xwILYNMpoabX4PDGYXIZAA",
    "gef_wd3MkxlAScZhd6-vEQakrg",
    "gef_kbgwjKhQ6rWy2ZFn_JkHgA",
    "gef_chUMytd1bwcB5Cbc59FHRA",
    "gef_i2OQxcmsYH3GAQnonKVqoA",
    "gef_nYSEKsd7-JpjqvOfI8UyNg",  # pragma: allowlist secret - a sample ID, not a credential
    "gef_Ab0XLTIet2_e9SoSN-TV1g",
    "gef_BiUgx8_5M6to8nP2BPBcfg",
)


JOB_ROW = re.compile(r"^\s*\d[\d\[\]-]*[.\w-]*\S*\s+\S")  # qstat: "1234.server  name  user ..."
NQS_ROW = re.compile(r"^\s*\d+:\s+\S+\s+\d+\s")  # legacy NQS qstat: "1:  name  1234 ..."


def expected_counts(sample_dir):
    """Count the jobs in qstat.txt and the nodes in pbsnodes_a.txt, independently of qtop's parser."""
    qstat = (sample_dir / "qstat.txt").read_text(encoding="utf-8", errors="replace")
    if qstat.lstrip().startswith("{"):
        jobs = len(json.loads(qstat).get("Jobs") or {})
    else:
        rows = [line for line in qstat.splitlines() if JOB_ROW.match(line)]
        nqs = "type=BATCH" in qstat or not rows
        jobs = sum(1 for line in qstat.splitlines() if NQS_ROW.match(line)) if nqs else len(rows)
    nodes = (sample_dir / "pbsnodes_a.txt").read_text(encoding="utf-8", errors="replace").splitlines()
    return {"jobs": jobs, "nodes": sum(1 for line in nodes if re.match(r"^\S", line))}


def render_sample(sample_dir, output_dir):
    """Render one PBS sample with ./qtop into output_dir and export its state; return the result."""
    with tempfile.TemporaryDirectory() as export_dir:
        proc = subprocess.run(
            ["./qtop", "-b", "pbs", "-s", str(sample_dir), "-c", "ON", "-E", "-o", "savepath=" + export_dir],
            universal_newlines=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=8,
        )
        exports = sorted(Path(export_dir).glob("qtop_json_*.json"))
        if proc.returncode != 0 or not proc.stdout.strip() or not exports:
            return None
        state = json.loads(exports[0].read_text(encoding="utf-8"))

    output_file = output_dir / f"{sample_dir.name}.ans"
    output_file.write_text(proc.stdout)
    return {
        "sample": sample_dir.name,
        "output": output_file.name,
        "counts": {"jobs": len(state["jobs"]), "nodes": len(state["nodes"])},
        "expected": expected_counts(sample_dir),
        "stderr_tail": proc.stderr.splitlines()[-5:],
    }


def report_mismatches(manifest):
    """Print each sample whose job or node count differs from its files; return how many."""
    mismatches = [entry for entry in manifest if entry["counts"] != entry["expected"]]
    for entry in mismatches:
        print(f"count mismatch in {entry['sample']}: qtop {entry['counts']}, files {entry['expected']}")
    return len(mismatches)


def main() -> int:
    """Render up to --limit PBS samples and return non-zero on any failure."""
    parser = argparse.ArgumentParser()
    parser.add_argument("samples_dir", type=Path)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="Private output directory (default: %(default)s)")
    parser.add_argument(
        "--skip-golden-samples",
        action="store_true",
        help="Do not force the curated 10-sample golden set into the rendered output.",
    )
    args = parser.parse_args()

    sample_dirs = sorted(path for path in args.samples_dir.iterdir() if path.is_dir())
    try:
        args.output = private_output_dir(args.output)
    except ValueError as error:
        parser.error(str(error))
    manifest = []
    seen = set()

    if not args.skip_golden_samples:
        for sample in GOLDEN_PBS_SAMPLES[: args.limit]:
            sample_dir = args.samples_dir / sample
            if not sample_dir.is_dir():
                raise FileNotFoundError(f"golden PBS sample not found: {sample_dir}")
            entry = render_sample(sample_dir, args.output)
            if entry is None:
                raise RuntimeError(f"golden PBS sample failed to render: {sample_dir}")
            entry["golden"] = True
            manifest.append(entry)
            seen.add(sample_dir.name)

    for sample_dir in sample_dirs:
        if len(manifest) >= args.limit:
            break
        if sample_dir.name in seen:
            continue
        entry = render_sample(sample_dir, args.output)
        if entry is None:
            continue
        manifest.append(entry)

    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2))
    mismatches = report_mismatches(manifest)
    print(f"validated={len(manifest)} count_mismatches={mismatches} output={args.output}")
    return 0 if len(manifest) >= args.limit and not mismatches else 1


if __name__ == "__main__":
    raise SystemExit(main())
