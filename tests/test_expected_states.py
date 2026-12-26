## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make dev-expected-states: the recorded digest names a file whose bytes it is the SHA-256 of."""

import hashlib
import json
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
import expected_states  # noqa: E402


def test_each_export_is_saved_under_its_digest_and_an_unchanged_run_reports_nothing(tmp_path, monkeypatch, capsys):
    recorded = tmp_path / "expected-states.json"
    shutil.copy(str(expected_states.EXPECTED_STATES), str(recorded))
    monkeypatch.setattr(expected_states, "EXPECTED_STATES", recorded)
    monkeypatch.setattr(expected_states, "replay_cases", lambda real=expected_states.replay_cases: [case for case in real() if case["name"] == "kubernetes-basic"])
    assert expected_states.main(["--export-dir", str(tmp_path / "exports")]) == 0
    (export,) = (tmp_path / "exports").iterdir()
    assert export.name == hashlib.sha256(export.read_bytes()).hexdigest() + ".json"
    assert json.loads(recorded.read_text())["kubernetes-basic"]["sha256"] + ".json" == export.name
    assert capsys.readouterr().out.startswith("1 samples, 0 changed;")
