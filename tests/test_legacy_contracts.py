## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Runtime boundary contracts requiring only Python 3.6's standard library."""

import ast
import copy
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from qtop_py import configuration
from qtop_py import core_sample as sample
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.core_process import communicate_with_timeout
from qtop_py.snapshot import Snapshot

ROOT = Path(__file__).resolve().parents[1]
NEWER_MODULES = {"dataclasses", "contextvars", "graphlib", "tomllib", "zoneinfo"}
NEWER_KEYWORDS = {"capture_output", "text"}  # subprocess, Python 3.7
BUILTIN_GENERICS = {"list", "dict", "tuple", "set", "frozenset", "type"}  # PEP 585, Python 3.9


def _annotations(node):
    """Return the evaluated annotations of a function or annotated assignment; quoted ones are strings."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return [node.returns] + [arg.annotation for arg in ast.walk(node.args) if isinstance(arg, ast.arg)]
    return [node.annotation] if isinstance(node, ast.AnnAssign) else []


def _newer_construct(node):
    """Return the Python 3.7+ construct a node is, or None."""
    if type(node).__name__ == "NamedExpr":
        return "assignment expression (:=)"
    if isinstance(node, ast.arguments) and getattr(node, "posonlyargs", None):
        return "positional-only parameters"
    if isinstance(node, ast.ImportFrom) and node.module == "__future__" and any(alias.name == "annotations" for alias in node.names):
        return "from __future__ import annotations"
    if isinstance(node, (ast.Import, ast.ImportFrom)):
        modules = [alias.name for alias in node.names] if isinstance(node, ast.Import) else [node.module or ""]
        return next(("import of %s" % module for module in modules if module.split(".")[0] in NEWER_MODULES), None)
    if isinstance(node, ast.Call):
        func = node.func
        if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name) and func.value.id == "subprocess":
            return next(("subprocess %s=" % keyword.arg for keyword in node.keywords if keyword.arg in NEWER_KEYWORDS), None)
        if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name) and (func.value.id, func.attr) == ("asyncio", "run"):
            return "asyncio.run"
    return None


def py36_problems(source, name):
    """Return the Python 3.7+ constructs in source that ruff's py37 target lets through, as 'name:line: what'."""
    found = []
    for node in ast.walk(ast.parse(source, name)):
        what = _newer_construct(node)
        for part in (part for annotation in _annotations(node) if annotation is not None for part in ast.walk(annotation)):
            if isinstance(part, ast.BinOp) and isinstance(part.op, ast.BitOr):
                found.append("%s:%s: X | Y annotation (PEP 604); quote it or use Optional/Union" % (name, part.lineno))
            elif isinstance(part, ast.Subscript) and isinstance(part.value, ast.Name) and part.value.id in BUILTIN_GENERICS:
                found.append("%s:%s: %s[...] annotation (PEP 585); quote it or use typing" % (name, part.lineno, part.value.id))
        if what:
            found.append("%s:%s: %s" % (name, node.lineno, what))
    return found


class LegacyRuntimeContracts(unittest.TestCase):
    def test_runtime_and_tools_use_no_python_37_constructs(self):
        files = sorted(ROOT.glob("qtop_py/**/*.py")) + sorted(ROOT.glob("tools/*.py"))
        found = [problem for path in files for problem in py36_problems(path.read_text(encoding="utf-8"), str(path.relative_to(ROOT)))]
        self.assertEqual(found, [], "Python 3.6 is the minimum (AGENTS.md 1.2)")
        if sys.version_info < (3, 8):  # the planted walrus would not parse; the scan above is what 3.6 needs
            return
        planted = (
            "from dataclasses import field\nimport subprocess\nsubprocess.run(['x'], capture_output=True)\n"
            "def f(a: int | None, b: 'list[int]') -> list[str]:\n    return (y := a)\n"
        )
        found = [problem.split(": ", 1)[1].split(" (")[0].split(" annotation")[0] for problem in py36_problems(planted, "x.py")]
        self.assertEqual(sorted(found), ["X | Y", "assignment expression", "import of dataclasses", "list[...]", "subprocess capture_output="])

    def test_configuration_rejects_invalid_timeout_before_execution(self):
        config = configuration.with_backend_defaults(yaml_parser.parse(str(ROOT / "qtopconf.yaml")))
        configuration.validate_config(config)
        for value in (0, -1, "nan", "inf", True):
            with self.subTest(value=value):
                invalid = copy.deepcopy(config)
                invalid["scheduler_command_timeout"] = value
                with self.assertRaises(ValueError):
                    configuration.validate_config(invalid)

    def test_timeout_kills_and_reaps_scheduler_client(self):
        process = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=os.name == "posix",
        )
        try:
            with self.assertRaises(subprocess.TimeoutExpired):
                communicate_with_timeout(process, 0.05)
            self.assertIsNotNone(process.poll())
            self.assertTrue(process.stdout.closed)
            self.assertTrue(process.stderr.closed)
        finally:
            if process.poll() is None:
                process.kill()
            process.wait()

    def test_successful_collection_drains_both_pipes(self):
        process = subprocess.Popen(
            [sys.executable, "-c", "import sys; sys.stdout.write('frame'); sys.stderr.write('diagnostic')"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=os.name == "posix",
        )
        self.assertEqual(communicate_with_timeout(process, 10), (b"frame", b"diagnostic"))
        self.assertEqual(process.returncode, 0)

    def test_versioned_snapshot_capture_import_and_json_export(self):
        for version in (1, 2, 3):
            with self.subTest(version=version), tempfile.TemporaryDirectory() as directory:
                state = {"jobs": [{"id": "42", "user": "alice", "state": "R", "queue": "debug"}], "nodes": [], "queues": []}
                if version >= 2:
                    state.update(schema_version=version, source={"backend": "slurm", "cluster_id": "cluster"})
                    state["jobs"][0]["qid"] = "slurm:cluster:42"
                if version == 3:
                    state["schema_revision"] = "beta1"
                    state["jobs"][0]["parent_qid"] = "slurm:cluster:unobserved-parent"
                masked, _ = sample.anonymize_state(state)
                archive_path = Path(directory) / "sample.tar"
                with tarfile.open(str(archive_path), "w") as archive:
                    sample.save_snapshot(archive, masked, {"extract_info": None}, SimpleNamespace(ANONYMIZE=True, COLOR="OFF"), "slurm", "test", [])
                restored = sample.load_snapshot(str(archive_path))
                self.assertEqual(restored["state"], masked)
                self.assertFalse(restored["options"]["GET_GECOS"])
                self.assertIsNone(restored["config"]["extract_info"])
                output = Path(directory) / "state.json"
                Snapshot.from_cluster_state(restored["state"]).save(str(output))
                self.assertEqual(json.loads(output.read_text()), masked)
