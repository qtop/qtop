## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from qtop_py import __version__
from tools.validate_installation import ROOT, checked, digest, exercise_wheel, validate_installation


@pytest.mark.packaging
def test_source_distribution_installs_with_defaults_and_cli():
    validate_installation()


def build_release_artifacts(directory):
    source = directory / "source"
    shutil.copytree(
        str(ROOT), str(source), ignore=shutil.ignore_patterns(".git", "artifacts", "build", "dist", "*.egg-info", "__pycache__", ".*cache", ".venv", ".coverage*", ".hypothesis")
    )
    output = directory / "dist"
    checked([sys.executable, "-m", "build", "--no-isolation", "--outdir", str(output)], source)
    return output


@pytest.fixture(scope="module")
def release_artifacts(tmp_path_factory):
    return build_release_artifacts(tmp_path_factory.mktemp("release-artifacts"))


def test_packaging_workers_use_distinct_source_trees(tmp_path, monkeypatch):
    sources = []
    monkeypatch.setitem(globals(), "checked", lambda command, cwd: sources.append(cwd))
    for name in ("worker-a", "worker-b"):
        build_release_artifacts(tmp_path / name)
    assert sources[0] != sources[1] and ROOT not in sources
    assert all((source / "qtop_py" / "__init__.py").is_file() for source in sources)


@pytest.mark.parametrize("artifact", (".coverage.worker", ".hypothesis"), ids=["coverage-file", "hypothesis-directory"])
def test_packaging_snapshot_ignores_vanishing_test_outputs(tmp_path, monkeypatch, artifact):
    root = tmp_path / "checkout"
    (root / "qtop_py").mkdir(parents=True)
    (root / "qtop_py/__init__.py").write_text("source")
    generated = root / artifact
    if artifact == ".hypothesis":
        generated.mkdir()
        (generated / "seed").write_text("example")
    else:
        generated.write_text("coverage")
    ignore_patterns = shutil.ignore_patterns

    def ignore_generated(*patterns):
        ignore = ignore_patterns(*patterns)

        def discard_after_listing(path, names):
            if Path(path) == root:
                if generated.is_dir():
                    (generated / "seed").unlink()
                    generated.rmdir()
                else:
                    generated.unlink()
            return ignore(path, names)

        return discard_after_listing

    monkeypatch.setitem(globals(), "ROOT", root)
    monkeypatch.setitem(globals(), "checked", lambda command, cwd: None)
    monkeypatch.setattr(shutil, "ignore_patterns", ignore_generated)
    output = build_release_artifacts(tmp_path / "worker")
    assert (output.parent / "source/qtop_py/__init__.py").read_text() == "source"
    assert not (output.parent / "source" / artifact).exists()


@pytest.mark.packaging
def test_exact_release_artifacts_install_without_being_replaced(release_artifacts, capsys):
    before = {path.name: digest(path) for path in release_artifacts.iterdir()}
    evidence = validate_installation(artifacts=release_artifacts)
    assert evidence["status"] == "passed" and evidence["version"] == __version__
    assert {item["file"]: item["sha256"] for item in evidence["artifacts"]} == before
    assert {path.name: digest(path) for path in release_artifacts.iterdir()} == before
    assert capsys.readouterr().out.count("all backends passed") == 2


@pytest.mark.packaging
@pytest.mark.parametrize("git_available", (True, False), ids=["archive-checkout", "no-git-executable"])
def test_prebuilt_wheel_validation_without_git_metadata(release_artifacts, tmp_path, monkeypatch, capsys, git_available):
    if not git_available:
        bindir = tmp_path / "bin"
        bindir.mkdir()
        echo = shutil.which("echo")
        if echo is not None:
            # The demo backend runs echo; macOS kills system binaries copied elsewhere, so link where possible.
            try:
                (bindir / Path(echo).name).symlink_to(echo)
            except OSError:
                shutil.copy(echo, bindir / Path(echo).name)
        monkeypatch.setenv("PATH", str(bindir))
        assert shutil.which("git") is None
    source = release_artifacts.parent / "source"
    assert not (source / ".git").exists()
    evidence = validate_installation(root=source, artifacts=release_artifacts, wheel_only=True)
    assert evidence["status"] == "passed" and evidence["revision"] is None
    assert evidence["wheel_only"] is True
    assert capsys.readouterr().out.count("all backends passed") == 1


@pytest.mark.parametrize("layout", ["missing", "stale", "foreign", "symlink"])
def test_release_directory_rejects_ambiguous_inputs(tmp_path, layout):
    (tmp_path / "qtop-1.tar.gz").write_bytes(b"sdist")
    if layout != "missing":
        wheel = tmp_path / "qtop-1-py3-none-any.whl"
        if layout == "symlink":
            wheel.symlink_to(tmp_path / "qtop-1.tar.gz")
        else:
            wheel.write_bytes(b"wheel")
    if layout == "stale":
        (tmp_path / "qtop-0-py3-none-any.whl").write_bytes(b"old wheel")
    if layout == "foreign":
        (tmp_path / "other-package.tar.gz").write_bytes(b"other")
    with pytest.raises(RuntimeError, match="exactly one qtop sdist and one wheel"):
        validate_installation(artifacts=tmp_path)


@pytest.mark.packaging
@pytest.mark.parametrize("tampering", ["version", "defaults", "entrypoint", "manpage"])
def test_release_metadata_and_assets_are_checked_before_installation(release_artifacts, tmp_path, tampering):
    (original,) = release_artifacts.glob("*.whl")
    wheel = tmp_path / original.name
    with zipfile.ZipFile(str(original)) as source, zipfile.ZipFile(str(wheel), "w") as target:
        for member in source.infolist():
            data = source.read(member)
            if tampering == "version" and member.filename.endswith(".dist-info/METADATA"):
                data = data.replace(("Version: " + __version__).encode(), b"Version: 0.0.0")
            elif tampering == "defaults" and member.filename == "qtop_py/qtopconf.yaml":
                data = b"tampered"
            elif tampering == "entrypoint" and member.filename.endswith("entry_points.txt"):
                data = data.replace(b"qtop_py.qtop:cli_main", b"qtop_py.qtop:main")
            elif tampering == "manpage" and member.filename.endswith("/man1/qtop.1"):
                data = b"tampered"
            target.writestr(member, data)
    with pytest.raises(RuntimeError, match="package identity|installed defaults|console script"):
        exercise_wheel(wheel, __version__, ROOT, tmp_path)


def test_failed_release_check_removes_stale_passed_evidence(tmp_path):
    report = tmp_path / "evidence.json"
    report.write_text('{"status": "passed"}')
    result = subprocess.run(
        [sys.executable, str(ROOT / "tools/validate_installation.py"), "--artifacts-dir", str(tmp_path), "--report", str(report)], stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    assert result.returncode != 0
    assert not report.exists()


def test_citation_authors_and_keywords_match_pyproject():
    citation = (ROOT / "CITATION.cff").read_text(encoding="utf-8")
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    cited = [" ".join(pair) for pair in re.findall(r"given-names: (.+)\n\s+family-names: (.+)", citation)]
    assert cited == re.findall(r'\{ name="([^"]+)"', pyproject)
    keywords = re.search(r"^keywords = \[(.*)\]$", pyproject, re.M).group(1)
    assert re.findall(r"^  - (.+)$", citation.split("keywords:", 1)[1], re.M) == re.findall(r'"([^"]+)"', keywords)


def test_setup_py_fallback_lists_the_pyproject_classifiers():
    def classifiers(path):
        return re.findall(r'^\s+"([A-Z][^"]* :: [^"]*)",$', (ROOT / path).read_text(encoding="utf-8"), re.M)

    assert classifiers("setup.py") == classifiers("pyproject.toml") != []
