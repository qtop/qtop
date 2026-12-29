## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Validate source or prebuilt release distributions in isolated installations."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import zipfile
from configparser import ConfigParser
from email.parser import Parser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def checked(command, cwd, env=None):
    """Run command in cwd and return its output; raise RuntimeError if it fails."""
    result = subprocess.run(command, cwd=str(cwd), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True, timeout=120)
    if result.returncode:
        raise RuntimeError("%s failed:\n%s" % (command, result.stdout))
    return result.stdout


def digest(path):
    """Return the SHA-256 hex digest of a file."""
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            result.update(chunk)
    return result.hexdigest()


def check_wheel_contents(wheel, expected_version, root):
    """Check the wheel's metadata, entry point, defaults and man page; return its metadata."""
    with zipfile.ZipFile(str(wheel)) as archive:
        metadata_path = next(name for name in archive.namelist() if name.endswith(".dist-info/METADATA"))
        metadata = Parser().parsestr(archive.read(metadata_path).decode("utf-8"))
        entry_points = archive.read(metadata_path.rsplit("/", 1)[0] + "/entry_points.txt").decode("utf-8")
        entry_config = ConfigParser()
        entry_config.read_string(entry_points)
        if entry_config.get("console_scripts", "qtop") != "qtop_py.qtop:cli_main":
            raise RuntimeError("Installed console script must use the CLI error wrapper")
        if metadata["Name"] != "qtop" or metadata["Version"] != expected_version or metadata["Requires-Python"] != ">=3.6" or metadata.get_all("Requires-Dist"):
            raise RuntimeError("Incorrect package identity, Python requirement or unexpected runtime dependencies")
        for filename in ("qtopconf.yaml", "palettes.yaml", "helpfile.txt", "schema/cluster-state.schema.json", "schema/names-opentelemetry.yaml"):
            if archive.read("qtop_py/" + filename) != (root / filename).read_bytes():
                raise RuntimeError("Missing or altered installed defaults: %s" % filename)
        if "qtop_py/py.typed" not in archive.namelist():
            raise RuntimeError("The wheel must carry the PEP 561 py.typed marker")
        man = [name for name in archive.namelist() if name.endswith(".data/data/share/man/man1/qtop.1")]
        if len(man) != 1 or archive.read(man[0]) != (root / "docs/qtop.1").read_bytes():
            raise RuntimeError("Missing or altered installed defaults: man page")
    return metadata


def exercise_wheel(wheel, expected_version, root, work):
    """Check the wheel's metadata and defaults, then install it in a fresh venv and run its CLI."""
    metadata = check_wheel_contents(wheel, expected_version, root)
    environment = work / "installed"
    checked([sys.executable, "-m", "venv", str(environment)], work)
    bindir = environment / ("Scripts" if os.name == "nt" else "bin")
    python = bindir / ("python.exe" if os.name == "nt" else "python")
    cli = bindir / ("qtop.exe" if os.name == "nt" else "qtop")
    env = {name: value for name, value in dict(os.environ, HOME=str(work)).items() if name not in ("PYTHONPATH", "PYTHONHOME", "QTOP_SCHEDULER")}
    checked([str(python), "-m", "pip", "install", "--no-deps", "--no-index", str(wheel)], work, env)
    installed_path = checked([str(python), "-I", "-c", "import qtop_py; print(qtop_py.__file__)"], work, env).strip()
    if environment.resolve() not in Path(installed_path).resolve().parents:
        raise RuntimeError("Package was not imported from the clean environment")
    version = checked([str(cli), "--version"], work, env)
    if metadata["Version"] not in version:
        raise RuntimeError("Installed CLI version does not match distribution metadata")
    checked([str(cli), "--help"], work, env)
    if metadata["Version"] not in checked([str(python), "-m", "qtop_py", "--version"], work, env):
        raise RuntimeError("python -m qtop_py does not run the installed qtop")
    for backend, source in (
        ("demo", None),
        ("pbs", root / "qtop_py/contrib"),
        ("oar", root / "qtop_py/contrib"),
        ("sge", root / "qtop_py/contrib"),
        ("slurm", root / "tests/plugins/slurm_samples/basic"),
        ("slurm_json", root / "tests/plugins/slurm_json_samples/v0.0.43"),
    ):
        output = work / (backend + "-results")
        command = [str(cli), "-b", backend, "-E", "-O", "-o", "savepath=" + str(output)]
        command += ["-s", str(source)] if source is not None else []
        checked(command, work, env)
        (export,) = output.glob("qtop_json_*.json")
        state = json.loads(export.read_text())
        if not all(isinstance(state.get(key), list) for key in ("jobs", "nodes", "queues")):
            raise RuntimeError("Installed CLI produced an invalid %s export" % backend)
    print("install-check: %s defaults, version, help and all backends passed on Python %s" % (wheel.name, sys.version.split()[0]))


def validate_installation(root=ROOT, artifacts=None, wheel_only=False):
    """Build (or take) the sdist and wheel and check that both install and run.

    wheel_only installs just the prebuilt wheel, so an old interpreter needs no build tools of its own.
    """
    with tempfile.TemporaryDirectory(prefix="qtop-install-check-") as temporary:
        work = Path(temporary)
        expected_version = checked([sys.executable, "-c", "import qtop_py; print(qtop_py.__version__)"], root).strip()
        supplied = []
        if artifacts is None:
            source = work / "source"
            source.mkdir()
            for filename in ("pyproject.toml", "setup.py", "README.md", "LICENSE", "qtopconf.yaml", "palettes.yaml", "helpfile.txt", "MANIFEST.in"):
                shutil.copyfile(root / filename, source / filename)
            shutil.copytree(str(root / "qtop_py"), str(source / "qtop_py"), ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            shutil.copytree(str(root / "schema"), str(source / "schema"))
            (source / "docs").mkdir()
            shutil.copyfile(root / "docs" / "qtop.1", source / "docs" / "qtop.1")
            (source / "tools").mkdir()
            shutil.copyfile(root / "tools" / "build_py.py", source / "tools" / "build_py.py")
            checked([sys.executable, "-c", "from setuptools.build_meta import build_sdist; build_sdist('dist')"], source)
            (sdist,) = (source / "dist").glob("qtop-*.tar.gz")
        else:
            artifacts = Path(artifacts).resolve()
            files = sorted(artifacts.iterdir())
            sdists = list(artifacts.glob("qtop-*.tar.gz"))
            wheels_to_publish = list(artifacts.glob("qtop-*.whl"))
            if len(sdists) != 1 or len(wheels_to_publish) != 1 or len(files) != 2 or any(not file.is_file() or file.is_symlink() for file in files):
                raise RuntimeError("Release directory must contain exactly one qtop sdist and one wheel")
            (sdist,), (published_wheel,) = sdists, wheels_to_publish
            supplied = [published_wheel]
        hashes = {path: digest(path) for path in [sdist] + supplied}
        wheels = work / "wheels"
        if not wheel_only:
            checked([sys.executable, "-m", "pip", "wheel", "--no-deps", "--no-build-isolation", "--no-index", "--wheel-dir", str(wheels), str(sdist)], work)
        rebuilt = [] if wheel_only else list(wheels.glob("qtop-*.whl"))
        for index, candidate in enumerate(supplied + rebuilt):
            case = work / ("case-%s" % index)
            case.mkdir()
            exercise_wheel(candidate, expected_version, root, case)
        for path, before in hashes.items():
            if digest(path) != before:
                raise RuntimeError("Validation modified a release input: %s" % path)
            print("validated sha256 %s %s" % (before, path.name))
        revision = (
            subprocess.run(["git", "rev-parse", "HEAD"], cwd=str(root), stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True) if shutil.which("git") else None
        )
        return {
            "version": expected_version,
            "revision": revision.stdout.strip() if revision is not None and revision.returncode == 0 else None,
            "python": sys.version,
            "status": "passed",
            "wheel_only": wheel_only,
            "artifacts": [{"file": path.name, "sha256": value, "bytes": path.stat().st_size} for path, value in hashes.items()],
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts-dir", type=Path, help="Validate the exact prebuilt sdist/wheel pair in this directory")
    parser.add_argument("--wheel-only", action="store_true", help="With --artifacts-dir: install the prebuilt wheel only, without rebuilding it")
    parser.add_argument("--report", type=Path, help="Write verified release evidence as JSON")
    options = parser.parse_args()
    if options.wheel_only and options.artifacts_dir is None:
        parser.error("--wheel-only needs --artifacts-dir")
    if options.report:
        try:
            from tools.private_output import private_output_path, write_private_file
        except ImportError:
            from private_output import private_output_path, write_private_file

        options.report = private_output_path(options.report)
        if options.report.exists() or options.report.is_symlink():
            options.report.unlink()
    evidence = validate_installation(artifacts=options.artifacts_dir, wheel_only=options.wheel_only)
    if options.report:
        write_private_file(options.report, json.dumps(evidence, indent=2) + "\n")
