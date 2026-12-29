## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import re
from pathlib import Path

import pytest
import tomli
from packaging.markers import default_environment
from packaging.requirements import Requirement


@pytest.mark.parametrize("implementation, expected", (("cpython", True), ("pypy", False)))
def test_atheris_is_selected_only_for_the_supported_interpreter(implementation, expected):
    requirements = (Path(__file__).resolve().parents[1] / "requirements-ci.txt").read_text()
    requirement = Requirement(next(line for line in requirements.splitlines() if line.startswith("atheris==")))
    environment = default_environment()
    environment.update(python_version="3.12", sys_platform="linux", platform_machine="x86_64", implementation_name=implementation)
    assert requirement.marker.evaluate(environment) is expected


def test_the_tools_conftest_requires_are_pinned_for_every_python(monkeypatch):
    import conftest

    requirements = (Path(__file__).resolve().parents[1] / "requirements-ci.txt").read_text(encoding="utf-8")
    assert all(re.search(r"^%s==[^;\s]+$" % re.escape(name), requirements, re.M) for name in conftest.REQUIRED_TOOLS.values())
    monkeypatch.setitem(conftest.REQUIRED_TOOLS, "qtop_no_such_tool", "qtop-no-such-tool")
    with pytest.raises(pytest.UsageError, match="qtop-no-such-tool; run make ci-deps .* make agent-check"):
        conftest.pytest_configure(None)


def test_build_set_is_hash_pinned_and_matches_the_ci_pins():
    root = Path(__file__).resolve().parents[1]

    def pins(name):
        return dict(re.findall(r"^([A-Za-z0-9_.-]+)==([^\s;]+)", (root / name).read_text(), re.M))

    build, ci = pins("requirements-build.txt"), pins("requirements-ci.txt")
    assert {"build", "setuptools"} <= set(build) <= set(ci)
    assert all(build[name] == ci[name] for name in build)
    assert (root / "requirements-build.txt").read_text().count("--hash=sha256:") >= len(build)


@pytest.mark.checkout
def test_the_sbom_tool_installs_only_pinned_packages():
    """--no-deps installs exactly the listed pins, so a new upload to PyPI cannot change what writes the release SBOM."""
    root = Path(__file__).resolve().parents[1]
    pins = [line for line in (root / "cicd/ci/requirements-sbom.txt").read_text(encoding="utf-8").splitlines() if not line.startswith("#")]
    assert any(line.startswith("cyclonedx-bom==") for line in pins) and all(re.match(r"[A-Za-z0-9_.-]+==[^;\s]+(; .+)?$", line) for line in pins)
    assert "--no-deps -r $(CICD_DIR)/ci/requirements-sbom.txt" in (root / "cicd/cicd.mk").read_text(encoding="utf-8")


def test_pre_commit_ruff_matches_the_ci_pin():
    root = Path(__file__).resolve().parents[1]
    hooks = (root / ".pre-commit-config.yaml").read_text()
    requirements = (root / "requirements-ci.txt").read_text()
    hook_rev = re.search(r"ruff-pre-commit\n\s+rev: v(\S+)", hooks)
    ci_pin = re.search(r"^ruff==(\S+)$", requirements, re.M)
    assert hook_rev and ci_pin and hook_rev.group(1) == ci_pin.group(1)


@pytest.mark.checkout
def test_nox_is_pinned_where_it_is_launched():
    """nox installs requirements-ci.txt, so its pin lives in the commands that start it; Dependabot does not see them."""
    root = Path(__file__).resolve().parents[1]
    noxfile = (root / "noxfile.py").read_text()
    minimum = re.search(r'^nox\.needs_version = ">=(\S+)"', noxfile, re.M)
    assert minimum
    text = noxfile + (root / "docs/local-testing.md").read_text()
    assert set(re.findall(r"\b(?:uvx nox@|pipx install nox==)([0-9][0-9.]*[0-9])", text)) == {minimum.group(1)}
    assert not re.findall(r"\b(?:uvx|pipx install) nox\b(?![@=])", text)  # every launch names the version
    assert not re.search(r"^nox\b", (root / "requirements-ci.txt").read_text(), re.M)


def test_zizmor_runs_the_osps_tools_pin():
    makefile = (Path(__file__).resolve().parents[1] / "Makefile").read_text()
    launched = re.search(r"^ZIZMOR \?= \$\(UVX\) --quiet --exclude-newer \$\(CICD_AS_OF\) zizmor@(\S+)$", makefile, re.M)
    osps = re.search(r"^OSPS_TOOLS \?= .*\bzizmor==(\S+)", makefile, re.M)
    assert launched and osps and launched.group(1) == osps.group(1)


@pytest.mark.parametrize(
    "python_version,accepted,rejected",
    (
        ("3.6", "59.6.0", "84.2.1"),
        ("3.9", "82.0.0", "84.2.1"),
        ("3.10", "84.2.1", "84.1.0"),
    ),
)
def test_build_backend_ranges_preserve_legacy_python_compatibility(python_version, accepted, rejected):
    root = Path(__file__).resolve().parents[1]
    metadata = tomli.loads((root / "pyproject.toml").read_text())
    environment = default_environment()
    environment["python_version"] = python_version
    selected = [Requirement(value) for value in metadata["build-system"]["requires"] if Requirement(value).marker.evaluate(environment)]
    assert len(selected) == 1
    assert selected[0].name == "setuptools"
    assert accepted in selected[0].specifier
    assert rejected not in selected[0].specifier


@pytest.mark.checkout
def test_every_tool_install_has_hashes_or_a_cutoff_date():
    """A file added to PyPI after the date cannot enter CI; only the pinned pip, which brings the option, goes without."""
    root = Path(__file__).resolve().parents[1]
    recipes = "".join((root / name).read_text(encoding="utf-8") for name in ("Makefile", "cicd/cicd.mk"))
    installs = [line for line in re.findall(r"^\t.*(?:-m pip|\$\(PIP\)) install.*", recipes, re.M) if "$(CICD_PIP)" not in line and "--no-index" not in line]
    assert len(installs) >= 6
    assert [line for line in installs if not re.search(r"--require-hashes|--uploaded-prior-to \"\$\((?:CICD|OSPS)_AS_OF\)\"", line)] == []
    assert re.search(r"^CICD_AS_OF \?= \d{4}-\d\d-\d\dT00:00:00Z$", recipes, re.M)
    assert "--exclude-newer $(CICD_AS_OF)" in re.search(r"^AGENT_PYTHON \?= .*", recipes, re.M).group()
