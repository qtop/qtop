## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The agent guidance stays true: every path, make target and backend it names exists, and the repo map lists every backend."""

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.checkout
ROOT = Path(__file__).resolve().parents[1]
GUIDES = (ROOT / "AGENTS.md", ROOT / "qtop_py/plugins/AGENTS.md", ROOT / "tests/AGENTS.md", ROOT / "skills/qtop-python-release/SKILL.md")
TARGETS = set(re.findall(r"^([A-Za-z0-9_-]+)::?", "\n".join((ROOT / name).read_text(encoding="utf-8") for name in ("Makefile", "cicd/cicd.mk")), re.M))


def expand(token):
    """Return token with a {a,b} group expanded into each alternative."""
    match = re.search(r"\{([^}]*)\}", token)
    if not match:
        return [token]
    return [item for choice in match.group(1).split(",") for item in expand(token[: match.start()] + choice + token[match.end() :])]


def paths_named(text):
    """Return the repository paths a guide names in backticks; placeholders and globs are left out."""
    tokens = re.findall(r"`([^`\s]+)`", text)
    return sorted({path for token in tokens if "/" in token and not re.search(r"[<>*$=(:]|^\.\.|^origin/|https?:", token) for path in expand(token)})


@pytest.mark.parametrize("guide", GUIDES, ids=lambda path: str(path.relative_to(ROOT)))
def test_every_path_and_make_target_a_guide_names_exists(guide):
    text = guide.read_text(encoding="utf-8")
    places = (ROOT, ROOT / "qtop_py", guide.parent)
    missing = [path for path in paths_named(text) if not any((place / path).exists() for place in places)]
    assert not missing, "%s names paths that do not exist: %s" % (guide.name, missing)
    unknown = sorted(set(re.findall(r"(?:^|`)make ([a-z][\w-]*)", text, re.M)) - TARGETS)
    assert not unknown, "%s names make targets the Makefile lacks: %s" % (guide.name, unknown)


def test_the_repo_map_lists_every_backend():
    text = GUIDES[0].read_text(encoding="utf-8")
    listed = {Path(path).stem for path in paths_named(text) if path.startswith("qtop_py/plugins/")} | set(re.findall(r"`(\w+)\.py` holds", text))
    modules = {path.stem for path in (ROOT / "qtop_py/plugins").glob("*.py") if path.stem != "__init__"}
    assert modules <= listed, "add these backends to the AGENTS.md repo map: %s" % sorted(modules - listed)


def test_the_check_sees_a_stale_path():
    assert paths_named("`qtop_py/plugins/{a,b}.py` and `tests/<x>/` and `docs/x.md`") == ["docs/x.md", "qtop_py/plugins/a.py", "qtop_py/plugins/b.py"]
