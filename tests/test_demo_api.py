## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""contrib/demo-api: every request that the page offers has its file, and nothing refers outside the site."""

import json
import re
import runpy
from pathlib import Path

import pytest

pytestmark = pytest.mark.checkout


@pytest.fixture(scope="module")
def demo_api():
    return runpy.run_path(str(Path(__file__).resolve().parents[1] / "contrib/demo-api/demo_api.py"))


def test_every_request_of_the_page_has_an_answer(demo_api, tmp_path, capsys):
    demo_api["main"](["--output-dir", str(tmp_path)])
    written = {path.relative_to(tmp_path).as_posix() for path in tmp_path.rglob("*") if path.is_file()}
    assert capsys.readouterr().out.startswith("%d files in " % len(written))
    text = (tmp_path / "openapi.json").read_text(encoding="utf-8")
    offered = {"index.html", "openapi.json"}
    for path, methods in json.loads(text)["paths"].items():
        parameters = methods["get"].get("parameters", [])
        choices = parameters[0]["schema"]["enum"] if parameters else [""]
        offered.update(re.sub(r"\{\w+\}", choice, path).lstrip("/") for choice in choices)
        assert not parameters or parameters[0]["schema"]["default"] == choices[0]
    assert offered == written
    state = json.loads((tmp_path / "api.json").read_text(encoding="utf-8"))
    assert json.loads((tmp_path / "nodes/tray01.json").read_text(encoding="utf-8")) in state["nodes"]
    schema = json.loads((tmp_path / "schema.json").read_text(encoding="utf-8"))
    references = set(re.findall(r'"\$ref": "([^"]+)"', text))
    assert references == {"schema.json", "schema.json#/$defs/node", "schema.json#/$defs/job"}
    assert {"node", "job"} <= set(schema["$defs"])


def test_the_browser_checks_what_the_page_loads(demo_api):
    loaded = re.findall(r'(?:src|href)="(https://[^"]+)" integrity="sha256-[\w+/]{43}="', demo_api["PAGE"])
    assert len(loaded) == 2 == demo_api["PAGE"].count("https://")
    assert all(re.search(r"@\d+\.\d+\.\d+/", url) for url in loaded)
