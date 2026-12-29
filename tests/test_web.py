## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT

import json
import multiprocessing
import socket
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

import pytest
from support import wait_until

from qtop_py import web as web_module


@pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
def test_spawned_web_worker_serves_filename_with_spaces_and_stops(tmp_path, monkeypatch, host):
    context = multiprocessing.get_context("spawn")
    monkeypatch.setattr(web_module, "Process", context.Process)
    monkeypatch.setattr(web_module, "Queue", context.Queue)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    source = tmp_path / "state with spaces.json"
    source.write_bytes(b'{"jobs": []}\n')
    web = web_module.Web(str(tmp_path), port=port, host=host)
    opener = build_opener(ProxyHandler({}))
    try:
        web.start()
        web.set_filename(str(source))

        def served():
            try:
                with opener.open("http://127.0.0.1:%s/api.json" % port, timeout=0.5) as response:
                    return response.read()
            except URLError:
                assert web.server.exitcode is None
                return None

        assert wait_until(served, 8) == source.read_bytes()
    finally:
        web.stop()
    assert web.server.exitcode == 0
    assert not web.started
    web.stop()


def test_web_preserves_local_assets_and_falls_back_to_bundled_assets(tmp_path):
    bundled = web_module.Web(str(tmp_path))
    assert (Path(bundled.web_dir) / "index.html").is_file()
    custom = tmp_path / "web"
    custom.mkdir()
    assert Path(web_module.Web(str(tmp_path)).web_dir) == custom


def test_web_serves_only_the_page_api_json_and_its_schema(tmp_path):
    custom = tmp_path / "web"
    (custom / "sub").mkdir(parents=True)
    (custom / "index.html").write_text("custom page")
    (custom / "notes.txt").write_text("notes")
    (custom / "sub" / "deep.txt").write_text("nested")
    (tmp_path / "outside.txt").write_text("outside")
    (custom / "linked").symlink_to(tmp_path / "outside.txt")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    export, schema = tmp_path / "export.json", tmp_path / "cluster-state.schema.json"
    export.write_text("{}")
    schema.write_text('{"title": "state"}')
    web = web_module.Web(str(tmp_path), port=port, schema=str(schema))
    opener = build_opener(ProxyHandler({}))

    def status(path, method="GET", **headers):
        try:
            with opener.open(Request("http://127.0.0.1:%s%s" % (port, path), method=method, headers=headers), timeout=2) as response:
                return response.status, response.read()
        except HTTPError as error:
            with error:  # an open response is a ResourceWarning on Python 3.14+
                return error.code, b""

    try:
        web.start()

        def started():
            try:
                return status("/")
            except URLError:
                return None

        assert wait_until(started, 8) == (200, b"custom page")
        assert status("/index.html") == (200, b"custom page")
        assert status("/", "HEAD")[0] == 200
        for path in ("/notes.txt", "/linked", "/sub/", "/sub/deep.txt", "/api.json", "/../outside.txt"):
            assert status(path)[0] == 404, path
            assert status(path, "HEAD")[0] == 404, path
        assert wait_until(lambda: status("/schema.json") == (200, b'{"title": "state"}'), 8)
        assert wait_until(lambda: status("/openapi.json")[0] == 200, 8)
        assert set(json.loads(status("/openapi.json")[1])["paths"]) == {"/api.json", "/schema.json", "/summary.json", "/metrics"}
        web.set_filename(str(export))
        assert wait_until(lambda: status("/api.json")[0] == 200, 8)
        with opener.open("http://127.0.0.1:%s/api.json" % port, timeout=2) as response:
            assert response.headers["Link"] == '</schema.json>; rel="describedby"'
        for name, answer in (("localhost:8080", 200), ("[::1]", 200), ("evil.example:%s" % port, 403), ("127.0.0.1.evil.example", 403)):
            assert status("/", Host=name)[0] == answer, name
        assert web_module.host_allowed("cluster.example", "0.0.0.0")  # reachable by any name, once opened to others
        with socket.create_connection(("127.0.0.1", port), timeout=2):  # a client that says nothing does not block others
            assert status("/")[0] == 200
    finally:
        web.stop()


def test_the_openapi_description_matches_what_is_served():
    from qtop_py.checks import summary

    assert set(web_module.openapi(public=True)["paths"]) == {"/schema.json", "/summary.json"}
    described = web_module.openapi(public=False)["paths"]["/summary.json"]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
    assert described["required"] == sorted(summary({"jobs": [], "nodes": [], "queues": []}, None))  # a kind that is not installed is left out


def test_public_mode_serves_only_what_names_nobody(tmp_path):
    export = tmp_path / "export.json"
    export.write_text("{}")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    web = web_module.Web(str(tmp_path), port=port, schema=str(export))
    web.public = True
    opener = build_opener(ProxyHandler({}))

    def status(path):
        try:
            with opener.open("http://127.0.0.1:%s%s" % (port, path), timeout=2) as response:
                return response.status
        except HTTPError as error:
            with error:
                return error.code
        except URLError:
            return None

    try:
        web.start()
        web.set_filename(str(export))
        web.publish("/metrics", "text/plain", b"qtop_info 1\n")
        web.publish("/summary.json", "application/json", b"{}")  # queued last: once it is served, the others would be
        assert wait_until(lambda: status("/summary.json") == 200, 8)
        assert {path: status(path) for path in ("/schema.json", "/", "/index.html", "/api.json", "/metrics")} == {
            "/schema.json": 200,
            "/": 404,
            "/index.html": 404,
            "/api.json": 404,
            "/metrics": 404,
        }
    finally:
        web.stop()


@pytest.mark.parametrize(
    "host, public, warned", [("127.0.0.1", False, False), ("localhost", False, False), ("0.0.0.0", False, True), ("0.0.0.0", True, False), ("login1", False, True)]
)
def test_opening_the_view_to_a_network_warns_unless_it_names_nobody(monkeypatch, capsys, host, public, warned):
    from types import SimpleNamespace

    from qtop_py import qtop

    view = web_module.Web("")
    monkeypatch.setattr(view, "start", lambda: None)
    qtop._start_web(SimpleNamespace(WEB=True), view, {"experimental_web_host": host, "experimental_web_public": public})
    assert ("%s:8080 has no login" % host in capsys.readouterr().err) is warned


@pytest.mark.checkout
def test_the_launcher_does_nothing_in_a_child_process(monkeypatch):
    """Where processes are spawned (macOS, Windows), the web view's process imports the launcher as __mp_main__."""
    import runpy

    runs = []
    run_path = runpy.run_path
    monkeypatch.setattr(runpy, "run_module", lambda *args, **kwargs: runs.append(kwargs["run_name"]))
    launcher = str(Path(__file__).resolve().parents[1] / "qtop")
    monkeypatch.setattr("sys.argv", [launcher])
    monkeypatch.setattr("sys.path", list(sys.path))
    run_path(launcher, run_name="__mp_main__")
    assert runs == []
    run_path(launcher, run_name="__main__")
    assert runs == ["__main__"]
