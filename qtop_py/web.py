##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
##
## SPDX-License-Identifier: MIT
##
"""The optional web view: index.html, the exported api.json and its schema.json; totals as summary.json and metrics; openapi.json."""

import json
import os
import re
from multiprocessing import Process, Queue
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Tuple, Union

from qtop_py import __version__

if TYPE_CHECKING:
    import multiprocessing.queues
    from typing import Final

PUBLIC_PATHS: "Final" = ("/schema.json", "/summary.json", "/openapi.json")  # they name no user, job, node or queue
PAGES: "Final" = ("/", "/index.html")
COUNTS: "Final" = {"type": "object", "additionalProperties": {"type": "integer", "minimum": 0}}
SUMMARY: "Final" = {"updated_utc": {"type": "string", "format": "date-time"}, "nodes": COUNTS, "jobs": COUNTS, "cpus": COUNTS, "accelerators": COUNTS}
ENDPOINTS: "Final" = {  # path: what it is, its content type and its schema
    "/api.json": ("The cluster state", "application/json", {"$ref": "/schema.json"}),
    "/schema.json": ("The JSON Schema of the cluster state", "application/json", {"type": "object"}),
    "/summary.json": ("Totals without names", "application/json", {"type": "object", "required": ["jobs", "nodes", "updated_utc"], "properties": SUMMARY}),
    "/metrics": ("Prometheus metrics", "text/plain", {"type": "string"}),
}


def openapi(public: bool) -> Dict[str, Any]:
    """Return the OpenAPI description of the data paths that are served; public keeps PUBLIC_PATHS alone."""
    paths = {
        path: {
            "get": {
                "operationId": path.strip("/").replace(".", "_"),
                "summary": summary,
                "responses": {"200": {"description": summary, "content": {content_type: {"schema": schema}}}, "404": {"description": "Not published (yet)"}},
            }
        }
        for path, (summary, content_type, schema) in ENDPOINTS.items()
        if path in PUBLIC_PATHS or not public
    }
    return {"openapi": "3.1.0", "info": {"title": "qtop web view", "version": __version__}, "paths": paths}


def is_loopback(bound: str) -> bool:
    """Whether a server bound to this address is reachable from this machine alone."""
    return bound == "localhost" or bound.startswith("127.")


def host_allowed(name: str, bound: str) -> bool:
    """Whether to answer a request for this Host: on loopback, only for localhost or an IP address.

    A web site can point its own name at 127.0.0.1 and read this server through a browser (DNS
    rebinding), but it cannot take localhost or an IP address as its name.
    """
    return not is_loopback(bound) or bool(re.fullmatch(r"(localhost|[0-9.]+|\[[0-9a-f:.]+\])?(:[0-9]+)?", name, re.I))


def accept_host(request: Any, bound: str) -> bool:
    """Return whether the request's Host is allowed; if not, answer 403."""
    allowed = host_allowed(request.headers.get("Host", "").strip(), bound)
    if not allowed:
        request.send_error(403, "Unknown Host; use localhost or the IP address")
    return allowed


def send_answer(request: Any, content_type: str, content: Union[bytes, str]) -> None:
    """Answer with content, or with the file it names; api.json links to the schema that describes it."""
    read_data = content if isinstance(content, bytes) else Path(content).read_bytes()
    request.send_response(200)
    request.send_header("Content-Type", content_type)
    request.send_header("Content-Length", str(len(read_data)))
    if request.path == "/api.json":
        request.send_header("Link", '</schema.json>; rel="describedby"')
    request.end_headers()
    request.wfile.write(read_data)


class Web(object):
    """Serve the web view from a separate process, bound to host:port (127.0.0.1:8080 by default)."""

    def __init__(self, initial_cwd: str, port: int = 8080, host: str = "127.0.0.1", schema: str = "") -> None:
        self.web_dir = os.path.join(initial_cwd, "web")
        if not os.path.isdir(self.web_dir):
            self.web_dir = os.path.join(os.path.dirname(__file__), "web")
        self.port, self.host, self.schema = port, host, schema
        self.public = False  # serve PUBLIC_PATHS alone
        self.started = False

    def start(self) -> None:
        """Start the server process."""
        self.q: "multiprocessing.queues.Queue[Any]" = Queue()
        self.server = Process(target=self._http_server, args=(self.web_dir, self.port, self.q, self.host, () if self.public else PAGES))
        self.server.start()
        self.started = True
        self.publish("/schema.json", "application/json", self.schema)
        self.publish("/openapi.json", "application/json", json.dumps(openapi(self.public)).encode("utf-8"))

    @staticmethod
    def _http_server(web_dir: str, port: int, q: "multiprocessing.queues.Queue[Any]", host: str, pages: Tuple[str, ...]) -> None:
        # Imported only in the server process: http.server alone is ~19 ms on every plain run.
        from http.server import SimpleHTTPRequestHandler
        from socketserver import ThreadingTCPServer
        from threading import Thread

        os.chdir(web_dir)

        answers: Dict[str, Tuple[str, Union[bytes, str]]] = {}

        class MyHandler(SimpleHTTPRequestHandler):
            """Serve only the page and what was published (PySCG-0055); never other files under web_dir."""

            timeout = 10  # seconds a silent client may hold a thread

            def parse_request(self) -> bool:
                """Read the request line and headers; refuse a foreign Host."""
                return SimpleHTTPRequestHandler.parse_request(self) and accept_host(self, host)

            def log_message(self, *args: Any, **kwargs: Any) -> None:
                """Quiet!"""

            def do_HEAD(self) -> None:
                if self.path in pages:
                    self.path = "/index.html"
                    SimpleHTTPRequestHandler.do_HEAD(self)
                else:
                    self.send_error(404)

            def do_GET(self) -> None:
                if self.path in answers:
                    send_answer(self, *answers[self.path])
                elif self.path in pages:
                    self.path = "/index.html"
                    SimpleHTTPRequestHandler.do_GET(self)
                else:
                    self.send_error(404)

        class MyTCPServer(ThreadingTCPServer):
            daemon_threads = True  # one slow client neither blocks the others nor delays the exit
            # Allow restarting the server while previous connections finish closing.
            allow_reuse_address = True

        httpd = MyTCPServer((host, port), MyHandler)
        thread = Thread(target=httpd.serve_forever, args=())
        thread.start()

        for path, content_type, content in iter(q.get, "stop"):
            answers[path] = (content_type, content)
        httpd.shutdown()
        httpd.server_close()
        thread.join()

    def set_filename(self, filename: str) -> None:
        """Point the server at a newly exported JSON file."""
        self.publish("/api.json", "application/json", filename)

    def publish(self, path: str, content_type: str, content: Union[bytes, str]) -> None:
        """Serve content, or the file it names, at path; when public, only if path is one of PUBLIC_PATHS."""
        if self.started and content and (path in PUBLIC_PATHS or not self.public):
            self.q.put((path, content_type, content))

    def stop(self) -> None:
        """Stop the server, terminating it after 5 seconds if needed."""
        if self.started:
            self.q.put("stop")
            self.server.join(timeout=5)
            if self.server.is_alive():
                self.server.terminate()
                self.server.join(timeout=5)
            self.q.cancel_join_thread()
            self.q.close()
            self.started = False
