##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
##
## SPDX-License-Identifier: MIT
##
"""The optional web view: serves index.html, the exported api.json and its JSON Schema, schema.json."""

import os
import re
from multiprocessing import Process, Queue
from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:
    import multiprocessing.queues


def host_allowed(name: str, bound: str) -> bool:
    """Whether to answer a request for this Host: on loopback, only for localhost or an IP address.

    A web site can point its own name at 127.0.0.1 and read this server through a browser (DNS
    rebinding), but it cannot take localhost or an IP address as its name.
    """
    loopback = bound == "localhost" or bound.startswith("127.")
    return not loopback or bool(re.fullmatch(r"(localhost|[0-9.]+|\[[0-9a-f:.]+\])?(:[0-9]+)?", name, re.I))


def accept_host(request: Any, bound: str) -> bool:
    """Return whether the request's Host is allowed; if not, answer 403."""
    allowed = host_allowed(request.headers.get("Host", "").strip(), bound)
    if not allowed:
        request.send_error(403, "Unknown Host; use localhost or the IP address")
    return allowed


def send_json(request: Any, filename: str) -> None:
    """Answer with a JSON file and a link to the schema that describes api.json."""
    with open(filename, "rb") as f:
        read_data = f.read()
    request.send_response(200)
    request.send_header("Content-Type", "application/json")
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
        self.started = False
        self.filename: Optional[str] = None

    def start(self) -> None:
        """Start the server process."""
        self.q: "multiprocessing.queues.Queue[Any]" = Queue()
        self.server = Process(target=self._http_server, args=(self.web_dir, self.port, self.q, self.host, self.schema))
        self.server.start()
        self.started = True

    @staticmethod
    def _http_server(web_dir: str, port: int, q: "multiprocessing.queues.Queue[Any]", host: str, schema: str) -> None:
        # Imported only in the server process: http.server alone is ~19 ms on every plain run.
        from http.server import SimpleHTTPRequestHandler
        from socketserver import ThreadingTCPServer
        from threading import Thread
        from types import SimpleNamespace

        os.chdir(web_dir)

        shared = SimpleNamespace(files={"/schema.json": schema})

        class MyHandler(SimpleHTTPRequestHandler):
            """Serve only the page, api.json and schema.json (PySCG-0055); never other files under web_dir."""

            PAGES = ("/", "/index.html")
            timeout = 10  # seconds a silent client may hold a thread

            def parse_request(self) -> bool:
                """Read the request line and headers; refuse a foreign Host."""
                return SimpleHTTPRequestHandler.parse_request(self) and accept_host(self, host)

            def log_message(self, *args: Any, **kwargs: Any) -> None:
                """Quiet!"""

            def do_HEAD(self) -> None:
                if self.path in self.PAGES:
                    self.path = "/index.html"
                    SimpleHTTPRequestHandler.do_HEAD(self)
                else:
                    self.send_error(404)

            def do_GET(self) -> None:
                if shared.files.get(self.path):
                    send_json(self, shared.files[self.path])
                elif self.path in self.PAGES:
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

        # "setfilename PATH" sets the file that api.json serves; "stop" ends the server.
        for command in iter(q.get, "stop"):
            if command.startswith("setfilename "):
                shared.files["/api.json"] = command.partition(" ")[2]
        httpd.shutdown()
        httpd.server_close()
        thread.join()

    def set_filename(self, filename: str) -> None:
        """Point the server at a newly exported JSON file."""
        if self.started:
            self.q.put("setfilename " + filename)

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
