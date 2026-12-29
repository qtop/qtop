#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Write a static site that answers like the web view of qtop -b demo72, with its OpenAPI page to try the requests.

Every answer is a file, so any file server will do, such as GitLab Pages. The nodes/ and jobs/ lookups exist only
here: qtop's own web view serves the whole state. The page loads Swagger UI from a CDN; the browser refuses it
unless it has the hashes below. To try it, from the top of a source checkout:

    python3 contrib/demo-api/demo_api.py
    python3 -m http.server --bind 127.0.0.1 -d artifacts/demo-api   # then open http://127.0.0.1:8000/
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BACKEND = "demo72"
SWAGGER_UI = "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.36.0/"
CSS_HASH = "sha256-frn1oSXkvJs/C3GGm2bRo9fFAfly9T1E75HCrmxb2l4="
JS_HASH = "sha256-sWTFoiU15A2uCMACcWdKZ+Q37BlQmMVfzt+P+sesPIg="
ABOUT = (
    "A simulated GB200 NVL72 rack, as `qtop -b demo72` shows it: made-up jobs and users, no live cluster. "
    "`/nodes` and `/jobs` are lookups of this demo only; a running `qtop -B -e` serves the other paths."
)
PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>qtop demo API</title>
<link rel="stylesheet" href="%(cdn)sswagger-ui.css" integrity="%(css)s" crossorigin="anonymous">
</head>
<body>
<div id="api"></div>
<script src="%(cdn)sswagger-ui-bundle.js" integrity="%(js)s" crossorigin="anonymous"></script>
<script>SwaggerUIBundle({url: "openapi.json", dom_id: "#api", tryItOutEnabled: true});</script>
</body>
</html>
""" % {"cdn": SWAGGER_UI, "css": CSS_HASH, "js": JS_HASH}


def qtop(*options):
    """Return what this checkout's qtop prints with these options."""
    with tempfile.TemporaryDirectory(prefix="qtop-demo-api-") as home:
        command = [sys.executable, str(ROOT / "qtop"), *options, "-o", "savepath=" + home]
        return subprocess.run(command, env=dict(os.environ, HOME=home), stdout=subprocess.PIPE, universal_newlines=True, check=True).stdout


def lookup(kind, field, values, schema):
    """Return the OpenAPI entry of a lookup by one of these values; Swagger UI sends none without a default."""
    parameter = {"name": field, "in": "path", "required": True, "schema": {"type": "string", "enum": values, "default": values[0]}}
    answer = {"description": kind, "content": {"application/json": {"schema": schema}}}
    return {"get": {"tags": ["lookups of this demo"], "summary": kind, "parameters": [parameter], "responses": {"200": answer}}}


def site():
    """Return the text of every file of the site by its path."""
    sys.path.insert(0, str(ROOT))
    from qtop_py import checks, metrics, web

    state, backend = json.loads(qtop("-b", BACKEND, "--json")), metrics.find_backend(BACKEND)
    nodes = {node["domainname"]: node for node in state["nodes"]}
    jobs = {job["id"]: job for job in state["jobs"]}
    states = {letter: [job for job in state["jobs"] if job["state"] == letter] for letter in sorted({job["state"] for job in state["jobs"]})}
    node, job = {"$ref": "/schema.json#/$defs/node"}, {"$ref": "/schema.json#/$defs/job"}
    api = web.openapi(public=False)
    api["info"].update(title="qtop demo API", description=ABOUT)
    api["servers"] = [{"url": "."}]
    for path in api["paths"].values():
        path["get"]["tags"] = ["as qtop serves them"]
    api["paths"].update(
        {
            "/nodes/{name}.json": lookup("One node", "name", list(nodes), node),
            "/jobs/{id}.json": lookup("One job", "id", list(jobs), job),
            "/jobs/state/{state}.json": lookup("The jobs in one state", "state", list(states), {"type": "array", "items": job}),
        }
    )
    answers = {"api.json": state, "summary.json": checks.summary(state, backend)}
    answers.update({"nodes/%s.json" % name: found for name, found in nodes.items()})
    answers.update({"jobs/%s.json" % name: found for name, found in jobs.items()})
    answers.update({"jobs/state/%s.json" % name: found for name, found in states.items()})
    files = {path: json.dumps(answer, indent=1) for path, answer in answers.items()}
    # Relative references, so that the site works below any address.
    files["openapi.json"] = json.dumps(api, indent=1).replace('"$ref": "/', '"$ref": "')
    files.update({"index.html": PAGE, "schema.json": qtop("--schema"), "metrics": metrics.render(state, backend, users=True)})
    return files


def main(argv=None):
    """Write the site into --output-dir and print how many files it has."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts" / "demo-api", help="where the site is written (default: %(default)s)")
    OUTPUT_DIR = parser.parse_args(argv).output_dir
    files = site()
    for path, text in files.items():
        (OUTPUT_DIR / path).parent.mkdir(parents=True, exist_ok=True)
        (OUTPUT_DIR / path).write_text(text, encoding="utf-8")
    print("%d files in %s" % (len(files), OUTPUT_DIR))


if __name__ == "__main__":
    main()
