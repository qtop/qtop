## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""setuptools build step that ships qtopconf.yaml, palettes.yaml, helpfile.txt and the JSON Schema inside the package."""

import os

from setuptools.command.build_py import build_py


class BuildPy(build_py):
    """Copy the source defaults into installed packages."""

    def run(self):
        """Build the package, then copy the default config, help file, JSON Schema and name table into it."""
        super().run()
        package_dir = os.path.join(self.build_lib, "qtop_py")
        self.mkpath(os.path.join(package_dir, "schema"))
        for filename in ("qtopconf.yaml", "palettes.yaml", "helpfile.txt", "schema/cluster-state.schema.json", "schema/names-opentelemetry.yaml"):
            self.copy_file(filename, os.path.join(package_dir, filename))
