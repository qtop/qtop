## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Fallback metadata for Python 3.6-3.8 build backends without PEP 621."""

import os
import sys

from setuptools import find_packages, setup

if sys.version_info < (3, 9):
    # PEP 517 runners need not put the source directory on sys.path.
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from qtop_py import __version__
    from tools.build_py import BuildPy

    with open("README.md", encoding="utf-8") as readme:
        long_description = readme.read()
    setup(
        name="qtop",
        version=__version__,
        description="See your whole cluster in one terminal: Slurm, PBS, SGE, OAR and more",
        long_description=long_description,
        long_description_content_type="text/markdown",
        license="MIT",
        author="Sotiris Fragkiskos, Fotis Georgatos, Evangelos Papadopoulos, Nicola Trozzi",
        keywords="HPC monitoring PBS scheduler SGE Slurm",
        python_requires=">=3.6",
        packages=find_packages(include=["qtop_py", "qtop_py.*"]),
        include_package_data=True,
        exclude_package_data={"qtop_py": ["contrib/*"]},  # as in pyproject.toml
        data_files=[("share/man/man1", ["docs/qtop.1"])],
        cmdclass={"build_py": BuildPy},
        entry_points={"console_scripts": ["qtop = qtop_py.qtop:cli_main"]},
        project_urls={
            "Homepage": "https://github.com/qtop/qtop",
            "Changelog": "https://github.com/qtop/qtop/blob/main/CHANGELOG.md",
            "Documentation": "https://github.com/qtop/qtop/blob/main/docs/documentation.md",
            "Issues": "https://github.com/qtop/qtop/issues",
            "Security": "https://github.com/qtop/qtop/security/policy",
            "Source": "https://github.com/qtop/qtop",
        },
        classifiers=[
            "Environment :: Console",
            "Intended Audience :: Science/Research",
            "Intended Audience :: System Administrators",
            "Operating System :: POSIX :: Linux",
            "Programming Language :: Python :: 3",
            "Programming Language :: Python :: 3 :: Only",
            "Programming Language :: Python :: 3.6",
            "Programming Language :: Python :: 3.7",
            "Programming Language :: Python :: 3.8",
            "Programming Language :: Python :: 3.9",
            "Programming Language :: Python :: 3.10",
            "Programming Language :: Python :: 3.11",
            "Programming Language :: Python :: 3.12",
            "Programming Language :: Python :: 3.13",
            "Programming Language :: Python :: 3.14",
            "Programming Language :: Python :: 3.15",
            "Programming Language :: Python :: Implementation :: CPython",
            "Topic :: System :: Clustering",
            "Topic :: System :: Distributed Computing",
            "Topic :: System :: Monitoring",
            "Typing :: Typed",
        ],
    )
else:
    # Modern backends continue to take their metadata from pyproject.toml.
    setup()
