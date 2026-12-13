## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Run qtop as ``python -m qtop_py``: the same as ``python -m qtop_py.qtop``, which keeps one copy of qtop.py."""

import runpy

if __name__ == "__main__":
    runpy.run_module("qtop_py.qtop", run_name="__main__", alter_sys=True)
