##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2026 qtop contributors
##
## SPDX-License-Identifier: MIT
##

from tools.benchmark_sample_gate import markdown_report, median


def test_median_handles_odd_and_even_run_counts():
    assert median([5.0, 1.0, 3.0]) == 3.0
    assert median([4.0, 1.0, 3.0, 2.0]) == 2.5


def test_markdown_report_compares_each_runtime_to_cpython():
    results = {
        "CPython": [4.0, 6.0],
        "CPython -O": [3.0, 5.0],
        "PyPy": [8.0, 12.0],
    }
    versions = {"CPython": "Python 3.12", "CPython -O": "Python 3.12", "PyPy": "Python 3.12"}

    report = markdown_report(results, versions, 31, "abc123")

    assert "Revision: `abc123`" in report
    assert "Sample cases: 31" in report
    assert "| CPython (Python 3.12) | 5.000 s | 4.000-6.000 s | 1.00x |" in report
    assert "| CPython -O (Python 3.12) | 4.000 s | 3.000-5.000 s | 0.80x |" in report
    assert "| PyPy (Python 3.12) | 10.000 s | 8.000-12.000 s | 2.00x |" in report
