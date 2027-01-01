## Copyright (c) 2027 qtop contributors
## SPDX-License-Identifier: MIT
import doctest


def test_the_examples_hold():
    assert doctest.testfile("examples.txt", encoding="utf-8").failed == 0
