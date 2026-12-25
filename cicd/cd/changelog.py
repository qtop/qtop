#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The closed list of change prefixes shared by commit subjects, CHANGELOG items and release notes.

Each prefix maps to one Conventional Commits type, so tools that expect that standard can read
qtop's history; qtop spells the prefixes out and capitalizes them. docs/changelog-style.md
explains each one. The list is closed: a new prefix needs a change here and in that page.
"""

import re

# (prefix, release-notes emoji, Conventional Commits type, when to use it), in CHANGELOG order:
# alphabetical, with Release last.
PREFIXES = (
    ("Bugfix", "\U0001f41b", "fix", "wrong behaviour is corrected"),
    ("CI", "\U0001f916", "ci", "CI workflows, pinned CI tools and their versions"),
    ("Deprecated", "\u26a0\ufe0f", "feat!", "something still works but warns and will be removed"),
    ("Docs", "\U0001f4dd", "docs", "documentation only"),
    ("Feature", "\u2728", "feat", "a new or extended user-visible behaviour"),
    ("Performance", "\u26a1", "perf", "the same behaviour, measurably faster or smaller"),
    ("Refactor", "\u267b\ufe0f", "refactor", "code structure or quality, no behaviour change"),
    ("Removed", "\U0001f525", "feat!", "a flag, option, backend or support is gone"),
    ("Security", "\U0001f512", "fix", "a vulnerability or hardening of a trust boundary"),
    ("Tests", "\U0001f9ea", "test", "tests, fixtures and traces only"),
    ("Tools", "\U0001f6e0\ufe0f", "build", "developer tools, Makefile, packaging and repository metadata"),
    ("Release", "\U0001f516", "chore", "release tooling, tags, notes and version metadata; always last"),
)
NAMES = tuple(name for name, _, _, _ in PREFIXES)
EMOJI = {name: emoji for name, emoji, _, _ in PREFIXES}
# Common spellings from other conventions, to name the right prefix in error messages.
ALIASES = {
    "fix": "Bugfix",
    "Fix": "Bugfix",
    "HOTFIX": "Bugfix",
    "feat": "Feature",
    "feature": "Feature",
    "Feature enhancement": "Feature",
    "docs": "Docs",
    "Documentation": "Docs",
    "ci": "CI",
    "refactor": "Refactor",
    "Cleanup": "Refactor",
    "Code quality": "Refactor",
    "Style": "Refactor",
    "perf": "Performance",
    "test": "Tests",
    "QA": "Tests",
    "build": "Tools",
    "chore": "Tools",
    "release": "Release",
    "Packaging": "Tools",
}
ITEM_LIMIT = 100
METADATA_ITEM = "Release: update version metadata"
_PREFIX_RE = re.compile(r"^([A-Za-z][A-Za-z ]{0,30}?)(?:\([^)]*\))?!?: ")


def prefix_of(text):
    """Return the prefix before ': ' in a subject or item (scope and ! dropped), or None."""
    match = _PREFIX_RE.match(text)
    return match.group(1) if match else None


def prefix_problem(text):
    """Return why text does not start with a known prefix, or None when it does."""
    prefix = prefix_of(text)
    if prefix in NAMES and text.startswith(prefix + ": "):
        return None
    hint = ALIASES.get(prefix or "")
    if prefix in NAMES:
        hint = prefix
    return "%r: start with one of %s%s" % (text[:60], ", ".join(NAMES), "; here %s:" % hint if hint else "")


def sections(text):
    """Return [(version, [item, ...]), ...] from CHANGELOG text, newest first."""
    found = []
    for block in text.split("\n## ")[1:]:
        heading, _, body = block.partition("\n")
        found.append((heading.strip(), [line[2:] for line in body.splitlines() if line.startswith("- ")]))
    return found


def section_problems(items):
    """Return the problems of the latest section's items: prefixes, length, order, Release last."""
    problems = [problem for problem in map(prefix_problem, items) if problem]
    problems += ["%d characters, keep items within %d: %s" % (len(item) + 2, ITEM_LIMIT, item[:40]) for item in items if len(item) + 2 > ITEM_LIMIT]
    if not items or not items[-1].startswith(METADATA_ITEM):
        problems.append("the %s ... item MUST stay last" % METADATA_ITEM)
    names = [prefix_of(item) or "" for item in items[:-1]]
    order = {name: index for index, name in enumerate(NAMES)}
    if names != sorted(names, key=lambda name: order.get(name, len(order))):
        problems.append("sort items by prefix (%s), stable within a prefix: %s" % (", ".join(NAMES), ", ".join(names)))
    return problems


def subject_problems(subjects):
    """Return the problems of commit subjects: each starts with a known prefix; reverts pass."""
    return [problem for problem in (prefix_problem(subject) for subject in subjects if not subject.startswith('Revert "')) if problem]
