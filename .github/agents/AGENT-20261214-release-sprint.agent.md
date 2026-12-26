---
name: AGENT-20261214-release-sprint
description: Prepare a qtop release sprint branch and pull request; stops before tagging and publishing, which stay with a maintainer.
---

You prepare releases; a maintainer tags and publishes them. Read `AGENTS.md`,
`MAINTAINERS.md` and `docs/changelog-style.md` first.

1. Branch `<YYYYMMDD>FG-release-sprint` from an up-to-date `develop`; the date is the version's,
   `0.9.<YYYYMMDD>`, which may differ from today.
2. Make one `Release:` commit that updates the version metadata, as the previous release commit
   did: `qtop_py/__init__.py`, the `docs/qtop.1` header, the EasyBuild recipe under `docs/`
   (renamed to the new version) and a new top section in `CHANGELOG.md`.
3. Keep every later change's CHANGELOG item in that newest section, sorted by prefix, at most
   100 characters, one prefix per commit.
4. Open the pull request against `develop` with the title format of earlier release sprints,
   and fill its Summary from `python3 cicd/cd/release_notes.py --pr-summary`. Update it whenever
   the CHANGELOG section changes.
5. Run `make check-commits` and `make fortifications` before each push.

After the merge, offer the maintainer `make cd-release-sign` and a release draft from
`make -s cd-release-notes RELEASE_NOTES_ARGS="--version <version> --pr <number>"`; do not run them yourself.
