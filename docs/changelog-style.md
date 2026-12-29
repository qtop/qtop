# Commit subjects, CHANGELOG items and release notes

The key words "MUST", "MUST NOT", "SHOULD", "SHOULD NOT" and "MAY" in this page are
to be interpreted as described in [BCP 14](https://www.rfc-editor.org/info/bcp14)
([RFC 2119](https://www.rfc-editor.org/rfc/rfc2119),
[RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)) when, and only when, they
appear in all capitals, as shown here.

qtop uses one closed list of prefixes for commit subjects and `CHANGELOG.md` items.
The release notes are generated from the CHANGELOG, so the three agree. The list
lives in `cicd/cd/changelog.py`; this page explains it. A new prefix MUST be added
to both.

## The prefixes

| Prefix | Use it when | Conventional Commits | Release notes |
|---|---|---|---|
| `Bugfix` | wrong behaviour is corrected | `fix` | &#x1F41B; |
| `CI` | CI workflows, pinned CI tools and their versions change | `ci` | &#x1F916; |
| `Deprecated` | something still works but warns and will be removed | `feat!` | &#x26A0;&#xFE0F; |
| `Docs` | only documentation changes | `docs` | &#x1F4DD; |
| `Feature` | a user-visible behaviour is new or extended | `feat` | &#x2728; |
| `Performance` | the same behaviour is measurably faster or smaller | `perf` | &#x26A1; |
| `Refactor` | code structure or quality changes, behaviour does not | `refactor` | &#x267B;&#xFE0F; |
| `Removed` | a flag, option, backend or supported platform is gone | `feat!` | &#x1F525; |
| `Security` | a vulnerability is fixed or a trust boundary hardened | `fix` | &#x1F512; |
| `Tests` | only tests, fixtures or traces change | `test` | &#x1F9EA; |
| `Tools` | developer tools, Makefile, packaging or repository metadata change | `build` | &#x1F6E0;&#xFE0F; |
| `Release` | the release itself changes: version metadata, tags, release notes, release tooling (`prepare_release.py`, `release_audit.py`, `release_notes.py`) and the release workflow | `chore` | &#x1F516; |

Prefixes MUST be spelled exactly: `Bugfix`, not `Fix`, `fix` or `Bugfixes`; `Docs`,
not `Documentation`; `Refactor`, not `Cleanup` or `Code quality`; `Tests`, not
`QA`. Each prefix maps to one Conventional Commits type, so tools that read that
standard can still classify qtop's history.

When a change fits two prefixes, the one a user cares about most SHOULD win:
`Security` over `Bugfix`, `Feature` over `Docs` for the documentation of a new
flag, `Bugfix` over `Tests` for a fix that comes with its test, `Release` over
`Tools` or `CI` for anything that exists only to cut, tag or publish a release.

## Commit subjects

    Prefix: what changed, in the present tense

- A subject MUST start with one prefix from the list, a colon and a space. A scope
  MAY follow the prefix (`Feature(hwmap): ...`) but is rarely needed.
- Commits MUST be signed off with `git commit -s` (DCO); see `CONTRIBUTING.md`. They
  MUST NOT carry AI `Co-Authored-By:` trailers: AI help is disclosed in the pull request.
- `Revert "..."` subjects made by `git revert` MAY stay as they are.
- A commit carries one prefix. Work of a second prefix SHOULD get a commit of its own
  only when it is more than 20% of the changed lines; a smaller part goes in under the
  main prefix, while its CHANGELOG items keep their own prefixes. Each commit MUST pass
  on its own: `make check-commits` checks every commit of the branch, not only the tip.

## CHANGELOG items

- Items MUST go under the latest version heading, such as `## 0.9.20261226`. There MUST NOT be an
  `Unreleased` section: each release sprint has its own dated version.
- An item MUST be one line of at most 100 characters, starting with `- Prefix: `.
  A long item SHOULD be shortened, and MUST NOT be wrapped.
- Items MUST be sorted by prefix in the order of the table above, keeping their
  order within a prefix. `Release` items come last, and
  ``Release: update version metadata to `<version>` `` MUST be the last of them.
- Identifiers MUST be in backticks: options, keys, `make` targets, files and folders, versions, commits,
  branches, and the names of software (`qtop`, `Slurm`, `pytest 9.1`), so that all items look alike. Services,
  operating systems, languages and standards stay plain: GitHub, PyPI, Ubuntu 22.04, Python 3.6, SLSA.
- An item SHOULD say what a user or contributor notices, not how the code changed.
- Older sections MUST NOT be rewritten to fit these rules, except to add backticks. The sections since
  `0.9.20261201` have them, so some of their items are longer than 100 characters.

## Release notes

`make cd-release-notes` prints the GitHub release notes of the latest version: each
CHANGELOG item with its emoji, how to verify a download, the pull requests and the
link to compare with the previous version. On a release tag, `release-draft.yml`
writes the draft with it, themed after the title of the merged pull request; edit the
draft freely, as a rerun keeps it. By hand, it also prints a `gh release create --draft` command.

```console
make cd-release-notes RELEASE_NOTES_ARGS='--pr 632 --theme "Query filters & Slurm link domains"'
```

`--pr` reads the pull request title and author with `gh`, dropping the date and
tags at the start of the title. `--version` picks an older version.

## Release sprints

- A release sprint's branch MUST be named after the version it releases, not the day it
  was created: version `0.9.20261203` is branch `20261203<initials>-release-sprint`. Other
  branches use their creation date.
- Its pull request title starts with that date and any proof-of-humanity tags of
  `CONTRIBUTING.md`, then `release sprint:` and the theme, for example
  `20261203 (ORCID) (human) release sprint: polling policy`; `--pr` drops the date and tags.
- A pull request's Summary bullets MUST be the CHANGELOG items of the newest version,
  verbatim and in order, and MUST be updated after each push that changes them:
  `make cd-release-notes RELEASE_NOTES_ARGS=--pr-summary` prints them to paste.

## Checks

- `make fortifications` (`tools/repo_sanity.py --base-ref`) fails when a commit on
  the branch has no known prefix. It names the right prefix for common spellings
  such as `fix:` or `feat:`.
- `tests/test_prepare_release.py` fails when an item of the latest CHANGELOG
  section has an unknown prefix, is longer than 100 characters, is out of order
  or when the version metadata item is not last.

Commits already merged are not checked again, so no history is rewritten.
