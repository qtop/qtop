#!/bin/sh
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# make cd-release-sign: sign v<version> on the tip of RELEASE_REPO's develop, or on COMMIT there. Pushes nothing.
# cicd/cicd.mk sets RELEASE_REPO, PACKAGE (the importable package) and DIST (its name on PyPI).
set -eu
git fetch -q --no-tags "$RELEASE_REPO" develop
COMMIT="$(git rev-parse "${COMMIT:-FETCH_HEAD}^{commit}")"
git merge-base --is-ancestor "$COMMIT" FETCH_HEAD || { echo "$COMMIT is not in develop, nothing signed"; exit 1; }
VERSION="$(git show "$COMMIT:$PACKAGE/__init__.py" | sed -n 's/^__version__ = "\(.*\)"$/\1/p')"
[ -n "$VERSION" ] || { echo "$COMMIT has no package version, nothing signed"; exit 1; }
! git show-ref --verify --quiet "refs/tags/v$VERSION" || { echo "v$VERSION is already tagged, nothing signed"; exit 1; }
echo "v$VERSION on $(git log -1 --format='%h %s' "$COMMIT")"
[ -z "${CHECK:-}" ] || exit 0
GPG_TTY="$(tty || true)" git tag -s "v$VERSION" -m "$DIST $VERSION" "$COMMIT"
git tag -v "v$VERSION"
echo "signed; publish it with: git push <remote of $RELEASE_REPO> v$VERSION"
