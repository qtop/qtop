#!/bin/sh
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# make cd-release-finish: publish the draft of v<version> on RELEASE_REPO's develop (or of TAG) after asking, wait
# until PyPI serves it, then move main to it. Each step is skipped when already done, so it can be run again.
# Not a workflow: it needs the maintainer's own rights to main, and a person to confirm.
# cicd/cicd.mk sets REPO (<owner>/<repo>), RELEASE_REPO (its URL), PACKAGE (the importable package) and
# MIRROR (a Git URL whose main follows, or empty).
set -eu
export GH_PAGER=cat # long release notes must not hide the question below
run() { gh run list -R "$REPO" --workflow "$1" --branch "$TAG" -L 1 --json databaseId,status,conclusion --jq ".[] | $2"; }

if [ -z "${TAG:-}" ]; then
    git fetch -q --no-tags "$RELEASE_REPO" develop
    TAG="v$(git show "FETCH_HEAD:$PACKAGE/__init__.py" | sed -n 's/^__version__ = "\(.*\)"$/\1/p')"
fi
COMMIT="$(git ls-remote "$RELEASE_REPO" "refs/tags/$TAG^{}" | cut -f 1)"
[ -n "$COMMIT" ] || { echo "$TAG is not on $REPO; run make cd-release first"; exit 1; }
DRAFT="$(gh release view "$TAG" -R "$REPO" --json isDraft --jq .isDraft)"
if [ "$DRAFT" = true ]; then
    RESULT="$(run release-draft.yml 'if .status == "completed" then .conclusion else .status end')"
    case "$RESULT" in success | failure) ;; *) echo "the release run of $TAG is not finished (${RESULT:-not found}), nothing published"; exit 1 ;; esac
    gh release view "$TAG" -R "$REPO" --json name,body,assets --jq '.name, "", .body, "", "Files:", (.assets[] | "  \(.name) (\(.size) bytes)")'
    [ "$RESULT" = success ] || echo "WARNING: the release run FAILED; read it before you publish"
    printf 'Publish %s to PyPI? It cannot be undone. [y/N] ' "$TAG"
    read -r ANSWER || ANSWER=
    [ "$ANSWER" = y ] || { echo "nothing published"; exit 1; }
    gh release edit "$TAG" -R "$REPO" --draft=false --latest > /dev/null
fi
echo "waiting for the upload to PyPI and its test installation"
for _ in 1 2 3 4 5 6 7 8 9 10 11 12; do
    ID="$(run release.yml .databaseId)"
    [ -z "$ID" ] || break
    sleep "${POLL_SECONDS:-5}"
done
[ -n "$ID" ] || { echo "no publishing run started; main stays where it is"; exit 1; }
gh run watch "$ID" -R "$REPO" --interval 10 --exit-status > /dev/null || { echo "publishing failed, main stays where it is: gh run view $ID -R $REPO"; exit 1; }
git fetch -q --no-tags "$RELEASE_REPO" "refs/tags/$TAG"
git -c credential.helper= -c 'credential.helper=!gh auth git-credential' push "$RELEASE_REPO" "$COMMIT:refs/heads/main"
echo "$TAG is on PyPI and main is at $COMMIT"
[ -z "${MIRROR:-}" ] || git push "$MIRROR" "$COMMIT:refs/heads/main" ||
    echo "WARNING: the release is out, but $MIRROR did not take main; run this again to retry"
