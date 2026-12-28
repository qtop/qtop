#!/usr/bin/env bash
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
# Upload the given files to this project's GitLab package registry, as one generic package.
# The version is the sdist's; anywhere but the default branch the commit is added, so that
# a trial can never pass for a release. The job's own token suffices: no secret is stored.
set -euo pipefail

sdists=(dist/*.tar.gz)
[ "${#sdists[@]}" -eq 1 ] && [ -f "${sdists[0]}" ] || { echo "expected one sdist in dist/" >&2; exit 1; }
version="$(basename "${sdists[0]}" .tar.gz)"
version="${version##*-}"
[ "$CI_COMMIT_BRANCH" = "$CI_DEFAULT_BRANCH" ] || version="${version}-${CI_COMMIT_SHORT_SHA}"
url="$CI_API_V4_URL/projects/$CI_PROJECT_ID/packages/generic/$CI_PROJECT_NAME/$version"
for file in "$@"; do
  # The header comes from a file descriptor, so the token shows in no process list.
  curl --fail --silent --show-error --retry 3 --header @<(printf 'JOB-TOKEN: %s' "$CI_JOB_TOKEN") --upload-file "$file" "$url/$(basename "$file")"
  echo " $file -> $url/$(basename "$file")"
done
