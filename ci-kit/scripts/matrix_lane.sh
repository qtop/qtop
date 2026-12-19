#!/usr/bin/env bash
##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2026 Vadik Malik
##
## SPDX-License-Identifier: MIT
##
# Shared nightly-matrix lane runner, used identically by GitHub Actions
# (.github/workflows/nightly-core.yml, nightly-wide.yml and the PR lane in
# build.yml) and GitLab CI (ci/nightly-matrix.gitlab-ci.yml, ci/test.gitlab-ci.yml)
# so the 34 distro x python lanes stay DRY across forges (#488). The lane purpose is interpreter/runtime
# compatibility -- diff-health checks stay in the merge-request pipelines,
# which is why lanes call git-free Makefile targets only:
#
#   ci          -> make nightly-ci   (pinned CI deps, pytest, sample gates)
#   compat-py36 -> make compat-py36  (dependency-light stdlib-only gate)
#
# Usage: matrix_lane.sh FAMILY PKGS PYBIN TARGET
#   FAMILY  pythonimg|pypyimg|debian|rhel|fedora|suse|arch|amazon
#   PKGS    comma-separated distro packages to install, or "-" for none
#   PYBIN   interpreter to hand to make as PYTHON=...
#   TARGET  ci|compat-py36
#
# A project picks the make targets each TARGET runs (defaults: qtop's contract):
#   LANE_CI_TARGETS="ci-deps nightly-ci"   LANE_LEGACY_TARGETS="compat-py36"

set -euo pipefail

FAMILY="${1:?FAMILY required}"
PKGS="${2:?PKGS required (use - for none)}"
PYBIN="${3:?PYBIN required}"
TARGET="${4:?TARGET required (ci|compat-py36)}"

log() { printf '\n=== %s ===\n' "$*"; }
# shellcheck source=ci-kit/scripts/retry.sh
source "$(dirname "${BASH_SOURCE[0]}")/retry.sh"

PKG_LIST=""
if [[ "${PKGS}" != "-" ]]; then
    PKG_LIST="$(printf '%s' "${PKGS}" | tr ',' ' ')"
fi

fix_eol_apt_sources() {
    # Debian buster and Ubuntu focal live on archive mirrors after EOL; keep
    # those lanes runnable so the matrix can still exercise old interpreters.
    if grep -qs 'buster' /etc/os-release && [[ -f /etc/apt/sources.list ]]; then
        sed -i \
            -e 's|deb.debian.org/debian-security|archive.debian.org/debian-security|g' \
            -e 's|security.debian.org/debian-security|archive.debian.org/debian-security|g' \
            -e 's|deb.debian.org/debian|archive.debian.org/debian|g' \
            -e '/buster-updates/d' /etc/apt/sources.list || true
        APT_OPTS="-o Acquire::Check-Valid-Until=false"
    fi
    if grep -qs 'focal' /etc/os-release && ! apt-get update >/dev/null 2>&1; then
        sed -i \
            -e 's|archive.ubuntu.com/ubuntu|old-releases.ubuntu.com/ubuntu|g' \
            -e 's|security.ubuntu.com/ubuntu|old-releases.ubuntu.com/ubuntu|g' \
            /etc/apt/sources.list || true
    fi
}

apt_install() {
    # Mirrors can rotate a package between update and install (notably old
    # Debian/PyPy images). Refresh and retry once after clearing stale lists.
    if ! apt-get update ${APT_OPTS} || ! DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends make ca-certificates ${PKG_LIST}; then
        rm -rf /var/lib/apt/lists/*
        apt-get update ${APT_OPTS}
        DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends make ca-certificates ${PKG_LIST}
    fi
}

APT_OPTS=""
log "lane setup: family=${FAMILY} pkgs=${PKGS} python=${PYBIN} target=${TARGET}"
case "${FAMILY}" in
    pythonimg|pypyimg|debian)
        fix_eol_apt_sources
        apt_install
        ;;
    rhel|fedora|amazon)
        # No "which" package needed: qtop autodetection now uses stdlib
        # shutil.which() (qtop_py/qtop.py), so the external binary the first
        # live run tripped over on minimal images is no longer a dependency.
        dnf -y install make findutils ${PKG_LIST}
        ;;
    suse)
        # openSUSE mirrors intermittently skip a repo, so zypper exits with an
        # informational code (4 on refresh, 106 = repo-skipped on install) even
        # though the packages install fine. Tolerate zypper's informational
        # range (100-107) and let the interpreter check below be the real gate;
        # a genuine "package not found" (104) still surfaces there / at build.
        zypper --non-interactive refresh || true
        if zypper --non-interactive install make ${PKG_LIST}; then
            :
        else
            rc=$?
            [[ "$rc" -ge 100 ]] && [[ "$rc" -le 107 ]] || exit "$rc"
            echo "note: zypper returned informational code $rc (repo skipped); continuing"
        fi
        ;;
    arch)
        pacman -Syu --noconfirm make ${PKG_LIST}
        ;;
    *)
        echo "unknown family: ${FAMILY}" >&2
        exit 2
        ;;
esac

log "interpreter"
command -v "${PYBIN}"
"${PYBIN}" --version

case "${TARGET}" in
    ci)
        # Official python/pypy images ship a writable pip; distro interpreters
        # get an isolated venv so externally-managed-environment policies
        # (PEP 668: Debian, Fedora, Arch) and root site-packages stay untouched.
        if [[ "${FAMILY}" = "pythonimg" ]] || [[ "${FAMILY}" = "pypyimg" ]]; then
            LANE_PY="${PYBIN}"
        else
            log "creating lane venv"
            "${PYBIN}" -m venv /tmp/lane-venv
            LANE_PY=/tmp/lane-venv/bin/python
        fi
        # pytest before 9.0.3 used a predictable shared /tmp parent on Unix; every
        # lane now has the patched pytest, and keeps a random mode-0700 parent as
        # defence in depth.
        log "creating private pytest temp root"
        PYTEST_PRIVATE_ROOT="$(mktemp -d)"
        chmod 700 "${PYTEST_PRIVATE_ROOT}"
        export PYTEST_ADDOPTS="${PYTEST_ADDOPTS:+${PYTEST_ADDOPTS} }--basetemp=${PYTEST_PRIVATE_ROOT}/basetemp"
        for target in ${LANE_CI_TARGETS:-ci-deps nightly-ci}; do
            log "make ${target}"
            retry make "${target}" PYTHON="${LANE_PY}"
        done
        ;;
    compat-py36)
        for target in ${LANE_LEGACY_TARGETS:-compat-py36}; do
            log "make ${target}"
            retry make "${target}" PYTHON="${PYBIN}"
        done
        ;;
    *)
        echo "unknown target: ${TARGET}" >&2
        exit 2
        ;;
esac

log "lane done: ${FAMILY} ${PYBIN} ${TARGET}"
