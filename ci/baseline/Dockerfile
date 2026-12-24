## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
##
## BASELINE: AlmaLinux 8 with the Python 3.6 lane's packages preinstalled, so CI
## jobs run no dnf. Built and published by .github/workflows/baseline-image.yml;
## Dependabot bumps the digest below; each build upgrades it to AlmaLinux 8's latest errata.
FROM almalinux:10@sha256:ccf217024b3d5e268cc208d1edb384a1edee6359370cf6ea1ecbc42254e57375

# Primary repo.almalinux.org instead of the mirror list, no Extras, and dnf drops a source slower than 50 kB/s after 10 s.
RUN sed -i -e 's|^mirrorlist=|#mirrorlist=|' -e 's|^# *baseurl=|baseurl=|' /etc/yum.repos.d/almalinux*.repo \
 && dnf -y --disablerepo='extras*' --setopt=minrate=50k --setopt=timeout=10 --setopt=install_weak_deps=False --nodocs upgrade \
 && dnf -y --disablerepo='extras*' --setopt=minrate=50k --setopt=timeout=10 --setopt=install_weak_deps=False --nodocs install make findutils python36 \
 && dnf clean all \
 && rm -rf /var/cache/dnf \
 && python3.6 --version

# Run as an unprivileged user. uid 1001 matches the GitHub Actions runner, so a
# container job can still check out into and write its mounted workspace.
RUN useradd --uid 1001 --user-group --create-home --shell /bin/bash qtop
USER 1001:1001
