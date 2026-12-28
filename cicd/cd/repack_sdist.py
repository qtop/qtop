#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Rewrite a source archive without its builder's name and clock, so that a rebuild is byte-identical.

Usage: repack_sdist.py <archive.tar.gz> <seconds since 1970>. setuptools records who built an sdist, and dates
folders, generated files and the gzip header with the time of the build; SOURCE_DATE_EPOCH does not reach them.
"""

import gzip
import os
import sys
import tarfile


def repack(path: str, epoch: int) -> None:
    """Give every member of the archive the same owner and date, in name order; the contents stay as they are."""
    partial = path + ".partial"
    with tarfile.open(path) as source, open(partial, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=epoch) as packed, tarfile.open(fileobj=packed, mode="w", format=tarfile.PAX_FORMAT) as target:
            for member in sorted(source.getmembers(), key=lambda item: item.name):
                member.uid = member.gid = 0
                member.uname = member.gname = ""
                member.mtime = epoch
                member.mode = 0o755 if member.isdir() or member.mode & 0o100 else 0o644
                member.pax_headers = {}
                target.addfile(member, source.extractfile(member) if member.isfile() else None)
    os.replace(partial, path)


if __name__ == "__main__":
    repack(sys.argv[1], int(sys.argv[2]))
