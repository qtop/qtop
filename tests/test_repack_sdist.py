## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The source archive must not depend on who builds it, or when (cicd/cd/repack_sdist.py)."""

import io
import tarfile

from cicd.cd.repack_sdist import repack

EPOCH = 1700000000


def archive(path, owner, clock, umask):
    """Write a small sdist as the given user would have built it at the given time."""
    with tarfile.open(str(path), "w:gz") as built:
        for name, kind, mode, text in (("p", tarfile.DIRTYPE, 0o777, b""), ("p/run", tarfile.REGTYPE, 0o777, b"#!x\n"), ("p/a.txt", tarfile.REGTYPE, 0o666, b"text\n")):
            member = tarfile.TarInfo(name)
            member.type, member.mode, member.size, member.mtime, member.uname = kind, mode & ~umask, len(text), clock, owner
            built.addfile(member, io.BytesIO(text))


def test_builds_by_two_users_at_two_times_become_the_same_file(tmp_path):
    first, second = tmp_path / "first.tar.gz", tmp_path / "second.tar.gz"
    archive(first, "alice", 1.5, 0o022)
    archive(second, "root", 99.25, 0o002)
    assert first.read_bytes() != second.read_bytes()
    for path in (first, second):
        repack(str(path), EPOCH)
    assert first.read_bytes() == second.read_bytes()
    with tarfile.open(str(first)) as packed:
        assert [(m.name, m.mode, m.mtime, m.uname) for m in packed] == [("p", 0o755, EPOCH, ""), ("p/a.txt", 0o644, EPOCH, ""), ("p/run", 0o755, EPOCH, "")]
        assert packed.extractfile("p/run").read() == b"#!x\n"
    assert sorted(path.name for path in tmp_path.iterdir()) == ["first.tar.gz", "second.tar.gz"]
