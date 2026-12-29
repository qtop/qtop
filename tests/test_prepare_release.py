## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import os
import re
import shutil
import subprocess
import sys

import pytest

from cicd.cd import prepare_release
from cicd.cd.changelog import section_problems, sections
from cicd.cd.prepare_release import ISO_DATE, ROOT, is_dated, iso_date, release_plan, version_key
from qtop_py import __version__

FILES = re.search(r"^CICD_VERSION_FILES = (.*)$", (ROOT / "Makefile").read_text(encoding="utf-8"), re.M).group(1).split()
NEXT = "%s.20990101" % __version__.rsplit(".", 1)[0]  # later than any release, on the same line


@pytest.mark.checkout
def test_release_preview_preserves_history_and_does_not_write():
    before = (ROOT / "CHANGELOG.md").read_text()
    edits = release_plan(ROOT, NEXT, FILES)
    assert (ROOT / "CHANGELOG.md").read_text() == before
    assert edits["CHANGELOG.md"].split("## " + __version__, 1)[1] == before.split("## " + __version__, 1)[1]
    assert '"2099-01-01" "qtop %s"' % NEXT in edits["docs/qtop.1"]
    assert edits["docs/qtop-%s-GCCcore-14.3.0.eb" % __version__] is None
    assert not re.search(r"^## Unreleased$", edits["CHANGELOG.md"], re.M)  # notes go under the release heading
    assert edits["CHANGELOG.md"].split("\n## ", 2)[1].startswith(NEXT + "\n")


@pytest.mark.checkout
def test_a_post_release_keeps_the_date_of_the_release_it_repeats():
    edits = release_plan(ROOT, NEXT + ".post1", FILES)
    assert '"2099-01-01" "qtop %s.post1"' % NEXT in edits["docs/qtop.1"]
    assert "docs/qtop-%s.post1-GCCcore-14.3.0.eb" % NEXT in edits


@pytest.mark.checkout
def test_release_metadata_agrees_with_package_version():
    assert re.search(r"^## (.+)$", (ROOT / "CHANGELOG.md").read_text(), re.M).group(1) == __version__
    date = re.search(r'^\.TH QTOP 1 "(%s)" "qtop %s"' % (ISO_DATE, re.escape(__version__)), (ROOT / "docs/qtop.1").read_text(), re.M).group(1)
    assert not is_dated(__version__) or date == iso_date(__version__)
    recipes = sorted(path.name for path in (ROOT / "docs").glob("qtop-*-GCCcore-*.eb"))
    assert recipes == ["qtop-%s-GCCcore-14.3.0.eb" % __version__]
    assert "version = '%s'" % __version__ in (ROOT / "docs" / recipes[0]).read_text()


@pytest.mark.parametrize(
    "version", ("0.9.20260230", "99.0.20990230", NEXT + ".post0", NEXT + "bis", "99.0", "99.0.01", "99.0.209901011", "99.0.0rc1", "0.8.999", __version__, "bad")
)
def test_invalid_or_nonadvancing_releases_are_rejected(version):
    with pytest.raises(ValueError):
        release_plan(ROOT, version, FILES)


def test_a_numbered_release_follows_a_dated_one_and_keeps_what_the_text_says_about_older_ones(tmp_path):
    (tmp_path / "package.py").write_text('__version__ = "1.0.9"\n')
    (tmp_path / "page.1").write_text('"2027-01-02" "tool 1.0.9"\nsince 1.0.9, 2027-01-02, for "11.0.9"\n')
    (tmp_path / "CHANGELOG.md").write_text("# Log\n\n## 1.0.9\n\n- Docs: a\n")
    edits = release_plan(tmp_path, "1.0.10", ["package.py", "page.1"])  # as text, 1.0.10 comes before 1.0.9
    assert edits["package.py"] == '__version__ = "1.0.10"\n'
    assert edits["page.1"] == '"%s" "tool 1.0.10"\nsince 1.0.9, 2027-01-02, for "11.0.9"\n' % iso_date("1.0.10")
    assert version_key("0.9.20261226") < version_key("1.0.9") < version_key("1.0.10") < version_key("1.0.10.post1")


@pytest.mark.parametrize("last, version", (("0.9.20260101", "0.9.20270203"), ("1.0.0", None)))
def test_the_branch_gives_the_next_date_but_never_a_number(tmp_path, monkeypatch, capsys, last, version):
    (tmp_path / "package.py").write_text('__version__ = "%s"\n' % last)
    planned = []
    monkeypatch.setattr(prepare_release, "ROOT", tmp_path)
    monkeypatch.setattr(prepare_release, "release_plan", lambda root, new, files: planned.append(new) or {})
    monkeypatch.setattr(prepare_release.subprocess, "check_output", lambda command, **kwargs: "20270203FG-release-sprint\n" if "branch" in command else "")
    monkeypatch.setattr(prepare_release.subprocess, "call", lambda *args, **kwargs: 1)
    monkeypatch.setattr("sys.argv", ["prepare-release", "package.py"])
    if version:
        prepare_release.main()
        assert planned == [version]
    else:
        with pytest.raises(SystemExit):
            prepare_release.main()
        assert "pass --version" in capsys.readouterr().err


@pytest.mark.parametrize("write", (False, True))
def test_release_cli_writes_only_when_requested(tmp_path, monkeypatch, capsys, write):
    monkeypatch.setattr(prepare_release, "ROOT", tmp_path)
    monkeypatch.setattr(prepare_release, "release_plan", lambda *args: {"version.txt": "new"})
    monkeypatch.setattr(prepare_release.subprocess, "check_output", lambda *args, **kwargs: "")
    monkeypatch.setattr(prepare_release.subprocess, "call", lambda *args, **kwargs: 1)
    monkeypatch.setattr("sys.argv", ["prepare-release", "--version", "0.9.20990101", "version.txt"] + (["--write"] if write else []))
    prepare_release.main()
    assert (tmp_path / "version.txt").exists() is write
    assert ("make cd-release" in capsys.readouterr().err) is write


def test_release_sign_takes_the_version_from_develop_and_refuses_a_second_tag(tmp_path):
    if shutil.which("make") is None or shutil.which("git") is None:
        pytest.skip("make or git is not installed")
    repo = str(tmp_path)

    def git(*args):
        subprocess.run(("git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.org") + args, check=True)

    def check():
        env = dict(os.environ, RELEASE_REPO=repo, GIT_DIR=str(tmp_path / ".git"))
        command = ["make", "-s", "--no-print-directory", "cd-release-sign", "CHECK=1"]
        done = subprocess.run(command, cwd=str(ROOT), env=env, stdout=subprocess.PIPE, universal_newlines=True)
        return done.returncode, done.stdout

    (tmp_path / "qtop_py").mkdir()
    (tmp_path / "qtop_py/__init__.py").write_text('__version__ = "0.9.20990101"\n')
    git("init", "-q")
    git("checkout", "-q", "-b", "develop")
    git("add", ".")
    git("commit", "-q", "-m", "release")
    code, output = check()
    assert code == 0 and output.startswith("v0.9.20990101 on ") and output.endswith(" release\n")
    git("tag", "v0.9.20990101")
    code, output = check()
    assert code and "already tagged, nothing signed" in output


@pytest.mark.parametrize(
    ("tag", "passes"),
    (("v" + __version__, True), (__version__, False), ("v" + NEXT, False), ("", False)),
    ids=("matching", "missing-v", "other-version", "unset"),
)
def test_release_tag_check_requires_v_package_version(tag, passes):
    make = shutil.which("make")
    if make is None:
        pytest.skip("make is not installed")
    env = dict(os.environ, RELEASE_TAG=tag)
    result = subprocess.run(
        [make, "--no-print-directory", "cd-release-tag-check", "PYTHON=" + sys.executable],
        cwd=str(ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        universal_newlines=True,
    )
    assert (result.returncode == 0) is passes, result.stdout
    if tag and not passes:
        assert "does not match package version " + __version__ in result.stdout


def test_release_write_stages_recipe_rename_with_git_mv(tmp_path, monkeypatch):
    git = shutil.which("git")
    if git is None:
        pytest.skip("git is not installed")
    old, new = "recipe-0.9.20260101.eb", "recipe-0.9.20990101.eb"
    subprocess.check_call([git, "init", "-q", str(tmp_path)])
    (tmp_path / old).write_text("version = '0.9.20260101'\n")
    subprocess.check_call([git, "add", old], cwd=str(tmp_path))
    identity = ["-c", "user.name=qtop", "-c", "user.email=qtop@example.invalid", "-c", "commit.gpgsign=false"]
    subprocess.check_call([git] + identity + ["commit", "-q", "-m", "init"], cwd=str(tmp_path))
    check_output = subprocess.check_output
    monkeypatch.setattr(prepare_release, "ROOT", tmp_path)
    monkeypatch.setattr(prepare_release, "release_plan", lambda *args: {old: None, new: "version = '0.9.20990101'\n"})
    monkeypatch.setattr(prepare_release.subprocess, "check_output", lambda *args, **kwargs: "")
    monkeypatch.setattr("sys.argv", ["prepare-release", "--version", "0.9.20990101", "--write", "version.txt"])
    prepare_release.main()
    status = check_output([git, "status", "--porcelain"], cwd=str(tmp_path), universal_newlines=True)
    assert status.startswith("R") and "%s -> %s" % (old, new) in status
    assert (tmp_path / new).read_text() == "version = '0.9.20990101'\n"
    assert not (tmp_path / old).exists()


def test_latest_changelog_items_are_single_lines_within_100_characters():
    latest = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8").split("\n## ")[1]  # older sections stay as written
    items = [line for line in latest.splitlines()[1:] if line.strip()]
    assert items and all(line.startswith("- ") for line in items), "one line per item, no wrapped continuations"
    long = ["%d characters: %s" % (len(line), line[:40]) for line in items if len(line) > 100]
    assert not long, "shorten these CHANGELOG items to 100 characters: %s" % "; ".join(long)


def test_changelog_headings_are_unique_descending_versions():
    headings = re.findall(r"^## (.+)$", (ROOT / "CHANGELOG.md").read_text(encoding="utf-8"), re.M)
    assert "Unreleased" not in headings, "notes go under the latest version heading"
    keys = [version_key(heading) for heading in headings]
    misplaced = [heading for heading, earlier, later in zip(headings[1:], keys, keys[1:]) if earlier <= later]
    assert not misplaced, "CHANGELOG headings must be unique and newest first: %s" % misplaced


def test_latest_changelog_items_follow_the_prefix_list_in_order_with_release_last():
    latest = sections((ROOT / "CHANGELOG.md").read_text(encoding="utf-8"))[0][1]
    problems = section_problems(latest)
    assert not problems, "see docs/changelog-style.md: %s" % "; ".join(problems)
