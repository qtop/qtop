# SonarQube review

The review dated 2026-11-14 covers 24 S8707 path findings, eight S8786
regex findings, four S8519 eager-list findings, two S2583 required-text
conditions and one S1656 self-assignment. Other rule families are outside
this review. Line numbers below refer to the scanned source.

## Changes

- Replace the four first-item list conversions in `mvu_query.py` with iterators.
- Make the legacy display model cache explicit; retain the property setter.
- Remove both unreachable SGE required-text fallbacks after validation.
- Simplify all eight reported expressions: OAR node-row parsing, PBS core/job
  masking and core selection, Slurm detail validation/masking, node-state
  suffixes and allocation headers, and trace-export account-row parsing.
- Contain scheduler command output within the configured save directory,
  including resolved parent paths and sibling-prefix collisions.
- Validate report directories and file destinations before writes. Reject
  symlink components and nonregular report destinations. Replace reports
  atomically using private temporary files, preserving hard-linked originals.

## Path finding disposition

These changes harden the output operations in 16 findings. They do not impose
an arbitrary working-directory sandbox on intentionally selected CLI paths.
The output root itself remains a caller choice. An LLM runner must enforce
its permitted roots outside qtop; canonicalization is not authorization.
No findings have been dismissed or suppressed in SonarQube.

| Scanned file and lines | Treatment |
| --- | --- |
| `tools/validate_installation.py:158,164` | Validate and atomically replace report. |
| `tools/terminal_probe.py:181` | Shared private report writer. |
| `tools/private_output.py:19` | Check directory ancestors for planted links. |
| `tools/repo_sanity.py:255,280,282` | Shared private directory and report writers. |
| `tools/validate_trace_export.py:202-209` | Shared private directory and report writers. |
| `qtop_py/qtop.py:456` | Reject trace destinations outside `savepath`. |
| `tools/check_coverage.py:30` | Review: intentional caller-selected input JSON. |
| `qtop_py/core_yaml_parser.py:138` | Review: intentional caller-selected YAML input. |
| `qtop_py/core_safety.py:190` | Review: intentional caller-selected archive input. |
| `tools/validate_trace_export.py:36,164` | Review: selected trace and reference inputs. |
| `qtop_py/qtop.py:803` | Review: intentional `-s` working-directory selection. |
| `qtop_py/trace_archive.py:36,74` | Review: selected input archive; output uses configured basenames, rejects unsafe archive members and opens exclusively in the private workspace. |

The final eight findings need review in SonarQube with these boundaries in
mind. A further policy restricting input locations would change supported
CLI behavior and needs an explicitly chosen allowed root. The next scan is
required to establish which findings SonarQube recognizes as resolved.

## Review 2026-11-20

This review covers 27 open findings: 13 S8707-style path findings, one
command-argument finding, six shell `[` tests, four regex-runtime findings, three
HTML findings and one regex-precedence finding. Line numbers refer to the
scanned source. No finding is suppressed in SonarQube; each one left as it is
has a `Sonar ... finding` comment at its line that points here.

### Changed (14)

| Scanned file and lines | Change |
| --- | --- |
| `tools/repo_sanity.py:66` | `check_diff` refuses a `--base-ref` starting with `-` (or empty) before running git. |
| `cicd/ci/scripts/matrix_lane.sh:35,42,92,114` (6) | `[[ ]]` tests; the script is bash. |
| `qtop_py/web/index.html:1,3` (3) | DOCTYPE, `lang="en"` and `<title>`. |
| `tools/repo_sanity.py` `GENERATED_OR_BINARY` | Each alternative grouped explicitly; same matches. |
| `qtop_py/plugins/slurm.py:381,383` | `\S+?=` became `\S[^\s=]*=`: the same names, checked on 200000 random strings. |

### Left as they are (14)

| Scanned file and lines | Reason |
| --- | --- |
| `qtop_py/fileutils.py:57` | The `-s` input path is the caller's choice. |
| `qtop_py/runtime.py:206` | `chdir` into the `-s` directory or savepath, both chosen by the caller. |
| `qtop_py/core_safety.py:190` | Caller-selected archive input, as in the 2026-11-14 review. |
| `qtop_py/trace_archive.py:36,74` | Caller-selected archive; output as in the 2026-11-14 review. |
| `tools/check_coverage.py:30` | Caller-selected coverage JSON. |
| `tools/validate_trace_export.py:37,169` | Caller-selected trace and reference inputs. |
| `qtop_py/core_process.py:188` | Destination is checked against the real savepath (`commonpath`) before the command runs. |
| `qtop_py/schedulers/collector.py:227` | The trace name is `os.path.basename()` inside the working directory. |
| `tools/private_output.py:26,58` | Symlinked ancestors and non-directories are rejected; replacement is atomic; the root is the caller's choice. |
| `qtop_py/plugins/pbs.py:358` | The `(?<![0-9,\-])` lookbehind lets a match start only at the beginning of a run, so matching stays linear. |
| `qtop_py/plugins/slurm.py:589` | The `(?<!\s)` lookbehind lets `\s+` start only at the beginning of a whitespace run. |

Restricting input locations would change supported CLI behaviour and needs an
explicitly chosen allowed root, as the earlier review notes. These findings
can be marked "Safe" or "Won't fix" in SonarQube with a link to this section.

## Follow-up 2026-11-20

Three findings, all changed rather than left as they are. The next scan shows
whether SonarQube recognizes the trace-archive pair as resolved; the input
archive is still the caller's choice, which no allowed-root policy restricts.

| Scanned file and lines | Change |
| --- | --- |
| `qtop_py/trace_archive.py:37` | The archive is opened once, without following a final symlink, and must be a regular file; a FIFO or device (e.g. `-s /dev/stdin`) is refused instead of read. `tarfile` reads that descriptor, not the path. |
| `qtop_py/trace_archive.py:76` | Traces are created through a descriptor of the workspace, which must be a non-symlink directory owned by the current user with no group or other access. Each configured name must be a single path component, and each file is created with `O_EXCL`, `O_NOFOLLOW` and mode 0600. No destination path is joined from CLI input. |
| `cicd/ci/baseline/Dockerfile:7` | The image ends with `USER 1001:1001`, an unprivileged `ci` user whose uid matches the GitHub Actions runner, so the container job can still write its mounted workspace. |

## Suppressed in code (2026-11-20)

The two `trace_archive.py` path findings, reviewed and hardened above, were
raised again ("Path Traversal via faulty LLM-supplied CLI arguments", lines
30 and 44 of that scan). They carry `# NOSONAR` with the reason at the line,
the only suppressions in this review. Neither path can be confined without
changing supported behaviour:

| Code | Why the path is acceptable |
| --- | --- |
| `_open_archive_file`: `os.open(path, ...)` | `path` is the archive passed with `-s`, the caller's chosen input. It is opened read-only with `O_NOFOLLOW` and must be a regular file; members are read from that descriptor, never extracted by their archive paths. |
| `_open_private_workspace`: `os.open(directory, ...)` | `directory` is qtop's own `TemporaryDirectory` inside `savepath`. It is opened with `O_NOFOLLOW` and `O_DIRECTORY` and must be owned by the current user with mode 0700; traces are created through that descriptor. |

An LLM or other runner that passes CLI arguments must still enforce its own
permitted roots, as stated under "Path finding disposition".

## Review 2026-11-25 (scan of 1e01dac)

Eight findings: three changed, five left as they are.

### Changed (3)

| Scanned file and lines | Change |
| --- | --- |
| `qtop_py/plugins/sge.py:136,141` | Removed `elem.text = elem.text`, a no-op on both lines. `tests/test_codeql_patterns.py` now rejects attribute self-assignment, which ruff's PLW0127 does not cover. |
| `qtop_py/qtop.py:177` | `scheduler_error_lines` returns a list of the same three lines (reason, help hint, log file) for both scheduler errors; one used to be a single string with embedded newlines. |

### Left as they are (5)

| Scanned file and lines | Reason |
| --- | --- |
| `qtop_py/core_inputs.py:26` | The scheduler input the caller selected with `-s`; reported again because `inputs.py` became `core_inputs.py` (`fileutils.py:57` in the 2026-11-20 review). |
| `qtop_py/trace_archive.py:31,46` | As under "Suppressed in code": the `-s` archive, and qtop's own 0700 workspace. |
| `tools/osps_report.py:49` | The raw Darnit audit JSON the caller names; read only, output goes to the chosen `--output-dir`. |
| `qtop_py/fileutils.py:184` | `/dev/shm` is only the parent of the fallback: qtop creates `qtop_fallback_<uid>` there with mode 0700 through the no-follow walk, which rejects a planted symlink or a directory owned by someone else. |

The `# NOSONAR` at the two `trace_archive.py` lines did not keep this rule
("Path Traversal via faulty LLM-supplied CLI arguments") from reopening them,
so suppressing in code does not work for it. These five need marking "Safe"
or "Accepted" in SonarCloud with a link to this section. As before, an LLM or
other runner that passes CLI arguments must enforce its own permitted roots.

## Review 2026-11-28 (scan of e880da9)

Thirteen findings, raised by the testOrgan/qtop fork's own SonarCloud project,
which does not share the reviewed status of these lines: one changed, twelve
left as they are.

### Changed (1)

| Scanned file and lines | Change |
| --- | --- |
| `.github/workflows/scorecard.yml:39` | The workflow default is `contents: read`, as in every other workflow, not `read-all`; both jobs keep their own explicit permissions. |

### Left as they are (12)

| Scanned file and lines | Reason |
| --- | --- |
| `qtop_py/core_inputs.py:28`, `qtop_py/core_safety.py:200`, `qtop_py/runtime.py:210` | The `-s` input, archive or savepath the caller chose, as in the 2026-11-20 and 2026-11-25 reviews. |
| `qtop_py/schedulers/collector.py:219` | The trace name is a basename inside the working directory, as in the 2026-11-20 review. |
| `qtop_py/trace_archive.py:33,48` | As under "Suppressed in code": the `-s` archive, and qtop's own 0700 workspace. |
| `tools/private_output.py:27,60`, `tools/validate_trace_export.py:39,172` | Caller-selected inputs and output root, as in the 2026-11-20 review. |
| `tools/repo_sanity.py:66` | `check_diff` already refuses a `--base-ref` starting with `-`, as in the 2026-11-20 review. |
| `qtop_py/fileutils.py:187` | The `/dev/shm` fallback parent, as in the 2026-11-25 review. |

As before, these need marking "Safe" or "Accepted" in that SonarCloud project
with a link to this section.

## Review 2026-12-26 (scan of c067ede)

Twenty-eight findings of type Vulnerability in the testOrgan/qtop project: one
changed, twenty-seven left as they are. Paths are those of the scanned source;
`ci/live/` has since moved to `cicd-tests/live/`, so its four findings may be
raised again under the new paths.

### Changed (1)

| Scanned file and lines | Change |
| --- | --- |
| `tools/state_compat.py:82` | `git worktree add` gets `--` before the path and the `--base` value, so a value starting with `-` is refused as an invalid reference instead of read as an option. |

### Left as they are (27)

| Scanned file and lines | Reason |
| --- | --- |
| `qtop_py/core_inputs.py:25`, `qtop_py/runtime.py:215` | The `-s` input or savepath the caller chose, as in the earlier reviews. |
| `qtop_py/schedulers/collector.py:261` | The trace name is a basename inside the working directory, as in the 2026-11-20 review. |
| `qtop_py/trace_archive.py:37,54,153` | As under "Suppressed in code": the `-s` archive, and qtop's own 0700 workspace. Traces are created there under configured names, never the archive's own. |
| `qtop_py/audit.py:110,256` | The recorded samples and the sacct file the caller names; read only. A sample's size is limited. |
| `qtop_py/metrics.py:159,180` | The export the caller names, and the textfile they ask for with `-o`, replaced atomically. |
| `tools/gen_rack_trace.py:735,814`, `tools/release_cast.py:47,49`, `tools/replay_soak.py:89` | Developer tools that write into the output directory the caller names. |
| `tools/private_output.py:27,60` | Caller-selected output root, as in the 2026-11-20 review. |
| `tools/repo_sanity.py:85` | `check_diff` already refuses a `--base-ref` starting with `-`, as in the 2026-11-20 review. |
| `tools/live_check.py:28`, `tools/replay_soak.py:88` | Argument lists without a shell; the values only name a scheduler or a sample path for qtop itself. |
| `qtop_py/fileutils.py:203` | The `/dev/shm` fallback parent, as in the 2026-11-25 review. |
| `qtop_py/windows.py:53` | `/tmp/` is only recognized there, and replaced by the user's own temporary directory; it is never opened. |
| `qtop_py/metrics.py:157` | Mode 0644 is intended: node_exporter runs as another user and must read the textfile. |
| `ci/live/flux.Dockerfile:4`, `ci/live/slurm.Dockerfile:4`, `ci/live/torque.Dockerfile:4` | These files only pin the images. The containers are removed after each test, install and start real scheduler daemons, which takes root, and mount the checkout read-only. |
| `ci/live/torque.sh:16` | Mode 1777 on Torque's spool and undelivered directories, inside that container: jobs of every user write there, and the sticky bit protects each user's files. |

As before, these need marking "Safe" or "Accepted" in that SonarCloud project
with a link to this section.

## Second review 2026-12-26 (scan of f366b0d)

All 35 open findings on security and reliability rated medium or higher: three
changed, 32 to accept. For accepting, this list replaces the one above;
functions are named because their lines move. `tools/replay_soak.py` has since
moved into `tools/soak.py`: the same findings may be reported again there.

### Changed (3)

| Scanned file and lines | Change |
| --- | --- |
| `qtop_py/plugins/flux.py:39` (S8786) | The entry is split at its commas first, and each part must match as a whole. 4000 letters took 84 ms and now take 0.05 ms; the verdicts are the same on 400000 random strings. |
| `tools/validate_pbs_samples.py:38` (S8786) | `\d[\d\[\]-]*[.\w-]*\S*` became `\d\S*`, which matches the same text. |
| `cicd-tests/live/slurm.sh:13` (S7688) | `[[` instead of `[`. |

### To accept (32)

| Rule | Where | Reason |
| --- | --- | --- |
| S8707 (20) | `core_inputs.py` `open_input`; `core_safety.py` `snapshot_archive`; `runtime.py` `init_dirs`; `schedulers/collector.py` `_collect_frame`; `trace_archive.py` `_open_archive_file`, `_open_private_workspace`, `_extract_selected`; `audit.py` `load_sample`, `_sacct_section`; `metrics.py` `write_textfile`, `main` | qtop opens the input or output that its caller names, with the caller's own rights; the sections above say how each is contained. |
| | `tools/gen_rack_trace.py` `write_text`, `main`; `tools/private_output.py` `private_output_dir`, `write_private_file`; `tools/release_cast.py` `main` (2); `tools/replay_soak.py` `capture_sample`; `tools/validate_trace_export.py` `decode_trace_payload`, `validate_fullview_summary` | Developer tools: the caller names the input or the output directory. |
| S8705 (5) | `tools/live_check.py` `observed`; `tools/replay_soak.py` `capture_sample` | Argument lists without a shell; the values only name a scheduler or a sample path for qtop itself. |
| | `tools/repo_sanity.py` `run_git`; `tools/state_compat.py` `compare` | A value starting with `-` is refused: by `check_diff`, and by the `--` before it. |
| | `cicd/cd/release_audit.py` `git` | `--package` only reaches git behind a tag's name and a colon, so it cannot be an option. |
| S8786 (2) | `plugins/pbs.py` `jobs` masking; `plugins/slurm.py` `_allocation_job_id` | Linear: a lookbehind lets a match start only at the beginning of a run. Under 0.1 ms on 4000 characters. |
| S5443 (2) | `fileutils.py:203`; `windows.py:53` | The `/dev/shm` fallback parent, reviewed on 2026-11-25; `/tmp/` is only recognized there, never opened. |
| S2612 (2) | `metrics.py:157`; `cicd-tests/live/torque.sh:16` | Mode 0644 lets node_exporter read the textfile; mode 1777 is Torque's own for its spool, inside a test container. |
| S2259 (1) | `cicd/cd/release_audit.py:84` | Not reachable: `parser.error` on the line before ends the program when the value is `None`. |

The scan of the merge, 5494be6, no longer shows the three changed ones and adds one
S8707 to accept: `cicd/cd/release_notes.py` `main`, which writes the draft's title to
the file that the release workflow names.

### Status 2026-12-29

SonarCloud shows no open security or reliability issue. One maintainability issue is open,
S3516 in `tools/render_diff.py` (a function that always returned 0); 0.9.20261221 fixed it, but
the last analysis is of 5494be6, before that. A new analysis may report S8707 again for code
added since, for the reason in the table: `names.py` `load` opens the table that `--name-map`
names.

### How to accept them

After the scan of the merge commit, someone with the "Administer Issues"
permission on the SonarCloud project:

1. opens its open issues, filtered by one rule of the table at a time;
2. checks that each file and function is in the table, and leaves any other open;
3. uses "Bulk Change" to set them to "Accepted", or "False Positive" for S8786 and S2259, with the comment
   `Reviewed 2026-12-26: https://github.com/qtop/qtop/blob/develop/docs/sonar-review.md`.
