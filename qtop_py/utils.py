##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
##
## SPDX-License-Identifier: MIT
##
"""Command-line options, logging set-up and the ColorStr and CountCalls helpers."""

import importlib
import io
import logging
import math
import os
import sys
from argparse import ArgumentParser, ArgumentTypeError, Namespace
from typing import Any, Callable, Dict, Iterator, List, Optional

from qtop_py import fileutils
from qtop_py.colormap import nodestate_backgrounds_default
from qtop_py.constants import NODE_FIELDS, QTOP_LOGFILE, xdg_path
from qtop_py.core_safety import SafeLogFormatter, visible_text

logger = logging.getLogger(__name__)


class PrivateFileHandler(logging.FileHandler):
    """Log file handler that opens its file privately (mode 0600); strict is --strict-parents."""

    def __init__(self, filename: str, strict: bool = False, **kwargs: Any) -> None:
        self.strict = strict
        super().__init__(filename, **kwargs)

    def _open(self) -> io.TextIOWrapper:
        def open_log(path: str) -> io.TextIOWrapper:
            stream = fileutils.private_log_stream(path, self.strict)
            self.baseFilename = path
            return stream

        return fileutils.with_fallback("log", self.baseFilename, open_log, leaf="qtop.log", strict=self.strict)


def init_logging(options: Any) -> None:
    """Log to the private qtop log file, at the level -v/-vv sets."""
    log_level = logging.WARNING
    if options.verbose == 1:
        log_level = logging.INFO
    elif options.verbose and options.verbose >= 2:
        log_level = logging.DEBUG

    formatter = SafeLogFormatter("%(asctime)s - %(levelname)s - %(message)s", "%Y-%m-%d %H:%M:%S")

    root = logging.getLogger()
    root.setLevel(logging.DEBUG)

    strict = bool(getattr(options, "STRICT_PARENTS", False))
    try:
        fh = PrivateFileHandler(xdg_path("XDG_STATE_HOME", QTOP_LOGFILE, "logs", "qtop.log"), strict, encoding="utf-8")
    except OSError as error:
        if strict:
            raise
        # Neither the log nor its fallback is usable: keep running, without a log file.
        sys.stderr.write("qtop: warning: no log file: %s (%s)\n" % (visible_text(error.strerror or error), visible_text(error.filename)))
    else:
        fh.setLevel(logging.DEBUG if options.DEBUG else log_level)
        fh.setFormatter(formatter)
        root.addHandler(fh)

    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(logging.DEBUG if options.DEBUG else logging.ERROR)
    stream_handler.setFormatter(formatter)
    root.addHandler(stream_handler)
    root.disabled = False

    logger.info("\n%sSTARTING NEW LOG ENTRY...%s\n\n", "=" * 50, "=" * 50)

    logger.debug("Verbosity level = %s", options.verbose)
    logger.debug("input, output isatty: %s\t%s", sys.stdin.isatty(), sys.stdout.isatty())


def backend_option_hooks() -> List[Any]:
    """Return the backends that declare their own command-line options (inherited hooks run once)."""
    from qtop_py.schedulers import registry

    return [backend for backend in registry.PLUGIN_BATCH_SYSTEMS if "add_cli_options" in vars(backend) or "check_cli_options" in vars(backend)]


def _seconds_type(text: str) -> float:
    """An argparse type for non-negative finite seconds."""
    try:
        seconds = float(text)
    except ValueError:
        seconds = -1.0
    if not (math.isfinite(seconds) and seconds >= 0):
        raise ArgumentTypeError("%r is not a non-negative number of seconds" % text)
    return seconds


_seconds_type.__name__ = "seconds"


def _refresh_type(text: str) -> int:
    """An argparse type for watch mode's refresh interval."""
    if not (text.isdigit() and int(text) > 0):
        raise ArgumentTypeError("%r is not a whole number of seconds, 1 or more" % text)
    return int(text)


def node_fields(text: str) -> List[str]:
    """Return the fields that --node-fields names, each once."""
    names = list(dict.fromkeys(name.strip() for name in text.split(",")))
    unknown = [name for name in names if name not in NODE_FIELDS]
    if unknown:
        raise ArgumentTypeError("unknown field %s; choose from %s" % (", ".join(map(repr, unknown)), ", ".join(NODE_FIELDS)))
    return names


def _query_type(name: str) -> Callable[[str], Any]:
    """An argparse type that reads a query with qtop_py.ui.query.<name>, reporting a bad one as a usage error."""

    def parse(text: str) -> Any:
        from qtop_py.ui import query

        try:
            return getattr(query, name)(text)
        except ValueError as exc:
            raise ArgumentTypeError(str(exc)) from exc

    parse.__name__ = name.replace("parse_", "")  # argparse names it in "invalid <name> value"
    return parse


def enable_completion(parser: ArgumentParser) -> None:
    """Complete qtop's options in bash or zsh when the optional argcomplete package is installed.

    Activate with: eval "$(register-python-argcomplete qtop)"; without argcomplete this does nothing.
    """
    try:
        argcomplete = importlib.import_module("argcomplete")
    except ImportError:
        return
    argcomplete.autocomplete(parser)


def _check_replay_and_names(parser: ArgumentParser, args: Namespace) -> None:
    if args.NAME_MAP and not (args.JSON or args.METRICS_OUT or args.WEB):
        parser.error("--name-map requires --json, --metrics-out or --web")
    if args.REPLAY == []:
        args.REPLAY = [""]  # from replay_last ago
    if args.REPLAY and len(args.REPLAY) > 2:
        parser.error("-R/--replay takes a start time and an optional duration, e.g. -R 1823 1h")


def parse_qtop_cmdline_args() -> Namespace:
    """Parse qtop's command-line options."""
    parser = ArgumentParser(prog="qtop", description="")

    parser.add_argument("-1", "--disablesection1", action="store_true", dest="sect_1_off", default=False, help="Disable first section of qtop, i.e. Job Accounting Summary")
    parser.add_argument("-2", "--disablesection2", action="store_true", dest="sect_2_off", default=False, help="Disable second section of qtop, i.e. Worker Node Occupancy")
    parser.add_argument(
        "-3",
        "--disablesection3",
        action="store_true",
        dest="sect_3_off",
        default=False,
        help="Disable third section of qtop, i.e. User Accounts and Pool Mappings",
    )
    parser.add_argument(
        "-4", "--no-account-totals", "--noaccounttotals", action="store_false", dest="SHOW_ACCOUNT_TOTALS", default=True, help="Hide independent section 4, Account totals"
    )
    parser.add_argument("--account-totals", "--accounttotals", action="store_true", dest="SHOW_ACCOUNT_TOTALS", help="Show independent section 4, Account totals (the default)")
    parser.add_argument(
        "-a",
        "--blindremapping",
        action="store_true",
        dest="BLINDREMAP",
        default=False,
        help="This may be used in situations where node names are not a pure arithmetic seq (e.g. rocks clusters)",
    )
    parser.add_argument(
        "-A",
        "--anonymize",
        action="store_true",
        dest="ANONYMIZE",
        default=False,
        help="Mask identifiers where supported by the backend. With -L, save a reproducible masked state/config snapshot instead of raw traces and logs.",
    )
    parser.add_argument(
        "-b",
        "--batch-system",
        "--batchSystem",
        action="store",
        dest="BATCH_SYSTEM",
        default=None,
        help="Read this scheduler, such as slurm, or a demo, such as demo72 (default: the one found here); --list-backends names them",
    )
    backends = backend_option_hooks()
    for backend in backends:
        backend.add_cli_options(parser)
    parser.add_argument(
        "-c",
        "--color",
        "--COLOR",
        action="store",
        dest="COLOR",
        default="AUTO",
        choices=["ON", "OFF", "AUTO"],
        help="Enable/Disable color in qtop output. AUTO detects tty (for watch -d)",
    )
    parser.add_argument("-C", "--classic", action="store_true", dest="CLASSIC", default=False, help="tries to mimic legacy qtop display as much as possible")
    parser.add_argument("-d", "--debug", action="store_true", dest="DEBUG", default=False, help="print debug messages and operational-error tracebacks to stderr and the log file.")
    parser.add_argument("-E", "--export", action="store_true", dest="EXPORT", default=False, help="export cluster data to json")
    checks = parser.add_mutually_exclusive_group()
    checks.add_argument(
        "--json",
        action="store_true",
        dest="JSON",
        default=False,
        help="print the cluster data as json instead of the screen, e.g. for jq; not with -w or -R; --schema explains its fields",
    )
    checks.add_argument(
        "--capacity-check",
        action="store_const",
        const="capacity",
        dest="CHECK",
        help="print one line, the CPUs and accelerators free now and the jobs waiting, instead of the screen; exit 3 if nothing is free",
    )
    checks.add_argument(
        "--capex-check",
        action="store_const",
        const="capex",
        dest="CHECK",
        help="print what share of the installed CPUs and accelerators is allocated, free, out of reach or unavailable, instead of the screen",
    )
    checks.add_argument(
        "--opex-check",
        action="store_const",
        const="opex",
        dest="CHECK",
        help="print what share of the CPUs and accelerators in service each queue holds, and what is idle, instead of the screen",
    )
    parser.add_argument(
        "--record",
        action="store_true",
        dest="RECORD",
        default=False,
        help="save the cluster state with its UTC time in savepath, as watch mode always does; python -m qtop_py.audit reports on it",
    )
    parser.add_argument(
        "--metrics-out",
        dest="METRICS_OUT",
        type=os.path.abspath,
        default=None,
        metavar="FILE",
        help="after each poll, write Prometheus metrics to FILE atomically, e.g. into node_exporter's textfile collector "
        "directory (labels follow dcgm-exporter: Hostname, gpu, hpc_job); qtop opens no port",
    )
    parser.add_argument(
        "--metrics-users", action="store_true", dest="METRICS_USERS", default=False, help="add user names to --metrics-out and the web view's /metrics (left out by default)"
    )
    parser.add_argument(
        "--name-map",
        dest="NAME_MAP",
        metavar="FILE",
        help="give the keys of --json and the metrics and labels of --metrics-out the names in FILE (lines of 'job.id: my.job.id'); 'opentelemetry' is the table that qtop ships",
    )
    parser.add_argument("--queue-nodes", action="store_true", dest="SHOW_QUEUE_NODES", help="Show experimental queue idle/total node counts (requires -e)")
    parser.add_argument(
        "-e",
        "--experimental",
        action="store_true",
        dest="EXPERIMENTAL",
        default=False,
        help="this is mandatory for some highly experimental features! Enter at own risk.",
    )
    parser.add_argument(
        "-F",
        "--force-names",
        "--ForceNames",
        action="store_true",
        dest="FORCE_NAMES",
        default=True,
        help="Show worker-node names instead of numbers (the default; F switches in watch mode).",
    )
    parser.add_argument("--numbered-nodes", action="store_false", dest="FORCE_NAMES", help="Label worker nodes with numbers instead of names.")
    parser.add_argument(
        "-f",
        "--config",
        "--setCUSTOMCONFFILE",
        action="store",
        dest="CONFFILE",
        metavar="FILE",
        help="Read this configuration file after the others, from ~/.local/qtop or the current directory",
    )
    parser.add_argument(
        "-G",
        "--gecos",
        "--get_GECOS_via_getent_passwd",
        action="store_true",
        dest="GET_GECOS",
        default=False,
        help="show full names: from ~/.local/qtop/getent_passwd.txt if it exists, else getent passwd once per user; without -G no account data is read.",
    )
    parser.add_argument(
        "--show-groups",
        action="store_true",
        dest="SHOW_GROUPS",
        default=False,
        help="Show each active user's primary Unix group in the account table.",
    )
    queue_layout = parser.add_mutually_exclusive_group()
    queue_layout.add_argument(
        "--no-wrap-queues", action="store_true", dest="NO_WRAP_QUEUES", default=True, help="Clip the Queueing summary to one terminal row (the default; Q cycles layouts)."
    )
    queue_layout.add_argument(
        "--expand-queues",
        action="store_true",
        dest="EXPAND_QUEUES",
        default=False,
        help="Show one queue or partition per line in the accounting summary (Q cycles layouts in watch mode).",
    )
    parser.add_argument("-l", "--less", action="store_true", dest="LESS", help="Allow matrix to overflow in width. This allows to pipe the output into less -RS")
    parser.add_argument(
        "-m",
        "--no-masking",
        "--noMasking",
        action="store_true",
        dest="NOMASKING",
        default=False,
        help="Don't mask early empty WNs (default: if the first 30 WNs are unused, counting starts from 31).",
    )
    parser.add_argument("-o", "--option", action="append", dest="OPTION", default=[], help="Override respective option in QTOPCONF_YAML file")
    parser.add_argument(
        "--filter",
        dest="FILTER",
        metavar="QUERY",
        type=_query_type("parse_filter"),
        help="start with this worker-node filter, as the f key takes it, e.g. 'state:d,o !node:login'",
    )
    parser.add_argument("--gpu-only", action="store_true", dest="GPU_ONLY", default=False, help="show only the nodes with accelerators; short for --filter accel:any")
    parser.add_argument(
        "--highlight",
        dest="HIGHLIGHT",
        metavar="QUERY",
        type=_query_type("parse_highlight"),
        help="start with this highlight, as the H key takes it, e.g. 'user:alice,bob queue:gpu'",
    )
    parser.add_argument(
        "--sort",
        dest="SORT",
        metavar="KEYS",
        type=_query_type("parse_sort"),
        help="start with this worker-node sort, as the s key takes it, e.g. 'state,cores reverse'",
    )
    parser.add_argument("-O", "--onlysavetofile", action="store_true", dest="ONLYSAVETOFILE", default=False, help="Do not print results to stdout")
    parser.add_argument(
        "-r",
        "--removeemptycorelines",
        dest="REM_EMPTY_CORELINES",
        action="count",
        default=False,
        help="If a whole row consists of not-really-there ('#') CPU lines, remove the row. If doubled (-rr), remove the row even if it also consists of free, unused CPUs ('_').",
    )
    parser.add_argument(
        "-R",
        "--replay",
        dest="REPLAY",
        nargs="*",  # [TIME [DURATION]]
        metavar="TIME",
        help="""instant replay from a specific moment in time for the
                           cluster, and for a specified duration. The value
                           provided should be in either of the following formats:
                           yyyymmddTHHMMSS, e.g. 20161118T182300, (explicit form)
                           HHMM, e.g. 1823 (current day is implied),\t\t
                           mmddTHHMM, e.g. 1118T1823 (current year is implied),
                           or 10m, 1h, 90s: that long ago, up to now.
                           A second value is optional and denotes the desired
                           length of the playback, e.g. -R 1823 1m,
                           or -R 1800 1h. Without it, a time plays 2m.
                           -R alone plays the last replay_last of qtopconf.yaml.""",
    )
    parser.add_argument(
        "-s",
        "--source-dir",
        "--SetSourceDir",
        dest="SOURCEDIR",
        help="Read scheduler traces from a directory or tar archive; passing a plain output file uses its parent directory",
    )
    parser.add_argument(
        "-S",
        "--strict-check",
        "--StrictCheck",
        dest="STRICTCHECK",
        action="store_true",
        help="Do a check on the quality of the scheduler output by comparing the reported total running jobs against the actual ones found/displayed in qtop",
    )
    parser.add_argument(
        "--node-state-bg",
        dest="NODE_STATE_BG",
        nargs="?",
        const="health",
        default=None,
        choices=tuple(nodestate_backgrounds_default),
        metavar="SCHEME",
        help="Colour the background of each node state by its tier. SCHEME health (the default): green free, cyan partly "
        "used, blue full, magenta reserved, red unavailable (down, offline, unknown, maintenance, rebooting, powered off). "
        "SCHEME availability: green free, orange partly used, red full, blue reserved, gray unavailable",
    )
    parser.add_argument(
        "--node-fields",
        dest="NODE_FIELDS",
        metavar="FIELD[,FIELD...]",
        type=node_fields,
        default=[],
        help="also show these fields of each node, named as in --json, before the core map: " + ", ".join(NODE_FIELDS),
    )
    parser.add_argument("-T", "--transpose", "--Transpose", dest="TRANSPOSE", action="store_true", default=False, help="Rotate matrices' positioning by 90 degrees")
    parser.add_argument(
        "-B",
        "--web",
        dest="WEB",
        action="store_true",
        default=False,
        help="Enable the experimental web interface on port 8080 (requires -e/--experimental)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        dest="STRICT",
        default=False,
        help="Turn on every strict check at once: -S/--strict-check, --strict-parents, stopping on non-strict Slurm JSON, "
        "and re-validating each collected cluster state at the snapshot boundary (slower on large clusters)",
    )
    parser.add_argument(
        "--strict-parents",
        action="store_true",
        dest="STRICT_PARENTS",
        default=False,
        help="Stop when a parent of savepath or the log directory is writable by others without sticky bit, or either is unusable "
        "(default: continue; an unusable one falls back to a private /dev/shm directory)",
    )
    parser.add_argument("-v", "--verbose", dest="verbose", action="count", help="Increase verbosity (specify multiple times for more)")
    parser.add_argument("-V", "--version", dest="version", action="store_true", help="Print qtop version")
    parser.add_argument("--support-info", dest="support_info", action="store_true", help="Print what a bug report needs: versions, system, schedulers and files, then exit")
    parser.add_argument("--schema", dest="schema", action="store_true", help="Print the JSON Schema of --json and -E: every field, its type and meaning, then exit")
    parser.add_argument("--list-backends", dest="list_backends", action="store_true", help="Print each backend's default commands and signature command, then exit")
    parser.add_argument(
        "-w",
        "--watch",
        dest="WATCH",
        type=_refresh_type,
        nargs="?",
        const=2,
        default=None,
        help="""Mimic shell's watch behaviour. Use with optional argument, e.g. '-w 10' to refresh every 10 sec
                        instead of the default which is 2 sec.""",
    )
    parser.add_argument(
        "--min-poll-interval",
        dest="MIN_POLL_INTERVAL",
        type=_seconds_type,
        default=None,
        metavar="SECONDS",
        help="Query the scheduler at most once per SECONDS (default: poll_min_interval, 0 = no floor); redraws, keys and "
        "retries reuse the last result. A floor the site enforces in /etc/qtop.conf cannot be lowered",
    )
    parser.add_argument(
        "-L",
        "--sample",
        action="count",
        dest="SAMPLE",
        default=False,
        help="Create a sample file. A single L creates a tarball with the log, scheduler output files, "
        "qtop output. With -A, include a portable masked snapshot instead. Two L's add package sources "
        "and runtime assets; without -A, also include bundled defaults and effective configuration JSON.",
    )
    parser.add_argument("--raw-companion", action="store_true", help="With -L -A -e, also save a separate PRIVATE archive of unmasked scheduler inputs before parsing")
    parser.add_argument("--masked-traces", action="store_true", help="With -L -A -e, add experimental masked scheduler-format traces; unsupported files are omitted")
    parser.add_argument("--load-sample", metavar="ARCHIVE", help="Reproduce an anonymized support snapshot without scheduler commands")
    parser.add_argument(
        "--best-effort",
        dest="BEST_EFFORT",
        action="store_true",
        help="With --load-sample: show what can still be read from a damaged or much newer snapshot, dropping the rest",
    )
    enable_completion(parser)
    args = parser.parse_args()
    if args.EXPAND_QUEUES:
        args.NO_WRAP_QUEUES = False
    for backend in backends:
        backend.check_cli_options(parser, args)
    if args.SHOW_QUEUE_NODES and not args.EXPERIMENTAL:
        parser.error("--queue-nodes requires -e/--experimental")
    _check_replay_and_names(parser, args)
    if args.GPU_ONLY:
        args.FILTER = (args.FILTER or []) + [{"include_accelerators": ["any"]}]
    if args.JSON or args.CHECK:
        if args.WATCH or args.REPLAY:
            parser.error("--%s prints one state; it cannot be combined with -w or -R" % ("json" if args.JSON else args.CHECK + "-check"))
        args.ONLYSAVETOFILE = True
    return args


class ColorStr(object):
    """A string with a colour attached, for colorize().

    print(colorize(s.str, color_func=s.color))
    print(colorize(s, mapping=nodestate_to_color, pattern=s.initial))
    """

    q: Optional[str]  # queue of a matrix cell; set when the cell is coloured, else absent

    def __init__(self, string: str = "", color: str = "") -> None:
        self.str = string
        self.color = color
        self.initial = self.str[0] if self.str else ""

    def __str__(self) -> str:
        return str(self.str)

    def __repr__(self) -> str:
        return repr(self.str)

    def __len__(self) -> int:
        return len(self.initial)

    def __iter__(self) -> Iterator[str]:
        return iter(self.str)

    def __contains__(self, item: str) -> bool:
        return item in self.str

    def __equals__(self, other: "ColorStr") -> bool:
        """Return True if both have the same text."""
        return self.str == other.str

    @classmethod
    def from_other_color_str(cls, color_str: "ColorStr") -> "ColorStr":
        """Return a new, uncoloured ColorStr with the same text."""
        return cls(string=color_str.str)


class CountCalls(object):
    """Decorator that keeps track of the number of times a function is called."""

    __instances: Dict[Callable[..., Any], "CountCalls"] = {}

    def __init__(self, f: Callable[..., Any]) -> None:
        self.__f = f
        self.__numcalls = 0
        CountCalls.__instances[f] = self

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Count the call, then call the wrapped function."""
        self.__numcalls += 1
        return self.__f(*args, **kwargs)

    def count(self) -> int:
        """Return the number of times the function f was called."""
        return CountCalls.__instances[self.__f].__numcalls

    @staticmethod
    def counts() -> Dict[str, int]:
        """Return a dict of {function: # of calls} for all registered functions."""
        return dict([(getattr(f, "__name__", repr(f)), CountCalls.__instances[f].__numcalls) for f in CountCalls.__instances])
