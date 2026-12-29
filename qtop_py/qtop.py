#!/usr/bin/env python3
# PYTHON_ARGCOMPLETE_OK: argcomplete completes the qtop console script, whose entry point lives here

##################################################
##                     qtop                     ##
##################################################

##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2012 Fotis Georgatos
## Copyright (c) 2012 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
## Copyright (c) 2026 Jacob Hatchett
##
## SPDX-License-Identifier: MIT
##
"""qtop's command line and watch loop, plus compatibility re-exports of moved helpers."""

import difflib
import json
import logging
import os
import subprocess  # nosec B404 - fixed /bin/cat and /usr/bin/clear argv lists, never a shell
import sys
import tarfile
import time
import traceback
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple, Type

from qtop_py import __version__, configuration, fileutils, names, utils
from qtop_py import core_sample as sample
from qtop_py.colormap import queue_to_color as colormap_queue_to_color
from qtop_py.commands import COMMANDS, run_command
from qtop_py.configuration import CONFIG_ERRORS as CONFIG_ERRORS
from qtop_py.configuration import switch
from qtop_py.constants import (
    FALLBACK_TERMSIZE,
    KEYPRESS_TIMEOUT,
    QTOP_LOGFILE,
    QTOPCONF_YAML,
    SYSTEMCONFDIR,
    USERPATH,
    xdg_path,
)
from qtop_py.core_errors import InvalidScheduler as InvalidScheduler
from qtop_py.core_errors import NoSchedulerFound as NoSchedulerFound
from qtop_py.core_errors import OperationalError
from qtop_py.core_errors import SchedulerNotSpecified as SchedulerNotSpecified
from qtop_py.core_safety import visible_text
from qtop_py.core_serialiser import GenericBatchSystem
from qtop_py.mvu import (
    MVU_Model,
    MVU_update,
)
from qtop_py.mvu_query import MVU_query
from qtop_py.replay import Replay, observed_utc, record_state
from qtop_py.runtime import MVU_export_snapshot as MVU_export_snapshot
from qtop_py.runtime import RunPaths as RunPaths
from qtop_py.runtime import RunResources
from qtop_py.runtime import get_output_size as get_output_size
from qtop_py.runtime import init_dirs as init_dirs
from qtop_py.runtime import pick_frames_to_replay as pick_frames_to_replay
from qtop_py.schedulers.collector import _collect_frame as _collect_frame
from qtop_py.schedulers.registry import PLUGIN_BATCH_SYSTEMS, describe_backends
from qtop_py.schedulers.registry import discover_qtop_batch_systems as discover_qtop_batch_systems
from qtop_py.ui import terminal as terminal_io
from qtop_py.ui.effects import MVU_effects as MVU_effects
from qtop_py.ui.effects import write_notice
from qtop_py.ui.mvu_view import MVU_view
from qtop_py.ui.viewport import Viewport
from qtop_py.user_details import MVU_resolve_user_details as MVU_resolve_user_details
from qtop_py.web import Web, is_loopback

logger = logging.getLogger(__name__)

SCHEMA_FILE = os.path.join("schema", "cluster-state.schema.json")
REPLAY_OVER = "No (more) recorded instances available to show! Exiting..."

queue_to_color = colormap_queue_to_color  # re-exported; tools/validate_trace_export.py reads qtop.queue_to_color


# Explicit compatibility bindings preserve old imports after implementation moves.
calculate_term_size = terminal_io.calculate_term_size
raw_mode = terminal_io.raw_mode
wait_for_keypress_or_autorefresh = terminal_io.wait_for_keypress_or_autorefresh


def scheduler_backend(name: Optional[str]) -> Type[GenericBatchSystem]:
    """Return the backend class called name, or GenericBatchSystem if there is none."""
    return next((backend for backend in PLUGIN_BATCH_SYSTEMS if backend.get_mnemonic() == name), GenericBatchSystem)


def node_job_ids(node: Mapping[str, Any]) -> Set[str]:
    """Return the job IDs on a node: its core map plus every backend's node job fields."""
    return set(node["core_job_map"].values()).union(*(node.get(field, []) for backend in PLUGIN_BATCH_SYSTEMS for field in backend.node_job_fields))


def queue_is_blocked(state: object, scheduler_name: Optional[str] = None) -> bool:
    """Return True if the queue state is blocked, by the named scheduler's rules."""
    return scheduler_backend(scheduler_name).queue_is_blocked(state)


def check_python_version() -> None:
    """Raise OperationalError unless running on Python 3."""
    if sys.version_info[0] != 3:
        raise OperationalError("Only Python 3 is supported.")


def process_args(args: Any) -> Tuple[Any, int]:
    """Resolve -c AUTO and the names option; return the options and NAMED_WNS."""
    if args.COLOR == "AUTO":
        default = sys.stdout.isatty() and not os.environ.get("NO_COLOR")  # https://no-color.org
        args.COLOR = "ON" if (os.environ.get("QTOP_COLOR", default) in ("ON", True)) else "OFF"
    logger.debug("args.COLOR is now set to: %s", args.COLOR)
    NAMED_WNS = 1 if args.FORCE_NAMES else 0
    return args, NAMED_WNS


def require_experimental_opt_in(args: Any) -> None:
    """Exit with status 1 if an experimental feature is requested without --experimental."""
    if args.WEB and not args.EXPERIMENTAL:  # anonymization (-A) graduated in 0.9.20261111 (#548)
        print("The web interface requires --experimental (-e). Exiting...", file=sys.stderr)
        raise SystemExit(1)


def cli_error_message(error: BaseException) -> str:
    """Return the message the CLI prints for an expected error, or an empty one."""
    if isinstance(error, SchedulerNotSpecified):
        return "No scheduler could be auto-detected. Select one with -b/--batch-system, QTOP_SCHEDULER, or qtopconf.yaml."
    if isinstance(error, (NoSchedulerFound, InvalidScheduler)):
        return ""
    return str(error)


def scheduler_error_lines(error: BaseException) -> List[str]:
    """Return the critical log lines that explain a scheduler the CLI could not select."""
    log = fileutils.active_log_path() or xdg_path("XDG_STATE_HOME", QTOP_LOGFILE, "logs", "qtop.log")
    if isinstance(error, InvalidScheduler):
        close = difflib.get_close_matches(error.requested.lower(), error.choices, n=1)
        hint = " Did you mean %s?" % close[0] if close else ""
        reason = "Selected scheduler system not supported: %s.%s Available choices are %s." % (visible_text(error.requested), hint, ", ".join(error.choices))
    elif isinstance(error, NoSchedulerFound):
        reason = "No suitable scheduler was found. Please define one in a switch or env variable or in %s." % QTOPCONF_YAML
    else:
        return []
    return [reason, "For help, try ./qtop.py --help", "Log file created in %s" % log]


def report_operational_error(error: BaseException, debug: bool = False) -> None:
    """Print an expected error briefly to stderr; with debug, log the traceback too."""
    if isinstance(error, OSError):
        location = " (%s)" % error.filename if error.filename else ""
        message = "%s%s" % (error.strerror or str(error), location)
    else:
        message = str(error)
    message = visible_text(" ".join(message.splitlines()))
    sys.stderr.write("qtop: %s\n" % message)
    # Preserve exception chains even at default verbosity, without sending
    # tracebacks to normal console handlers or requiring logging to be ready.
    root = logging.getLogger()
    record = root.makeRecord(__name__, logging.ERROR, __file__, 0, message, (), sys.exc_info())
    for handler in root.handlers:
        if isinstance(handler, logging.FileHandler):
            handler.handle(record)
    if debug:
        traceback.print_exc(file=sys.stderr)


def cli_main() -> int:
    """Run qtop and return its exit status; end quietly when the reader of its output has gone, as with | head."""
    try:
        try:
            return _run()
        finally:
            if sys.stdout is not None:
                sys.stdout.flush()  # here, not at interpreter exit, where Python would print a traceback
    except BrokenPipeError:
        with open(os.devnull, "wb") as sink:
            os.dup2(sink.fileno(), sys.stdout.fileno())
        return 141  # as a shell reports SIGPIPE


def _run() -> int:
    if sys.argv[1:] and sys.argv[1] in COMMANDS:
        return run_command(sys.argv[1], sys.argv[2:])
    resources = None
    if os.name == "nt":
        from qtop_py import windows

        windows.prepare_process()
    try:
        with RunResources() as resources:
            main(resources)
            return resources.exit_status
    except (InvalidScheduler, NoSchedulerFound, SchedulerNotSpecified) as error:
        for line in scheduler_error_lines(error):
            logger.critical("%s", line)
        message = cli_error_message(error)
        if message:
            sys.stderr.write("%s\n" % message)
        return 1
    except BrokenPipeError:
        raise
    except (OperationalError, OSError) as error:
        report_operational_error(error, debug=bool(getattr(getattr(resources, "options", None), "DEBUG", False)))
        return 1


# Locations fixed for the whole run: launch directory, package/source root and help file.


def apply_strict(args: Any) -> None:
    """--strict turns on the strictest checks together: -S and --strict-parents here; slurm_json and the collector read STRICT."""
    if getattr(args, "STRICT", False):
        args.STRICTCHECK = args.STRICT_PARENTS = True


def _start_view_from_flags(args: Any, dynamic_config: Dict[str, Any]) -> None:
    """--filter, --highlight and --sort start the view as the f, H and s keys leave it: shown, and Esc clears them."""
    for option, key in (("FILTER", "filtering"), ("HIGHLIGHT", "highlight")):
        if getattr(args, option, None) is not None:
            dynamic_config[key] = getattr(args, option)
    if getattr(args, "SORT", None) is not None:
        labels, reverse = args.SORT
        dynamic_config["user_sort"] = [(label, []) for label in labels]
        if reverse:
            dynamic_config["sort_reverse"] = True


def _load_sample(args: Any) -> Tuple[Any, Any]:
    """Apply a --load-sample snapshot and its display options; return what process_args makes of them."""
    if args.BATCH_SYSTEM or args.SOURCEDIR or args.CONFFILE or args.SAMPLE or args.WATCH or args.REPLAY or args.ANONYMIZE:
        raise OperationalError("--load-sample cannot be combined with -b, -s, -f, -L, -w, -R or -A")
    dropped: List[str] = []
    try:
        args.sample_snapshot = sample.load_snapshot(args.load_sample, best_effort=args.BEST_EFFORT, dropped=dropped)
        if args.sample_snapshot["scheduler"] not in discover_qtop_batch_systems():
            raise ValueError("unsupported snapshot scheduler")
        for key in set(sample.DISPLAY_OPTIONS).intersection(args.sample_snapshot["options"]):
            setattr(args, key, args.sample_snapshot["options"][key])
        args, force_names = process_args(args)
    except (OSError, tarfile.TarError, ValueError, TypeError, KeyError) as error:
        hint = "" if args.BEST_EFFORT or not isinstance(error, (ValueError, TypeError, KeyError)) else "; --best-effort shows what can still be read"
        raise OperationalError("Cannot load support snapshot: %s%s" % (error, hint)) from error
    if dropped:
        logger.warning("Best-effort read of %s dropped: %s", args.load_sample, "; ".join(dropped))
        sys.stderr.write(
            "qtop: warning: best effort: %d unreadable parts of the snapshot dropped (%s%s)\n"
            % (len(dropped), visible_text("; ".join(dropped[:3])), "; ..." if len(dropped) > 3 else "")
        )
    return args, force_names


def _parse_run_options(resources: RunResources) -> Tuple[Any, Dict[str, Any]]:
    """Parse and validate the command line, including a --load-sample snapshot's display options."""
    args = resources.options = utils.parse_qtop_cmdline_args()
    if args.version:
        print("qtop current version: " + __version__)
        sys.exit(0)
    if args.support_info:
        from qtop_py.support_info import support_info

        print("\n".join(support_info(discover_qtop_batch_systems())))
        sys.exit(0)
    if args.schema:
        with open(os.path.join(_run_paths().qtoppath, SCHEMA_FILE), encoding="utf-8") as schema:
            print(schema.read(), end="")
        sys.exit(0)
    if args.list_backends:
        print("\n".join(describe_backends(discover_qtop_batch_systems())))
        sys.exit(0)
    apply_strict(args)
    utils.init_logging(args)
    resources.logfile = fileutils.active_log_path()
    dynamic_config: Dict[str, Any] = dict()
    args, dynamic_config["force_names"] = process_args(args)
    require_experimental_opt_in(args)
    if (args.raw_companion or args.masked_traces) and not (args.SAMPLE and args.ANONYMIZE and args.EXPERIMENTAL):
        raise OperationalError("--raw-companion and --masked-traces require -L -A -e")
    if args.REPLAY and args.SAMPLE:
        raise OperationalError("-R cannot be combined with -L")
    if args.BEST_EFFORT and not args.load_sample:
        raise OperationalError("--best-effort applies to --load-sample")
    if args.load_sample:
        args, dynamic_config["force_names"] = _load_sample(args)
    _start_view_from_flags(args, dynamic_config)
    args.names = names.load(args.NAME_MAP, os.path.join(_run_paths().qtoppath, SCHEMA_FILE)) if args.NAME_MAP else {}
    return args, dynamic_config


def _run_paths() -> RunPaths:
    initial_cwd = os.getcwd()
    logger.debug("Initial qtop directory: %s", initial_cwd)
    curpath = os.path.expanduser(initial_cwd)  # where qtop was invoked from
    package_path = os.path.dirname(os.path.realpath(__file__))
    source_path = os.path.dirname(package_path)
    # Source checkouts keep these user-facing files at repository root. Wheels
    # copy them into the package so an installed CLI has the same defaults.
    qtoppath = source_path if os.path.isfile(os.path.join(source_path, QTOPCONF_YAML)) else package_path
    return RunPaths(initial_cwd, curpath, qtoppath, os.path.join(qtoppath, "helpfile.txt"))


def _load_config(args: Any, paths: RunPaths) -> Tuple[Dict[str, Any], Dict[str, str], Dict[str, str]]:
    try:
        return configuration.load_yaml_config(args, paths.qtoppath, paths.curpath, SYSTEMCONFDIR, xdg_path("XDG_CONFIG_HOME", USERPATH))
    except CONFIG_ERRORS as error:
        where = "" if str(error).startswith("line ") else " in %s" % (args.CONFFILE or QTOPCONF_YAML)  # the parser names line and file
        raise OperationalError("Invalid configuration%s: %s" % (where, error or type(error).__name__)) from error


def _prepare_replay(args: Any, paths: RunPaths) -> Optional[Replay]:
    """Return the states -R asks for, or None without -R; exit if there are none."""
    if not args.REPLAY:
        return None
    args.WATCH = 2  # enforce that --watch mode is on, even if not in cmdline switch
    config, _, _ = _load_config(args, paths)
    states, args.REPLAY = pick_frames_to_replay(config["savepath"], args, config)
    if not states:
        logger.critical(REPLAY_OVER)
        raise SystemExit(0)
    return Replay(states)


def _next_frame(
    replay: Optional[Replay], timestr: str, resources: RunResources, args: Any, config: Dict[str, Any], user_to_color: Dict[str, str], backends: Mapping[str, Any], *rest: Any
) -> Tuple[Any, ...]:
    """Collect a frame's snapshot, recording it in watch mode or with --record, or load it from the replay; return as _collect_frame does."""
    if replay is not None:
        snapshot, backend = replay.load(backends, args.ANONYMIZE)
        return snapshot, config, backend, user_to_color, rest[-1]
    began = time.time()
    collected = _collect_frame(resources, args, config, user_to_color, backends, *rest)
    if args.WATCH or args.RECORD:
        live = not (args.SOURCEDIR or args.load_sample or getattr(args, "source_archive", None))
        reference = dict({"observed_utc": observed_utc(resources.observation, began)} if live else {}, anonymized=bool(args.ANONYMIZE))
        record_state(resources, collected[0], collected[2].get_mnemonic(), config["savepath"], timestr, reference)
    return collected


def _capture_terminal(replay: Optional[Replay]) -> Any:
    terminal = terminal_io.capture_terminal()
    return terminal if replay is None else replay.at_recorded_time(terminal)


def _print_file(path: str, stdout: Any, clear: bool = False) -> None:
    """Copy a rendered file to the terminal, clearing the screen first if asked."""
    if os.name == "nt":
        from qtop_py import windows

        windows.print_file(path, stdout, clear)
        return
    for command in ([["/usr/bin/clear"]] if clear else []) + [["/bin/cat", path]]:
        subprocess.call(command, stdout=stdout, stderr=stdout)  # nosec B603 # nosemgrep - fixed argv


def _show_page(display: Any, replay: Optional[Replay], timestr: str, shown_fp: str, viewport: Viewport, stdout: Any) -> None:
    """Clear the screen and show the viewport's part of the rendered frame."""
    page = display.show_part_view(timestr, file=shown_fp, x=viewport.v_start, y=viewport.v_term_size)
    logger.debug("Shown file in main loop: %s", shown_fp)
    try:
        _print_file(page, stdout, clear=True)
    finally:
        os.unlink(page)
    if replay is not None:
        write_notice(replay.notice(), viewport)


def _write_metrics(args: Any, snapshot: Any, backend: Any) -> None:
    if args.METRICS_OUT and not args.REPLAY:  # past states are not current metrics
        from qtop_py import metrics

        metrics.write_textfile(metrics.render(snapshot.to_cluster_state(), backend, users=args.METRICS_USERS, names=args.names), args.METRICS_OUT)


def _publish_totals(args: Any, snapshot: Any, backend: Any, web: Web) -> None:
    if args.WEB and not args.REPLAY:  # past states are not current totals
        from qtop_py import checks, metrics

        state = snapshot.to_cluster_state()
        web.publish("/summary.json", "application/json", json.dumps(checks.summary(state, backend)).encode("utf-8"))
        web.publish("/metrics", "text/plain; version=0.0.4; charset=utf-8", metrics.render(state, backend, users=args.METRICS_USERS, names=args.names).encode("utf-8"))


def _print_json(args: Any, snapshot: Any, backend: Any, stdout: Any) -> None:
    if args.JSON:
        from qtop_py.metrics import node_tier

        state = snapshot.printed(lambda node: node_tier(node, backend))
        stdout.write(json.dumps(names.rename(state, args.names) if args.names else state) + "\n")
        stdout.flush()


def _print_check(args: Any, snapshot: Any, backend: Any, resources: RunResources) -> None:
    if args.CHECK:
        from qtop_py.checks import CHECKS

        text, resources.exit_status = CHECKS[args.CHECK](snapshot.to_cluster_state(), backend)
        resources.stdout.write(text + "\n")
        resources.stdout.flush()


def _start_web(args: Any, web: Web, config: Dict[str, Any]) -> None:
    if not args.WEB or web.started:
        return
    web.host = config.get("experimental_web_host", "127.0.0.1")
    web.port = int(config.get("experimental_web_port", 8080))
    web.public = switch(config.get("experimental_web_public", False), "experimental_web_public")
    web.start()
    logger.warning("Experimental web interface at http://%s:%s (no authentication or TLS).", web.host, web.port)
    if not (web.public or is_loopback(web.host)):
        reach = "qtop: the experimental web view on %s:%s has no login: whoever can reach it sees users, jobs and nodes" % (web.host, web.port)
        print(reach + " (experimental_web_public: True hides them)", file=sys.stderr)


def main(resources: RunResources) -> None:
    """Run qtop: collect, render and, in watch mode, repeat until quit."""
    args, dynamic_config = _parse_run_options(resources)
    args._input_progress = fileutils.StartupProgress(sys.stderr)

    available_batch_systems = discover_qtop_batch_systems()

    stdout = resources.stdout

    keyboard = terminal_io.keyboard_input(sys.stdin)
    viewport = Viewport()  # controls the part of the qtop matrix shown on screen
    max_line_len = 0

    check_python_version()
    paths = _run_paths()
    SAMPLE_FILENAME = "qtop_sample_${USER}%(datetime)s.tar"
    SAMPLE_FILENAME = "qtop_sample_anonymous%(datetime)s.tar" if args.ANONYMIZE else os.path.expandvars(SAMPLE_FILENAME)
    replay = _prepare_replay(args, paths)

    model = None
    web = resources.web = Web(paths.initial_cwd, schema=os.path.join(paths.qtoppath, SCHEMA_FILE))
    with terminal_io.raw_mode(sys.stdin, args) as (old_attrs, new_attrs):  # single-key input; the menus switch back to old_attrs
        try:
            while True:
                config, user_to_color, nodestate_to_color = _load_config(args, paths)
                _start_web(args, web, config)
                savepath = config["savepath"]
                timestr = time.strftime("%Y%m%dT%H%M%S")
                args = init_dirs(args, savepath)

                viewport.set_term_size(*((500, 9999) if args.LESS else terminal_io.calculate_term_size(config, FALLBACK_TERMSIZE, viewport)))
                with resources.frame(savepath, timestr) as output_fp:
                    try:
                        snapshot, config, backend, user_to_color, SAMPLE_FILENAME = _next_frame(
                            replay, timestr, resources, args, config, user_to_color, available_batch_systems, savepath, paths, SAMPLE_FILENAME
                        )
                    finally:
                        args._input_progress.finish()
                    MVU_export_snapshot(snapshot, args, savepath, timestr, web)
                    _print_json(args, snapshot, backend, stdout)
                    _print_check(args, snapshot, backend, resources)
                    _write_metrics(args, snapshot, backend)
                    _publish_totals(args, snapshot, backend, web)
                    if model is None:
                        model = MVU_Model(config, args, viewport, display_overrides=dynamic_config, package_path=paths.qtoppath, help_file=paths.help_fp)
                    model, _ = MVU_update(model, "snapshot", (snapshot, config, args, backend, user_to_color, nodestate_to_color))
                    model, _ = MVU_update(model, "terminal", _capture_terminal(replay))
                    view_data = MVU_query(model)
                    cluster = view_data.cluster
                    MVU_resolve_user_details(view_data.model, view_data.occupancy)
                    display = MVU_view(view_data, savepath, SAMPLE_FILENAME, resources.logfile)

                view_data.model.viewport.max_height, max_line_len = get_output_size(max_line_len, output_fp, term_columns=viewport.h_term_size if args.WATCH else 0)
                model, _ = MVU_update(model, "layout", view_data.model.viewport)
                viewport = model.viewport

                if args.ONLYSAVETOFILE:  # no display of qtop output, will exit
                    break
                if not args.WATCH:  # one-off display of qtop output, will exit afterwards (no --watch cmdline switch)
                    _print_file(output_fp, stdout)  # not clearing the screen beforehand is the intended behaviour here
                    break
                # --watch
                shown_fp = paths.help_fp if dynamic_config.get("show_help") else output_fp
                _show_page(display, replay, timestr, shown_fp, viewport, stdout)

                read_char = terminal_io.wait_for_keypress_or_autorefresh(viewport, config, FALLBACK_TERMSIZE, int(args.WATCH) or KEYPRESS_TIMEOUT, keyboard)
                if replay is not None and not replay.key(read_char):
                    logger.critical(REPLAY_OVER)
                    break
                model, effects = MVU_update(model, read_char)
                viewport, dynamic_config = model.viewport, model.display_overrides
                MVU_effects(model, effects, cluster, old_attrs, new_attrs, keyboard, paths.help_fp if dynamic_config.get("show_help") else output_fp)

                os.chdir(paths.qtoppath)
                resources.discard_frame()
                fileutils.deprecate_old_output_files(config)

        except (KeyboardInterrupt, EOFError):
            if not (args.SAMPLE and args.ANONYMIZE):
                print("\nExiting. Thank you for ...watching ;)\n")
            raise SystemExit(0) from None


if __name__ == "__main__":
    sys.exit(cli_main())
