## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Terminal presentation of an explicit MVU view_data.

Map, in file order:
- label_group_colors, user_accounts_header, summary_count_colours, accelerator_lines: helpers.
- TextDisplay: the sections in display order (display_selected_sections): the watch keys
  and state lines, the job accounting summary, worker-node occupancy (display_wns_occupancy,
  display_matrix, print_core_lines, display_wnid_lines), accelerators, backend messages,
  the legend and the user accounts table (display_user_accounts_pool_mappings,
  display_account_*); matrix transposition and separators at the end.
- MVU_view: the entry point, view data in, printed sections out.
"""

import logging
import os
import re
import tempfile
from collections import Counter, OrderedDict
from functools import lru_cache, partial
from itertools import groupby, islice, zip_longest
from operator import itemgetter
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple, overload

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_state_types import Config
    from qtop_py.mvu import TerminalInfo

from qtop_py import __version__, utils
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.constants import DEFAULT_USER_ACCOUNTS_HEADER, DEFAULT_USER_ID_RANKING
from qtop_py.core_safety import visible_text
from qtop_py.mvu import MVU_compress_colored_line as compress_colored_line
from qtop_py.mvu import MVU_gauge_core_vectors as gauge_core_vectors
from qtop_py.mvu import MVU_queue_layout
from qtop_py.mvu_query import WNOccupancy
from qtop_py.schedulers import resources
from qtop_py.ui.query import describe_rules, describe_sort
from qtop_py.ui.terminal import capture_terminal
from qtop_py.ui.viewport import terminal_rows
from qtop_py.user_details import user_detail_option

logger = logging.getLogger(__name__)

# Accounts-table state columns when accounts_states is unset: jobs >= R + Q + O(ther), as the Summary's Total=R+Q+Other.
DEFAULT_ACCOUNT_STATES: "Final" = ("running_of_user", "queued_of_user", "other_of_user")
# Named worker-node labels change colour per name group, and at least every this many nodes within one (#197).
LABEL_GROUP_SIZE: "Final" = 5
# Vertical separators (vertical_separator_every_X_columns) are drawn in this colour in every matrix line.
SEPARATOR_COLOR: "Final" = "Gray_D"


def label_group_colors(hosts: Sequence[str], colors: Sequence[str], group_size: int = LABEL_GROUP_SIZE) -> List[str]:
    """Return one label colour per host, alternating at each name group or every group_size hosts within one.

    Hosts whose names differ only in their digits (wn01, wn02; c1.site, c2.site) form a group.
    """
    result: List[str] = []
    previous_key = None
    run = index = 0
    for host in hosts:
        key = re.sub(r"[0-9]+", "#", host)
        if result and (key != previous_key or run == group_size):
            index += 1
            run = 0
        previous_key = key
        run += 1
        result.append(colors[index % len(colors)])
    return result


def user_accounts_header(config: "Config") -> str:
    """Expand user_accounts_header; {ranking} becomes the active user_id_ranking. Plain replace: no format-string evaluation."""
    USER_ACCOUNTS_HEADER: Optional[str] = config.get("user_accounts_header")
    if USER_ACCOUNTS_HEADER is None:
        USER_ACCOUNTS_HEADER = DEFAULT_USER_ACCOUNTS_HEADER
    USER_ID_RANKING = config.get("user_id_ranking") or DEFAULT_USER_ID_RANKING
    return visible_text(USER_ACCOUNTS_HEADER.replace("{ranking}", ", ".join(USER_ID_RANKING)), escape_backslashes=False)


REVERSE: "Final" = "\033[7m%s\033[0m"
COUNT_KEYS: "Final" = ("total", "running_of_user", "queued_of_user", "other_of_user")  # the Summary colour slots
SUMMARY_COLOUR: "Final" = "Cyan_L"  # the word Summary, and the otherwise uncoloured text of the Summary and Totals lines


def summary_count_colours(config: "Config", wide_colours: Optional[bool] = None) -> Tuple[str, ...]:
    """Return the Total, R, Q and Other colours: summary_colours, or blue, green, orange and yellow backgrounds.

    Orange needs 256 colours (TERM *256color, or COLORTERM set); elsewhere, e.g. the Linux console, Q falls back to red.
    """
    if config.get("summary_colours"):
        return tuple(config["summary_colours"])
    wide = capture_terminal().wide_colours if wide_colours is None else wide_colours
    return ("WhiteOnBlue", "BlackOnGreen", "BlackOnOrange256" if wide else "WhiteOnRed", "BlackOnGold")


WATCH_KEYS: "Final[Tuple[Tuple[str, str], ...]]" = (
    ("q", "quit"),
    ("?", "help"),
    ("p/P", "palette +/-"),
    ("t", "transpose"),
    ("H", "highlight"),
    ("f", "filter"),
    ("s", "sort"),
)
WATCH_MORE_KEYS: "Final[Tuple[Tuple[str, str], ...]]" = (
    ("Q", "queue layout"),
    ("1,2,3,4", "sections"),
    ("hjkl/arrows", "scroll"),
    ("/ n N", "search"),
    ("Esc", "clear filter"),
    (":line", "jump"),
    ("g/G", "top/bottom"),
)
WATCH_KEYS_TEXT: "Final" = "Keys: " + ",\n      ".join(", ".join("%s %s" % pair for pair in group) for group in (WATCH_KEYS, WATCH_MORE_KEYS))
BOLD: "Final" = "\033[1m%s\033[0m"


def accelerator_lines(display: Any) -> List[str]:
    """The backend's accelerators-by-node lines for a display, or none when accelerator_map is off."""
    if display.config.get("accelerator_map", "off") == "off":
        return []
    nodes = getattr(display.cluster, "worker_nodes", [])
    return resources.messages("accelerators", nodes, display.config) + list(display.MVU_model.backend.display_messages("accelerators", display.snapshot, nodes, display.config))


class TextDisplay(object):
    """Render a frame's four numbered sections and qtop notes."""

    def __init__(self, snapshot: Any, config: "Config", viewport: Any, wns_occupancy: Any, cluster: Any, args: Any, MVU_model: Any) -> None:
        self.MVU_model = MVU_model
        self.cluster = cluster
        self.snapshot = snapshot
        self.viewport = viewport
        self.config = config
        self.wns_occupancy = wns_occupancy
        self.args = args
        # A run's escape sequence depends only on (text, colour) within a frame: compute each pair once.
        self._cell_text = lru_cache(maxsize=None)(lambda text, color: MVU_model.MVU_colorize(text, color_func=color))

    def watch_keys_line(self) -> str:
        """Return the watch keys line: yellow, its keys in the light blue of the line above; bold, keys underlined, without colour."""
        key: Callable[[str], str]
        text: Callable[[str], str]
        if self.args.COLOR == "ON":
            key, text = (lambda s: self.MVU_model.MVU_colorize(s, "Blue_L")), (lambda s: self.MVU_model.MVU_colorize(s, "Yellow"))
        else:
            key, text = "\033[4m%s\033[24m".__mod__, str
        line = text("Keys: ") + text(",\n      ").join(text(", ").join(key(name) + text(" " + label) for name, label in group) for group in (WATCH_KEYS, WATCH_MORE_KEYS))
        return line if self.args.COLOR == "ON" else BOLD % line

    def _toggled(self, key: str, default: bool) -> bool:
        """Return a watch-mode toggle (keys 1-4), else the command-line value."""
        return bool(getattr(self.MVU_model, "display_overrides", {}).get(key, getattr(self.args, key, default)))

    def display_selected_sections(self, _savepath: str, SAMPLE_FILENAME: str, QTOP_LOGFILE: Optional[str]) -> None:
        """Print the sections listed in user_display_parts, minus those disabled with -1, -2 or -3."""
        sections_off = {idx: self._toggled("sect_%d_off" % idx, False) for idx in (1, 2, 3)}  # -1, -2, -3, or keys 1-3
        self._accelerators_shown = False  # set when the node matrix shows them (accelerator_map)
        display_parts: Dict[str, Tuple[Callable[..., Any], Tuple[Any, ...]]] = {
            "job_accounting_summary": (self.display_job_accounting_summary, (self.cluster, self.snapshot)),
            "workernodes_matrix": (self.display_wns_occupancy, (self.wns_occupancy, self.cluster)),
            "user_accounts_pool_mappings": (self.display_user_accounts_pool_mappings, (self.wns_occupancy,)),
        }

        if self.args.WATCH:
            print("\033c", end=" ")  # comma is to avoid losing the whole first line. An empty char still remains, though.

        parts = self.config["user_display_parts"]
        if self.args.WATCH and all(part != "job_accounting_summary" or sections_off[idx] for idx, part in enumerate(parts, 1)):
            print(self.watch_keys_line())  # the summary, which normally carries it, is hidden
        for idx, part in enumerate(parts, 1):
            display_func, opts = display_parts[part][0], display_parts[part][1]
            display_func(*opts) if not sections_off[idx] else None

        if self._toggled("SHOW_ACCOUNT_TOTALS", True):
            self.display_account_totals()
        self.display_backend_messages()

        if not self.args.ANONYMIZE and QTOP_LOGFILE:
            print("\nLog file created in %s" % os.path.expandvars(QTOP_LOGFILE))
        if self.args.STRICTCHECK:
            message = self.wns_occupancy.MVU_check_jobs(self.cluster)
            if message:
                print(message)

    def view_state_line(self) -> str:
        """Name the active filter, sort and highlight, so a narrowed view never passes for the whole cluster."""
        overrides = self.MVU_model.display_overrides
        # the sort chosen with s, < > I or --sort; the configured default sort applies quietly, to remapped matrices only
        sort = describe_sort([label for label, _ in overrides.get("user_sort") or ()], overrides.get("sort_reverse", False))
        parts = [
            (name, text)
            for name, text in (
                ("filter", describe_rules(overrides.get("filtering", self.config.get("filtering")) or ())),
                ("sort", sort),
                ("highlight", describe_rules(overrides.get("highlight", self.config.get("highlight")) or ())),
            )
            if text
        ]
        clearable = bool(parts)
        poll = getattr(self.args, "_poll_interval", 0)
        if poll:  # a polling policy is in force: say why the numbers change only so often
            parts.append(("poll", "every %gs" % poll))
        if not parts:
            return ""
        shown = "  ".join("%s %s" % (self.MVU_model.MVU_colorize(name + ":", "Gray_D"), visible_text(text)) for name, text in parts)
        return shown + (self.MVU_model.MVU_colorize("  (Esc clears)", "Gray_D") if self.args.WATCH and clearable else "")

    def _queue_entry(self, name: str, queue: Any) -> str:
        label = self.MVU_model.MVU_colorize(name, color_func=self.MVU_model.queue_to_color.get(name, ""))
        star = self.MVU_model.MVU_colorize("*", "Red_L") if self.MVU_model.backend.queue_is_blocked(queue.state) else ""
        counts = [queue.run, queue.queued]
        running, queued = self.count_cells(["running_of_user", "queued_of_user"], counts) if self.args.COLOR == "ON" else map(str, counts)
        return "%s%s: %s %s| " % (label, star, running, "+ " + queued + " " if str(queue.queued) != "0" else "")

    def _print_queue_totals(self, queues: Mapping[str, Any], snapshot: Any) -> None:
        """Print the Queueing line, in the layout that the Q key and the options select."""
        layout = MVU_queue_layout(self.MVU_model, queues)
        if layout == "hidden":  # Q's last step: no Queueing line and no blocked-queue legend
            return
        heading = self.MVU_model.MVU_colorize("Queueing", "Cyan_L") + " :"
        note = self.MVU_model.MVU_colorize("* implies blocked", "Red") + self.MVU_model.backend.blocked_queue_note
        if layout == "expanded":
            print(heading)
            self.display_expanded_queues(queues, snapshot)
            print(note + "\n")
            return
        line = heading + " " + "".join(self._queue_entry(name, queue) for name, queue in queues.items())
        if layout == "clipped":
            line = next(terminal_rows([line], self.viewport.h_term_size)).rstrip("\n") if self.viewport else line
            line += "\n"
        print(line + note + "\n")

    def display_job_accounting_summary(self, cluster: Any, snapshot: Any) -> None:
        """Displays qtop's first section."""
        queues = cluster.queues_dict

        if cluster.remap:
            logger.info("Remapping WN names and retrying heuristics")

        ansi_delete_char = "\015"  # this removes the first ever character (space) appearing in the output
        print(
            "%(del)s%(name)s \nv%(version)s ## For feedback and updates, see: %(link)s"
            % {
                "name": self.MVU_model.backend.classic_report_name
                if self.args.CLASSIC
                else self.MVU_model.MVU_colorize("./qtop.py     ## Queueing System report tool. Press ? for help", "Cyan_L"),
                "del": ansi_delete_char,
                "link": self.MVU_model.MVU_colorize("https://github.com/qtop/qtop", "Cyan_L"),
                "version": __version__,
            }
        )
        if self.MVU_model.backend.is_simulated:
            msg = "This data is simulated. As soon as you connect to one of the supported scheduling systems,\nyou will see live data from your cluster. Press q to Quit."
            print(self.MVU_model.MVU_colorize(msg, "Blue_L"))

        if self.args.WATCH:  # any scheduler, not just the demo
            print(self.watch_keys_line())
        else:
            print("Please try it with watch: qtop -s <SOURCEDIR> -w [<every_nr_of_sec>]")  # the command, not a file path
        view_state = self.view_state_line()
        if view_state:
            print(view_state)
        print(
            self.MVU_model.MVU_colorize("===> ", "Gray_D")
            + self.MVU_model.MVU_colorize("1. Job accounting summary", "White")
            + self.MVU_model.MVU_colorize(" <=== ", "Gray_D")
            + self.MVU_model.MVU_colorize(self.terminal().frame_time, "White")
        )

        summary_states = self.state_columns("summary_states")
        job_states = [job.job_state for job in snapshot.jobs_dict.values()] if snapshot is not None else []
        totals = WNOccupancy.job_state_totals(job_states, self.config.get("state_abbreviations", {}).get(self.MVU_model.scheduler, {}))
        if summary_states is None and queues:  # scheduler-reported R and Q; Other is the rest of the job list
            running, queued = int(cluster.total_running_jobs), int(cluster.total_queued_jobs)  # PBS's qstat -q also counts W and H jobs as queued
            job_counts, job_labels = [running, queued, max(len(job_states) - running - queued, 0)], ["R", "Q", "Other"]
            job_keys = ["running_of_user", "queued_of_user", "other_of_user"]
        else:  # summary_states, or no queue totals to report (e.g. an empty qstat -q): count the job list
            summary_states = summary_states or [("running_of_user", "R"), ("queued_of_user", "Q"), ("other_of_user", "Other")]
            totals["other_of_user"] = len(job_states) - sum(totals.get(key, 0) for key, _ in summary_states if key != "other_of_user")
            job_counts, job_labels = [totals.get(key, 0) for key, _ in summary_states], [label for _, label in summary_states]
            job_keys = [key for key, _ in summary_states]
        job_counts, job_labels = [sum(job_counts)] + job_counts, ["Total"] + job_labels
        shown = self.count_cells(["total"] + job_keys, job_counts)
        paint = self.summary_text  # the uncoloured text takes the colour of the word Summary
        print(
            (
                "%(Summary)s"
                + paint("  : Total:")
                + "%(total_nodes)s"
                + paint(" Up:")
                + "%(online_nodes)s"
                + paint(" Free:")
                + "%(available_nodes)s "
                + "%(Nodes)s"
                + paint(" | ")
                + "%(working_cores)s"
                + paint("/")
                + "%(total_cores)s %(Cores)s"
                + paint(" |   ")
                + "%(job_counts)s %(jobs)s"
                + paint(" (%(job_labels)s)")
                + " %(reported_by)s"
            )
            % {
                "Summary": self.MVU_model.MVU_colorize("Summary", SUMMARY_COLOUR),
                "total_nodes": self.MVU_model.MVU_colorize(str(cluster.total_wn), "Red_L"),
                "online_nodes": self.MVU_model.MVU_colorize(str(cluster.total_wn - cluster.offdown_nodes), "Red_L"),
                "available_nodes": self.MVU_model.MVU_colorize(str(cluster.available_wn), "Red_L"),
                "Nodes": self.MVU_model.MVU_colorize("Nodes", "Red_L"),
                "working_cores": self.MVU_model.MVU_colorize(str(cluster.working_cores), "Green_L"),
                "total_cores": self.MVU_model.MVU_colorize(str(cluster.total_cores), "Green_L"),
                "Cores": self.MVU_model.MVU_colorize("cpus", "Green_L"),
                "job_counts": shown[0] + paint("=") + paint("+").join(shown[1:]),
                "job_labels": job_labels[0] + "=" + "+".join(job_labels[1:]),
                "jobs": self.MVU_model.MVU_colorize("jobs", "Blue_L"),
                "reported_by": self.MVU_model.backend.classic_job_count_source if self.args.CLASSIC else "",
            }
        )

        self._print_queue_totals(queues, snapshot)
        if getattr(self.args, "SHOW_QUEUE_NODES", False):
            from qtop_py.core_queue_nodes import queue_node_counts

            try:
                counts = queue_node_counts(snapshot.worker_nodes, list(snapshot.queues_dict), self.MVU_model.backend, self.config.get("experimental_queue_nodes"))
            except ValueError as error:
                print("Queue nodes unavailable: %s" % error)
            else:
                print("Queue nodes (experimental, idle/total): " + " | ".join("%s: %s/%s" % tuple("?" if value is None else value for value in row) for row in counts))

    def display_wns_occupancy(self, wns_occupancy: Any, cluster: Any) -> None:
        """Displays qtop's second section, the main worker node matrices."""
        node_column_start = self.wns_occupancy.node_column_start
        node_column_stop = self.wns_occupancy.node_column_stop

        self.display_basic_legend()
        placement = self.config.get("accelerator_map", "off")
        if placement == "before":
            self.display_accelerators()
        self.display_matrix(wns_occupancy, node_column_start, node_column_stop)
        # the transposed matrix is one continuous block, doesn't make sense to break into more matrices
        if not self.MVU_model.display_overrides.get("transpose_wn_matrices", self.config["transpose_wn_matrices"]):
            self.display_remaining_matrices(wns_occupancy, node_column_start, node_column_stop)
        if placement == "after":
            self.display_accelerators()

    def display_accelerators(self) -> None:
        """Print the accelerators' job IDs by node next to the matrix (accelerator_map: before or after; off by default)."""
        lines = accelerator_lines(self)
        self._accelerators_shown = True
        if lines:
            print("\n".join(lines))

    def display_backend_messages(self) -> None:
        """Print the backend's and qtop's notes, if any, under qtop notes."""
        backend = self.MVU_model.backend
        nodes = getattr(self.cluster, "worker_nodes", [])
        sections = ("snapshot", "accounting", "placement", "resources")
        lines = [line for section in sections for line in resources.messages(section, nodes, self.config) + backend.display_messages(section, self.snapshot, nodes, self.config)]
        if self.config.get("experimental_hardware_map"):
            from qtop_py import hwmap

            lines.extend(hwmap.notes(nodes, str(self.config["experimental_hardware_map"]), backend.node_state_marker))
        if not getattr(self, "_accelerators_shown", False):  # no node matrix (-2): keep them with the notes
            lines.extend(accelerator_lines(self))
        if hasattr(self.snapshot, "_collection_age"):
            lines.insert(
                0,
                "INFO: Last successful collection completed %.1fs ago; collection span %.1fs. Separate responses are not globally atomic."
                % (self.snapshot._collection_age, self.snapshot._collection_span),
            )
            if self.snapshot._collection_error:
                lines.insert(0, "WARNING: Collection failed; displaying stale data. " + visible_text(self.snapshot._collection_error))
        if lines:
            print("qtop notes:")
            print("\n".join(lines))
            print()

    def column_order(self) -> List[str]:
        """Return the matrix columns in order; a site's own rows and gpu_map go before core_map unless the configuration places them."""
        order = list(self.config["occupancy_column_order"])
        scheduler = self.MVU_model.scheduler
        rows = [row for part in self.config["workernodes_matrix"] for row in part.values() if row.get("yaml_key")]
        found = [row["label"] for row in rows if scheduler in yaml_parser.fix_config_list(row.get("systems", [scheduler]))]
        found += ["gpu_map"] if getattr(self.wns_occupancy, "gpu_user_map", None) else []
        place = order.index("core_map") if "core_map" in order else len(order)
        order[place:place] = [name for name in found if name not in order]
        return order

    def display_basic_legend(self) -> None:
        """Displays the Worker Nodes occupancy label plus columns explanation."""
        if self.MVU_model.display_overrides.get("transpose_wn_matrices", self.config["transpose_wn_matrices"]):
            note = "/".join(self.column_order())
        else:
            note = "you can read vertically the node IDs"

        print(
            self.MVU_model.MVU_colorize("===> ", "Gray_D")
            + self.MVU_model.MVU_colorize("2. Worker Nodes occupancy", "White")
            + self.MVU_model.MVU_colorize(" <=== ", "Gray_D")
            + self.MVU_model.MVU_colorize("(%s)", "Gray_D") % note
        )

    def display_user_accounts_pool_mappings(self, wns_occupancy: Any) -> None:
        """Displays qtop's third section."""
        try:
            account_jobs_table = self.wns_occupancy.account_jobs_table
            user_color_patterns = self.wns_occupancy.user_color_patterns
        except KeyError:
            account_jobs_table = []  # empty, like the former dict()
            user_color_patterns = dict()

        detail_of_name = self.MVU_model.user_details.get("names", {})
        group_of_name = self.MVU_model.user_details.get("groups")
        print(
            self.MVU_model.MVU_colorize("\n===> ", "Gray_D")
            + self.MVU_model.MVU_colorize("3. User accounts and pool mappings", "White")
            + self.MVU_model.MVU_colorize(" <=== ", "Gray_d")
            + self.MVU_model.MVU_colorize(
                self.MVU_model.backend.classic_account_note if self.args.CLASSIC else user_accounts_header(self.MVU_model.config),
                "Gray_D",
            )
        )

        width = self.account_width(account_jobs_table)
        self.display_account_table_header(width)
        for line in account_jobs_table:
            uid = line[0]
            userid_pat = user_color_patterns[str(uid)]
            self.display_account_jobs_line(line, userid_pat, detail_of_name, group_of_name, account_width=width)

    @staticmethod
    def account_width(account_jobs_table: Sequence[Sequence[Any]]) -> int:
        """Return the unix account column width: 18, or the longest account name, which is never cut."""
        return max([18] + [len(str(line[4])) for line in account_jobs_table])

    def display_account_table_header(self, account_width: int = 18) -> None:
        """Print the shared column labels for account rows and independent totals."""
        if user_detail_option(self.args, "SHOW_GROUPS"):
            detail_header = "GECOS field              | primary group        |"
        else:
            detail_header = "Grid certificate DN (info only available under elevated privileges)" if self.args.CLASSIC else "      GECOS field or Grid certificate DN |"
        labels = [label for _, label in self.state_columns("accounts_states", DEFAULT_ACCOUNT_STATES)]
        print("[id] %s|jobs >=%s | nodes | %s" % ("unix account".ljust(account_width), " + ".join(label.rjust(4) for label in labels), detail_header))

    def display_account_totals(self) -> None:
        """Display section four independently of the per-user accounts section."""
        totals = self.account_jobs_totals(self.wns_occupancy.account_jobs_table, self.wns_occupancy.nodes_in_use)
        if totals:
            print(self.MVU_model.MVU_colorize("\n===> 4. Account totals <===", "White"))
            width = self.account_width(self.wns_occupancy.account_jobs_table)
            self.display_account_table_header(width)
            groups: Optional[Dict[str, str]] = {} if user_detail_option(self.args, "SHOW_GROUPS") else None
            self.display_account_jobs_line(totals, "account_not_colored", {}, groups, highlight=True, account_width=width)

    @staticmethod
    def account_jobs_totals(account_jobs_table: Sequence[Sequence[Any]], nodes_in_use: int) -> Optional[List[Any]]:
        """Return the per-state job totals over all accounts, or None if there are no accounts.

        nodes_in_use is the number of distinct nodes running any account's job, not the sum of per-user node counts.
        """
        if not account_jobs_table:
            return None

        state_totals: Dict[str, int] = {}
        for line in account_jobs_table:
            for state_key, count in TextDisplay.row_state_counts(line).items():
                state_totals[state_key] = state_totals.get(state_key, 0) + int(count)
        return [
            "T",
            sum(int(line[1]) for line in account_jobs_table),
            sum(int(line[2]) for line in account_jobs_table),
            sum(int(line[3]) for line in account_jobs_table),
            "Totals",
            nodes_in_use,
            state_totals,
        ]

    @staticmethod
    def row_state_counts(line: Sequence[Any]) -> Dict[str, Any]:
        """Per-state job counts of an accounts row; rows without them (six fields) carry only R and Q."""
        return dict(line[6]) if len(line) > 6 else {"running_of_user": line[1], "queued_of_user": line[2]}

    @overload
    def state_columns(self, config_key: str) -> Optional[List[Tuple[str, str]]]: ...

    @overload
    def state_columns(self, config_key: str, default: Sequence[Any]) -> List[Tuple[str, str]]: ...

    def state_columns(self, config_key: str, default: Optional[Sequence[Any]] = None) -> Optional[List[Tuple[str, str]]]:
        """Return (state key, label) pairs from accounts_states or summary_states.

        An entry is a state key or a {state_key: label} mapping; the default label is the key's first letter, uppercased.
        other_of_user counts jobs in no listed state.
        """
        entries = self.config.get(config_key) or default
        if entries is None:
            return None
        columns = []
        for entry in entries:
            key, label = next(iter(entry.items())) if isinstance(entry, dict) else (entry, None)
            columns.append((key, str(label) if label else ("O" if key == "other_of_user" else key[0].upper())))
        return columns

    def display_expanded_queues(self, queues: Mapping[str, Any], snapshot: Any) -> None:
        """Print one aligned queue per line as Total=R+Q+Other, in the Summary colours; Other is the queue's remaining listed jobs."""
        jobs = snapshot.jobs_dict.values() if snapshot is not None else ()
        listed = Counter(job.job_queue for job in jobs)  # Other: the queue's listed jobs beyond its R and Q (PBS counts W and H as Q)
        rows = [(name, queue, [int(queue.run or 0), int(queue.queued or 0)]) for name, queue in queues.items()]
        rows = [(name, queue, counts + [max(listed[name] - sum(counts), 0)]) for name, queue, counts in rows]
        rows = [(name, queue, [sum(counts)] + counts) for name, queue, counts in rows]
        name_width = max([len(name) for name in queues] + [len("queue")])
        widths = [max([len(str(counts[index])) for _, _, counts in rows] + [len(label)]) for index, label in enumerate(("Total", "R", "Q", "Other"))]
        print("  %s    %s" % (" " * name_width, "   ".join(label.rjust(width) for label, width in zip(("Total", "R", "Q", "Other"), widths))))
        for name, queue, counts in rows:
            star = self.MVU_model.MVU_colorize("*", "Red_L") if self.MVU_model.backend.queue_is_blocked(queue.state) else " "
            cells = [" " * (width - len(str(count))) + cell for width, count, cell in zip(widths, counts, self.count_cells(COUNT_KEYS, counts))]
            label = self.MVU_model.MVU_colorize(name, color_func=self.MVU_model.queue_to_color.get(name, ""))
            print("  %s%s%s : %s = %s + %s + %s" % (label, star, " " * (name_width - len(name)), *cells))

    def terminal(self) -> "TerminalInfo":
        """Return the frame's captured time and terminal facts; models built outside the main loop read them now."""
        return getattr(self.MVU_model, "terminal", None) or capture_terminal()

    def summary_text(self, text: str) -> str:
        """Paint text in the colour of the word Summary (plain unless -c ON)."""
        return str(self.MVU_model.MVU_colorize(text, SUMMARY_COLOUR))

    def count_cells(self, keys: Sequence[str], counts: Sequence[Any]) -> List[str]:
        """Paint job counts in the Summary colours: Total, R, Q and Other by state key, other states by position."""
        terminal = self.terminal()
        colours = summary_count_colours(self.config, terminal.wide_colours)
        if self.args.COLOR == "OFF" and terminal.is_tty:  # monochrome on a terminal: reverse video
            return [REVERSE % count for count in counts]
        slots = [COUNT_KEYS.index(key) if key in COUNT_KEYS else index for index, key in enumerate(keys)]
        return [self.MVU_model.MVU_colorize(str(count), colours[slot % len(colours)]) for slot, count in zip(slots, counts)]  # plain unless -c ON

    def display_account_jobs_line(
        self,
        line: Sequence[Any],
        userid_pat: str,
        detail_of_name: Mapping[str, str],
        group_of_name: Optional[Mapping[str, str]] = None,
        highlight: bool = False,
        account_width: int = 18,
    ) -> None:
        """Print one account's row of the user accounts table.

        highlight marks the totals row: its counts take the Summary colours and its other text the colour of the word Summary.
        """
        uid, runningjobs, queuedjobs, alljobs, user, num_of_nodes = line[:6]
        state_columns = self.state_columns("accounts_states", DEFAULT_ACCOUNT_STATES)
        counts = self.row_state_counts(line)
        counts["other_of_user"] = int(alljobs) - sum(int(counts.get(key, 0)) for key, _ in state_columns if key != "other_of_user")

        if highlight:
            conditional_width = len(self.summary_text(""))

            def paint(text: Any) -> Any:
                return self.summary_text(str(text))

        else:
            if self.args.COLOR == "OFF" or userid_pat == "account_not_colored" or self.MVU_model.user_to_color.get(userid_pat) == "reset":
                conditional_width = 0
                userid_pat = "account_not_colored"
            else:
                conditional_width = len(self.MVU_model.MVU_colorize("", pattern=userid_pat))

            def paint(text: Any) -> Any:
                return self.MVU_model.MVU_colorize(text, pattern=userid_pat)

        detail_width = 25 if group_of_name is not None else 40
        group_column = "{sep} {group:<{width20}} " if group_of_name is not None else ""
        values = [alljobs] + [counts.get(key, 0) for key, _ in state_columns]
        keys = ["total"] + [key for key, _ in state_columns]
        cells = [paint(str(value)) for value in values]
        if highlight:
            cells = self.count_cells(keys, values)
        else:
            for index, key in enumerate(keys):
                if key in ("total", "running_of_user", "queued_of_user") and self.args.COLOR == "ON":
                    cells[index] = self.count_cells([key], [values[index]])[0]
        cells = [" " * (4 - len(str(value))) + cell for value, cell in zip(values, cells)]
        state_cells = "   ".join("{%d}" % (7 + index) for index in range(len(state_columns)))
        brackets = [paint(bracket) for bracket in "[]"] if highlight else ["[", "]"]
        row_format = brackets[0] + " {0:<{width1}}" + brackets[1] + " {4:<{width18}}{sep}{3}   " + state_cells + " {sep} {6:>{width5}} {sep} {5:<{detail_width}} "
        print_string = (row_format + group_column + "{sep}").format(
            paint(str(uid)),
            paint(str(runningjobs)),
            paint(str(queuedjobs)),
            cells[0],
            paint(user),
            paint(detail_of_name.get(user, "")),
            paint(str(num_of_nodes)),
            *cells[1:],
            group=paint((group_of_name or {}).get(user, "")),
            sep=paint(self.config["SEPARATOR"]),
            width1=1 + conditional_width,
            width4=4 + conditional_width,
            width5=5 + conditional_width,
            width18=account_width + conditional_width,
            detail_width=detail_width + conditional_width,
            width20=20 + conditional_width,
        )
        print(print_string)

    def display_matrix(self, wns_occupancy: Any, node_column_start: int, node_column_stop: int) -> None:
        """occupancy_parts needs to be redefined for each matrix, because of changed parameter values."""
        if self.wns_occupancy.is_matrix_coreless(node_column_start, node_column_stop):
            return

        wn_vert_labels = wns_occupancy.wn_vert_labels
        core_user_map = wns_occupancy.core_user_map
        user_color_patterns = wns_occupancy.user_color_patterns
        mapping = self.config["core_coloring"]

        occupancy_parts: Dict[str, Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]] = {
            "wn id lines": (self.display_wnid_lines, (node_column_start, node_column_stop, self.cluster.highest_wn, wn_vert_labels), {"inner_attrs": None}),
            "core_user_map": (
                self.print_cores_and_accelerators,
                (core_user_map, node_column_start, node_column_stop, self.MVU_model.transposed_sections, user_color_patterns, mapping),
                {"attrs": None},
            ),
        }

        # custom part, e.g. Node state, queue state etc
        for _yaml_key, part_name, systems in yaml_parser.get_yaml_key_part(self.config, self.MVU_model.scheduler, outermost_key="workernodes_matrix"):
            if self.MVU_model.scheduler not in systems:
                continue

            new_occupancy_part = {
                part_name: (
                    self.print_mult_attr_line,  # func
                    (node_column_start, node_column_stop, self.MVU_model.transposed_sections),  # opts
                    {"attr_lines": getattr(wns_occupancy, part_name), "coloring": self.MVU_model.queue_to_color},  # kwargs
                )
            }
            occupancy_parts.update(new_occupancy_part)

        # get additional info from QTOPCONF_YAML
        for part_dict in self.config["workernodes_matrix"]:
            part = [k for k in part_dict][0]
            key_vals = part_dict[part]
            if self.MVU_model.scheduler not in yaml_parser.fix_config_list(key_vals.get("systems", [self.MVU_model.scheduler])):
                continue
            occupancy_parts[part][2].update(key_vals)  # get extra args from user

            func_, opts, kwargs = occupancy_parts[part][0], occupancy_parts[part][1], occupancy_parts[part][2]
            func_(*opts, **kwargs)

        if self.MVU_model.display_overrides.get("transpose_wn_matrices", self.config["transpose_wn_matrices"]):
            order = self.column_order()
            for matrix in self.MVU_model.transposed_sections:
                matrix[0] = order.index(matrix[1])

            self.MVU_model.transposed_sections.sort(key=lambda item: item[0])
            # TRY
            for line_tuple in zip_longest(
                *[tpl[2] for tpl in self.MVU_model.transposed_sections],
                fillvalue=[
                    utils.ColorStr(
                        "  ",
                        color="Purple",
                    )
                ],
            ):
                joined_list = self.join_prints(*line_tuple, sep=self.config.get("horizontal_separator", None), nocutoff=self.args.LESS)

            max_width = len(joined_list)
            self.viewport.max_width = max_width

            logger.debug("Printed horizontally from %s to %s", self.viewport.h_start, self.viewport.h_stop)
        else:
            self.viewport.max_width = self.viewport.get_term_size()[1]
        print()

    def display_remaining_matrices(self, wns_occupancy: Any, node_column_start: int, node_column_stop: int, DEADWEIGHT: int = 11) -> None:
        """Print the extra matrices needed when the nodes do not fit the screen width.

        DEADWEIGHT is the width of the {__XXXX__} labels right of the core matrix. Cores that no node
        in a matrix has are not printed, e.g. 64-core rows for a matrix of 8-core nodes.
        """
        extra_matrices_nr = wns_occupancy.extra_matrices_nr
        term_columns = self.MVU_model.viewport.h_term_size

        # need node_state, temp
        for _matrix in range(extra_matrices_nr):
            node_column_start = node_column_stop
            if self.config["USER_CUT_MATRIX_WIDTH"]:
                node_column_stop += self.config["USER_CUT_MATRIX_WIDTH"]
            else:
                node_column_stop += term_columns - DEADWEIGHT
            node_column_stop = min(node_column_stop, self.cluster.total_wn) if self.cluster.remap else min(node_column_stop, self.cluster.highest_wn)

            self.display_matrix(wns_occupancy, node_column_start, node_column_stop)

    def join_prints(self, *args: Any, **kwargs: Any) -> List[Any]:
        """Join the given rows into one line of ColorStr cells, separated by sep."""
        joined_list = []
        for d in args:
            joined_list.extend([utils.ColorStr(string=char) if isinstance(char, str) and len(char) == 1 else char for char in d])
            joined_list.append(utils.ColorStr(string=kwargs["sep"]))
        # display the full output if nocutoff is True
        cells = joined_list if kwargs.get("nocutoff", False) else joined_list[self.viewport.h_start : self.viewport.h_stop]
        pairs = [(char.color, char.initial) if isinstance(char, utils.ColorStr) else (None, char) for char in cells]
        runs = [(color, "".join([text for _, text in run])) for color, run in groupby(pairs, key=itemgetter(0))]
        print(compress_colored_line("".join([text if color is None else self._cell_text(text, color) for color, text in runs])))
        return joined_list

    def print_cores_and_accelerators(self, core_user_map: Dict[str, Any], *opts: Any, **kwargs: Any) -> None:
        """Print the accelerator lines (Gpu0, Tpu0, Npu0...) of the nodes, then their CPU lines.

        Transposed, the gpu_map block sits between | separators like every section; untransposed
        (-T), a dashed rule before and after the accelerator lines sets them apart in the same way.
        """
        accelerators = getattr(self.wns_occupancy, "gpu_user_map", None)
        if accelerators and not self.MVU_model.display_overrides.get("transpose_wn_matrices", self.config["transpose_wn_matrices"]):
            node_column_start, node_column_stop, _sections, user_color_patterns, mapping = opts
            lines = list(self.get_core_lines(accelerators, node_column_start, node_column_stop, user_color_patterns, mapping, kwargs.get("attrs")))
            if lines:
                rule = self.matrix_rule(node_column_start, node_column_stop)
                print("\n".join([rule] + [compress_colored_line(line) for line in lines] + [rule]))
        elif accelerators:
            self.print_core_lines(accelerators, *opts, **dict(kwargs, section="gpu_map"))
        self.print_core_lines(core_user_map, *opts, **kwargs)

    def matrix_rule(self, node_column_start: int, node_column_stop: int) -> str:
        """A dashed line as wide as the matrix's node columns, vertical separators included, in gray."""
        cells = [utils.ColorStr("-", color="Gray_D") for _ in range(node_column_start, node_column_stop)]
        cells = self._insert_separators(cells, self._separator_cells(), self.config["vertical_separator_every_X_columns"])
        return "".join(str(self.MVU_model.MVU_colorize(cell.initial, color_func=cell.color)) for cell in cells)

    def print_core_lines(
        self,
        core_user_map: Dict[str, Any],
        node_column_start: int,
        node_column_stop: int,
        transposed_sections: List[Any],
        user_color_patterns: Any,
        mapping: Any,
        attrs: Any,
        options1: Any,
        options2: Any,
        section: str = "core_map",
    ) -> None:
        """Print the core (or, with section="gpu_map", accelerator) lines of a matrix slice, transposed if asked."""
        self.MVU_model.MVU_reset_sigpipe()
        remove_corelines = self.MVU_model.display_overrides.get("rem_empty_corelines", self.config["rem_empty_corelines"]) + 1

        # if corelines vertical (transposed matrix)
        if self.MVU_model.display_overrides.get("transpose_wn_matrices", self.config["transpose_wn_matrices"]):
            non_existent_symbol = self.config["non_existent_node_symbol"]
            for _core_x_vector, _ind, k, is_corevector_removable in gauge_core_vectors(
                core_user_map, node_column_start, node_column_stop, WNOccupancy.coreline_notthere_or_unused, non_existent_symbol, remove_corelines
            ):
                if is_corevector_removable:
                    del core_user_map[k]

            masked = {key: line[node_column_start:] for key, line in core_user_map.items()}  # one block, minus masked leading nodes
            tuple_ = [None, section, self.transpose_matrix(masked, colored=False, coloring_pat=user_color_patterns)]
            transposed_sections.append(tuple_)
            return
        # if corelines horizontal (non-transposed matrix)
        for core_line in self.get_core_lines(core_user_map, node_column_start, node_column_stop, user_color_patterns, mapping, attrs):
            core_line_zipped = compress_colored_line(core_line)
            try:
                print(core_line_zipped)
            except IOError:
                return

    def display_wnid_lines(self, start: int, stop: int, highest_wn: int, wn_vert_labels: Dict[str, Any], **kwargs: Any) -> None:
        """Print the coloured worker-node ID lines; highest_wn sets how many are needed."""
        d = OrderedDict()
        end_labels = self.config["workernodes_matrix"][0]["wn id lines"]["end_labels"]

        if not self.MVU_model.display_overrides["force_names"]:
            node_str_width = len(str(highest_wn))  # 4 for thousands of nodes, nr of horizontal lines to be displayed

            for node_nr in range(1, node_str_width + 1):
                d[str(node_nr)] = wn_vert_labels[str(node_nr)]
            end_labels_iter = iter(end_labels[str(node_str_width)])
            self.print_wnid_lines(d, start, stop, end_labels_iter, self.MVU_model.transposed_sections, colors_factory=partial(self.color_plainly, "White", "Gray_L", start > 0))
            # start > 0 is just a test for a possible future condition

        elif self.MVU_model.display_overrides["force_names"]:  # the actual names of the WNs instead of numbered WNs [was: or args.FORCE_NAMES]
            node_str_width = len(wn_vert_labels)  # key, nr of horizontal lines to be displayed

            # for longer full-labeled wn ids, add more end-labels (far-right) towards the bottom
            for num in range(8, len(wn_vert_labels) + 1):
                end_labels.setdefault(str(num), end_labels["7"] + num * ["={________}"])

            end_labels_iter = iter(end_labels[str(node_str_width)])
            ALT_LABEL_COLORS = self.config["ALT_LABEL_COLORS"]
            hosts = [node["host"] for node in self.cluster.workernode_dict.values()]  # the label columns' order
            node_colors = label_group_colors(hosts, ALT_LABEL_COLORS)[start:stop]
            separator = [SEPARATOR_COLOR] * len(self.config["SEPARATOR"])
            line_colors = self._insert_separators(node_colors, separator, self.config["vertical_separator_every_X_columns"])
            self.print_wnid_lines(
                wn_vert_labels,
                start,
                stop,
                end_labels_iter,
                self.MVU_model.transposed_sections,
                colors_factory=partial(iter, line_colors),
            )

    def color_plainly(self, color_0: str, color_1: str, condition: bool) -> Iterator[str]:
        """Yield color_0 if condition holds, otherwise color_1, forever."""
        color = color_0 if condition else color_1
        while True:
            yield color

    def print_wnid_lines(
        self, d: Dict[str, Any], start: int, stop: int, end_labels: Iterable[str], transposed_sections: List[Any], colors_factory: Callable[[], Iterator[str]]
    ) -> None:
        """Print the worker-node ID lines of a matrix slice, transposed if asked."""
        if self.MVU_model.display_overrides.get("transpose_wn_matrices", self.config["transpose_wn_matrices"]):
            tuple_ = [None, "wnid_lines", self.transpose_matrix({key: line[start:] for key, line in d.items()})]
            transposed_sections.append(tuple_)
            return

        separators = self.config["vertical_separator_every_X_columns"]
        for line_nr, end_label in zip(d, end_labels):
            colors = colors_factory()
            wn_id_str = self._insert_separators(d[line_nr][start:stop], self.config["SEPARATOR"], separators)
            wn_id_str = "".join([self.MVU_model.MVU_colorize(elem, next(colors)) for elem in wn_id_str])
            print(wn_id_str + end_label)

    def show_part_view(self, _timestr: str, file: str, x: int, y: int) -> str:
        """Save one screen of wrapped rows, reserving the last row for notices."""
        columns = getattr(getattr(self, "viewport", None), "h_term_size", 0)
        with open(file, encoding="utf-8") as source, tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", delete=False, suffix=".out", prefix="qtop_partview_%s_" % _timestr, dir=self.config["savepath"]
        ) as output:
            output.writelines(islice(terminal_rows(source, columns), x, x + max(y - 1, 1)))
        return output.name

    def print_mult_attr_line(
        self, node_column_start: int, node_column_stop: int, transposed_sections: List[Any], attr_lines: Any, label: str, color_func: Any = None, **_config_metadata: Any
    ) -> None:
        """attr_lines can be e.g. Node state lines."""
        if self.MVU_model.display_overrides.get("transpose_wn_matrices", self.config["transpose_wn_matrices"]):
            tuple_ = [None, label, self.transpose_matrix({key: line[node_column_start:] for key, line in attr_lines.items()}, colored=True, coloring_pat=None)]
            transposed_sections.append(tuple_)
            return

        for _line in attr_lines:
            line = attr_lines[_line][node_column_start:node_column_stop]
            attr_line = self._insert_separators(line, self._separator_cells(), self.config["vertical_separator_every_X_columns"])
            attr_line = "".join([self.MVU_model.MVU_colorize(char.initial, color_func=char.color) for char in attr_line])
            print(attr_line + "=" + label)

    def get_core_lines(self, core_user_map: Dict[str, Any], node_column_start: int, node_column_stop: int, coloring_pattern: Any, mapping: Any, attrs: Any) -> Iterator[Any]:
        """Yield the core lines, skipping cores that no node in the matrix has."""
        non_existent_symbol = self.config["non_existent_node_symbol"]
        remove_corelines = self.MVU_model.display_overrides.get("rem_empty_corelines", self.config["rem_empty_corelines"]) + 1
        for core_x_vector, _ind, k, is_corevector_removable in gauge_core_vectors(
            core_user_map, node_column_start, node_column_stop, WNOccupancy.coreline_notthere_or_unused, non_existent_symbol, remove_corelines
        ):
            if is_corevector_removable:
                continue

            core_x_vector = self._insert_separators(core_x_vector, self._separator_cells(), self.config["vertical_separator_every_X_columns"])
            colored_core_x = [self.MVU_model.MVU_colorize(elem, color_func=elem.color) for elem in core_x_vector]
            core_x_vector = "".join([str(item) for item in colored_core_x])
            yield core_x_vector + self.MVU_model.MVU_colorize("=" + k[: -len("vector")], pattern="account_not_colored")  # =Cpu0, =Gpu0

    def transpose_matrix(self, d: Dict[str, Any], colored: bool = False, reverse: bool = False, coloring_pat: Any = None) -> Iterator[Sequence[str]]:
        """Return the matrix (a mapping of string lists) transposed, coloured if asked."""
        for tpl in zip_longest(*[[char for char in d[k]] for k in d], fillvalue=" "):
            row: Sequence[str] = tpl
            if any(j != " " for j in tpl):
                cells = (colored and coloring_pat) and [self.MVU_model.MVU_colorize(txt, "", coloring_pat[txt]) if txt in coloring_pat else txt for txt in tpl] or list(tpl)
                cells[:] = cells[::-1] if reverse else cells
                row = cells
            yield row

    def _separator_cells(self) -> List[utils.ColorStr]:
        """The vertical separator as coloured cells, for lines whose cells carry their own colour."""
        return [utils.ColorStr(char, color=SEPARATOR_COLOR) for char in self.config["SEPARATOR"]]

    def _insert_separators(self, orig_str: Any, separator: Sequence[Any], pos: int, stopaftern: int = 0) -> Any:
        """Inserts separator into orig_str every pos-th position, optionally stopping after stopaftern times."""
        if not pos:  # default value is zero, means no vertical separators
            return orig_str
        sep_str = orig_str[:]  # insert initial vertical separator
        sep: Any = separator if isinstance(sep_str, str) else list(separator)
        times = stopaftern if stopaftern else len(orig_str) // pos
        sep_str = sep_str[:pos] + sep + sep_str[pos:]
        for i in range(2, times + 1):
            sep_str = sep_str[: pos * i + i - 1] + sep + sep_str[pos * i + i - 1 :]
        sep_str += sep  # insert initial vertical separator
        return sep_str


def MVU_view(view_data: Tuple[Any, Any, Any], savepath: str, sample_filename: str, logfile: Optional[str]) -> TextDisplay:
    """Render the model's frame to stdout and return the display."""
    model, cluster, occupancy = view_data
    display = TextDisplay(model.snapshot, model.config, model.viewport, occupancy, cluster, model.args, MVU_model=model)
    display.display_selected_sections(savepath, sample_filename, logfile)
    return display
