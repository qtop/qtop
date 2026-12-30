## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Shared defaults, paths and file names for qtop."""

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

SYSTEMCONFDIR: "Final" = "/etc"
QTOPCONF_YAML: "Final" = "qtopconf.yaml"
SYSTEM_CONF: "Final" = "qtop.conf"  # the site layer in SYSTEMCONFDIR; YAML like qtopconf.yaml
PALETTES_YAML: "Final" = "palettes.yaml"
# Templates, expanded where they are used, so importing qtop never reads the environment.
QTOP_LOGFILE: "Final" = "$HOME/.local/qtop/logs/qtop.log"
USERPATH: "Final" = "$HOME/.local/qtop"
KEY_SEQUENCE_TIMEOUT: "Final" = 0.3
KEYPRESS_TIMEOUT: "Final" = 2  # in sec, time to wait before autorefreshing display
FALLBACK_TERMSIZE: "Final" = [53, 176]
SYMBOL_LONG_TAIL_USER: "Final" = "*"
# user_id_ranking keys: job counts rank higher counts first; the final name key makes the order total.
USER_ID_RANKING_COUNT_KEYS: "Final" = ("R+Q", "R", "Q", "all")
USER_ID_RANKING_NAME_KEYS: "Final" = ("name_desc", "name_asc")
DEFAULT_USER_ID_RANKING: "Final" = ("all", "R", "name_desc")
# Note after the accounts title; {ranking} expands to the active user_id_ranking.
DEFAULT_USER_ACCOUNTS_HEADER: "Final" = "(ranked by {ranking})"
MAX_USER_ACCOUNTS_HEADER_LEN: "Final" = 200
SYMBOL_UNKNOWN_NODE_STATE: "Final" = "?"
# --node-fields: the text and number fields of a node in --json, and how many characters each shows.
NODE_FIELDS: "Final" = {
    "np": 5,
    "reason": 30,
    "reason_time": 10,
    "load": 6,
    "load_time": 10,
    "cpu_allocation_source": 9,
    "existing_busy_cores": 5,
    "slurm_node_state": 20,
    "slurm_block": 12,
    "slurm_unmapped_cpus": 5,
    "slurm_gres": 30,
    "slurm_gres_used": 30,
}


def xdg_path(variable: str, template: str, *parts: str) -> str:
    """Return $variable/qtop/parts if the XDG base directory variable is an absolute path, else the expanded template.

    The XDG Base Directory spec ignores relative values; unset, qtop keeps its $HOME/.local/qtop layout.
    """
    base = os.environ.get(variable, "")
    return os.path.join(base, "qtop", *parts) if os.path.isabs(base) else os.path.expandvars(template)
