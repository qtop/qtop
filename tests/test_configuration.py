## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Check invalid configuration at the boundary, before rendering or commands."""

import copy
import os
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from qtop_py import configuration
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.configuration import validate_config
from qtop_py.core_process import DEFAULT_SCHEDULER_COMMAND_TIMEOUT
from qtop_py.ui import query


@pytest.fixture
def config():
    return configuration.with_backend_defaults(yaml_parser.parse(str(Path(__file__).resolve().parents[1] / "qtopconf.yaml")))


@pytest.mark.parametrize(
    "path,value",
    [
        ("savepath", None),
        ("transpose_wn_matrices", "maybe"),
        ("stack_jobs_per_node", "maybe"),
        ("scheduler_command_timeout", "nan"),
        ("scheduler_command_timeout", float("inf")),
        ("scheduler_command_timeout", 0),
        ("scheduler_command_timeout", True),
        ("vertical_separator_every_X_columns", -1),
        ("rem_empty_corelines", 1.5),
        ("summary_colours", ["NoSuchColour"]),
        ("summary_colours", "BlackOnBlue"),
        ("possible_ids", []),
        ("possible_ids", ["too long"]),
        ("sorting", []),
        ("sorting.reverse", "maybe"),
        ("sorting.reverse", "false"),
        ("stack_jobs_per_node", "true"),
        ("overwrite_sample_file", "no"),
        ("fill_with_user_firstletter", "on"),
        ("poll_min_interval_enforced", "off"),
        ("sorting.user_sort", "sort by all numbers"),
        ("user_color_mappings", ["Red"]),
        ("user_display_parts", ["unknown"]),
        ("workernodes_matrix", []),
        ("workernodes_matrix", [{"wn id lines": []}]),
        ("term_size", [0, 80]),
        ("term_size", [25]),
        ("extract_info.field_to_use", 1),
        ("extract_info.regex", []),
        ("schedulers", {"custom": {"native_file": "no delimiter"}}),
        ("signature_commands", {"custom": None}),
        ("sge_whole_queues", "world"),
        ("sge_whole_queues", [""]),
        ("sge_whole_queues", [1]),
        ("detection_order", "slurm"),
        ("detection_order", ["slurm", ""]),
        ("accounts_states", []),
        ("accounts_states", "running_of_user"),
        ("accounts_states", ["runing_of_user"]),
        ("accounts_states", [{"running_of_user": ""}]),
        ("summary_states", [{"running_of_user": "R", "queued_of_user": "Q"}]),
        ("poll_min_interval", -1),
        ("experimental_web_host", "two words"),
        ("experimental_web_host", "::1"),
        ("experimental_web_port", 0),
        ("experimental_web_port", 65536),
        ("experimental_nvlink_blocks", "maybe"),
        ("accelerator_map", "sideways"),
        ("matrix_accelerators", "abacus"),
        ("user_accounts_header", "two\nlines"),
        ("user_accounts_header", 1),
        ("user_id_ranking", "all"),
        ("user_color_mappings", [{"alice": 1}]),
        ("queue_color_mappings", [{"(": "Red"}]),
        ("queue_color_mappings", [{"gpu": "NoSuchColour"}]),
        ("nodestate_backgrounds", {"nosuch": {}}),
        ("nodestate_backgrounds", {"health": {"nosuch": "Red"}}),
        ("palettes", {"PALETTES": ["nosuch"]}),
        ("palettes", {"mine": {"Red": "not a code"}}),
        ("filtering", "gpu"),
        ("filtering", [{"nosuch": ["gpu"]}]),
        ("highlight", [{"include_user_pat": 5}]),
        ("workernodes_matrix", [{"wn id lines": {}, "core user map": {}}]),
    ],
)
def test_invalid_config_identifies_key_before_side_effects(config, path, value, monkeypatch):
    parent = config
    keys = path.split(".")
    for key in keys[:-1]:
        parent = parent[key]
    parent[keys[-1]] = value
    monkeypatch.setattr(configuration.fileutils, "private_save_directory", lambda *args: pytest.fail("Invalid config must not create directories"))
    with pytest.raises(ValueError, match="^" + path.split(".")[0]):
        configuration.prepare_config(config)


def test_validation_accepts_defaults_normalized_values_and_extensions(config):
    config["custom_backend_settings"] = {"new_field": "future value"}
    config.update(experimental_web_port=65535, queue_color_mappings=[{"^gpu": "Red"}], palettes={"PALETTES": ["mine"], "mine": {"Red": "0;31"}})
    validate_config(config)
    validate_config(configuration.normalize_config(config))
    assert config["transpose_wn_matrices"] == "True"


def test_switches_and_accelerator_lists_are_read_as_written():
    assert [configuration.switch(value, "key") for value in ("On", True, "off", False)] == [True, True, False, False]
    assert configuration.matrix_accelerators("gpu") == configuration.matrix_accelerators(["GPU"]) == ("gpu",)


def _uncomment(text, block):
    commented = "\n".join("# " + line for line in block.splitlines())
    assert commented in text
    return text.replace(commented, block)


def test_state_column_examples_parse_and_validate(tmp_path):
    text = (Path(__file__).resolve().parents[1] / "qtopconf.yaml").read_text()
    states = "  - running_of_user\n  - cancelled_of_user\n  - queued_of_user\n  - other_of_user"
    text = _uncomment(text, "accounts_states:\n" + states).replace(states, "  - exiting_of_user: Ex\n" + states, 1)
    text = _uncomment(text, "summary_states:\n  - running_of_user\n  - queued_of_user\n  - other_of_user")
    path = tmp_path / "qtopconf.yaml"
    path.write_text(text)
    config = configuration.with_backend_defaults(yaml_parser.parse(str(path)))
    assert config["accounts_states"] == [{"exiting_of_user": "Ex"}, "running_of_user", "cancelled_of_user", "queued_of_user", "other_of_user"]
    assert config["summary_states"] == ["running_of_user", "queued_of_user", "other_of_user"]
    validate_config(config)


def test_summary_colours_example_parses_and_validates(tmp_path):
    text = (Path(__file__).resolve().parents[1] / "qtopconf.yaml").read_text()
    colours = ["WhiteOnBlue", "BlackOnGreen", "BlackOnOrange256", "BlackOnGold"]
    path = tmp_path / "qtopconf.yaml"
    path.write_text(
        text.replace("# summary_colours:\n" + "".join("#   - %s\n" % colour for colour in colours), "summary_colours:\n" + "".join("  - %s\n" % colour for colour in colours))
    )
    config = configuration.with_backend_defaults(yaml_parser.parse(str(path)))
    assert config["summary_colours"] == colours
    validate_config(config)


def test_sge_whole_queues_example_parses_and_validates(tmp_path):
    text = (Path(__file__).resolve().parents[1] / "qtopconf.yaml").read_text()
    path = tmp_path / "qtopconf.yaml"
    path.write_text(text.replace("# sge_whole_queues:\n#   - world\n#   - whole*", "sge_whole_queues:\n  - world\n  - whole*"))
    config = configuration.with_backend_defaults(yaml_parser.parse(str(path)))
    assert config["sge_whole_queues"] == ["world", "whole*"]
    validate_config(config)


@pytest.mark.parametrize("value", ["0.25", 0.25, 30])
def test_positive_finite_timeouts_are_valid(config, value):
    config["scheduler_command_timeout"] = value
    validate_config(config)


@pytest.mark.parametrize("sorting", [{}, {"reverse": False}, {"user_sort": None}, {"user_sort": []}])
def test_sorting_can_be_disabled(config, sorting):
    config["sorting"] = sorting
    validate_config(config)


@pytest.mark.parametrize("custom_location", [None, "cwd", "user"])
def test_loading_preserves_precedence_and_applies_cli_once(tmp_path, monkeypatch, custom_location):
    root = Path(__file__).resolve().parents[1]
    defaults, system, user, initial_cwd = (tmp_path / name for name in ("defaults", "system", "user", "cwd"))
    for directory in (defaults, system, user, initial_cwd):
        directory.mkdir()
    (defaults / "qtopconf.yaml").write_text((root / "qtopconf.yaml").read_text())
    (system / "qtop.conf").write_text("marker: system\nsystem_only: kept\n")
    (user / "qtopconf.yaml").write_text("marker: user\n")
    if custom_location:
        (initial_cwd / "custom.yaml").write_text("marker: custom-cwd\n")
        if custom_location == "user":
            (user / "custom.yaml").write_text("marker: custom-user\n")
    output = str(tmp_path / "cli-output")
    calls = []
    monkeypatch.setattr(configuration.fileutils, "private_save_directory", lambda path, strict=False: calls.append(path) or path)
    options = SimpleNamespace(CONFFILE="custom.yaml" if custom_location else None, OPTION=["savepath=" + output], TRANSPOSE=True, REM_EMPTY_CORELINES=2)
    # Watch mode can reload after init_dirs has changed cwd to the trace directory.
    monkeypatch.chdir(system)
    config, _, _ = configuration.load_yaml_config(options, str(defaults), str(initial_cwd), str(system), str(user))
    assert config["marker"] == ("custom-" + custom_location if custom_location else "user")
    assert config["system_only"] == "kept"
    assert config["transpose_wn_matrices"] is False
    assert config["rem_empty_corelines"] == 2
    assert config["savepath"] == output
    assert calls == [output]
    options.OPTION.append("marker=cli")
    second, _, _ = configuration.load_yaml_config(options, str(defaults), str(initial_cwd), str(system), str(user))
    assert second["marker"] == "cli"
    assert second["rem_empty_corelines"] == 2
    assert second["transpose_wn_matrices"] is False


def test_snapshot_configuration_is_isolated_from_file_layers_and_mutation(config, monkeypatch):
    original = copy.deepcopy(config)
    monkeypatch.setattr(configuration.yaml_parser, "parse", lambda path: pytest.fail("Snapshot replay must not read local configuration"))
    monkeypatch.setattr(configuration.fileutils, "private_save_directory", lambda path, strict=False: path)
    options = SimpleNamespace(load_sample="support.tar", sample_snapshot={"config": config}, OPTION=["scheduler_command_timeout=4"], TRANSPOSE=False)
    prepared, colors, _ = configuration.load_yaml_config(options, "unused", "unused", "unused", "unused")
    assert prepared["scheduler_command_timeout"] == 4
    prepared["sorting"]["user_sort"].append("sort by node state")
    colors["custom"] = "Red"
    assert config == original


@pytest.mark.parametrize("key,value,expected", [("accelerator_map", "true", "before"), ("accelerator_map", "off", "off"), ("matrix_accelerators", "false", [])])
def test_settings_that_take_yaml_words_still_do(config, key, value, expected):
    config[key] = value
    configuration.validate_config(config)
    assert list(configuration.normalize_config(config)[key]) == list(expected)


def test_every_key_qtop_reads_may_be_set_with_o():
    package = Path(__file__).resolve().parents[1] / "qtop_py"
    pattern = re.compile(r'\bconfig(?:\.get\(|\[)"([a-z_][A-Za-z_]*)"')
    loop = re.compile(r'for (\w+) in \(("[^()]*)\):(.{,400})', re.DOTALL)  # for key in ("a", "b"): ... config.get(key)
    read = set()
    for text in (path.read_text(encoding="utf-8") for path in package.rglob("*.py")):
        read.update(pattern.findall(text))
        for name, keys, body in loop.findall(text):
            if re.search(r"\bconfig(?:\.get\(|\[)%s\b" % name, body):
                read.update(re.findall(r'"(\w+)"', keys))
    assert "summary_states" in read  # reached only through a loop
    for key in sorted(read):  # a key added to the code goes in OPTION_KEYS: a replayed snapshot may predate it
        configuration.check_option_key(key, {})


def test_cli_validation_precedes_output_directory_creation(config, monkeypatch):
    monkeypatch.setattr(configuration.fileutils, "private_save_directory", lambda path, strict=False: pytest.fail("Invalid overrides must not create directories"))
    with pytest.raises(ValueError, match="term_size"):
        configuration.prepare_config(config, SimpleNamespace(OPTION=["term_size=[0, 80]"]))


def test_missing_custom_config_names_both_search_locations(tmp_path):
    root = Path(__file__).resolve().parents[1]
    with pytest.raises(configuration.OperationalError) as error:
        configuration.load_yaml_config(SimpleNamespace(CONFFILE="missing.yaml"), str(root), str(tmp_path), str(tmp_path / "etc"), str(tmp_path / "user"))
    assert "missing.yaml" in str(error.value)
    assert str(tmp_path / "user") in str(error.value)
    assert str(tmp_path) in str(error.value)


def _layered_dirs(tmp_path):
    root = Path(__file__).resolve().parents[1]
    defaults, system, user, initial_cwd = (tmp_path / name for name in ("defaults", "system", "user", "cwd"))
    for directory in (defaults, system, user, initial_cwd):
        directory.mkdir()
    (defaults / "qtopconf.yaml").write_text((root / "qtopconf.yaml").read_text())
    (defaults / "palettes.yaml").write_text((root / "palettes.yaml").read_text())
    (user / "qtopconf.yaml").write_text("marker: user\n")
    return defaults, system, user, initial_cwd


def _age(*paths, seconds=60):
    """Backdate files beyond the racy window, so the cache may keep them."""
    for path in paths:
        stamp = path.stat().st_mtime - seconds
        os.utime(str(path), (stamp, stamp))


@pytest.fixture
def counted_parse(monkeypatch):
    configuration.clear_layer_cache()
    parsed = []
    parse = yaml_parser.parse

    def counted(path, **kwargs):
        if os.path.exists(path):  # count real parses only
            parsed.append(Path(path).name)
        return parse(path, **kwargs)

    monkeypatch.setattr(configuration.yaml_parser, "parse", counted)
    monkeypatch.setattr(configuration.fileutils, "private_save_directory", lambda path, strict=False: path)
    yield parsed
    configuration.clear_layer_cache()


def test_unchanged_layers_are_parsed_once_and_each_frame_gets_its_own_copy(tmp_path, counted_parse):
    defaults, system, user, initial_cwd = _layered_dirs(tmp_path)
    _age(defaults / "qtopconf.yaml", defaults / "palettes.yaml", user / "qtopconf.yaml")
    options = SimpleNamespace(CONFFILE=None, OPTION=["savepath=" + str(tmp_path / "out")])
    first, _, _ = configuration.load_yaml_config(options, str(defaults), str(initial_cwd), str(system), str(user))
    assert sorted(counted_parse) == ["palettes.yaml", "qtopconf.yaml", "qtopconf.yaml"]
    first["sorting"]["user_sort"].append("mutated")
    first["palettes"]["PALETTES"].append("mutated")
    first["palettes"]["gruvbox"].clear()
    first["workernodes_matrix"].clear()
    second, _, _ = configuration.load_yaml_config(options, str(defaults), str(initial_cwd), str(system), str(user))
    assert len(counted_parse) == 3  # served from the cache
    assert "mutated" not in second["sorting"]["user_sort"]
    assert "mutated" not in second["palettes"]["PALETTES"] and second["palettes"]["gruvbox"]
    assert second["workernodes_matrix"] and second["marker"] == "user"
    assert second is not first and second["sorting"] is not first["sorting"]


def test_edited_added_and_removed_layers_invalidate_the_cache(tmp_path, counted_parse):
    defaults, system, user, initial_cwd = _layered_dirs(tmp_path)
    user_conf = user / "qtopconf.yaml"
    _age(defaults / "qtopconf.yaml", defaults / "palettes.yaml", user_conf)
    options = SimpleNamespace(CONFFILE=None, OPTION=[])

    def load():
        return configuration.load_yaml_config(options, str(defaults), str(initial_cwd), str(system), str(user))[0]

    assert load()["marker"] == "user"
    user_conf.write_text("marker: edited\n")  # same size as "user", new mtime
    _age(user_conf, seconds=30)
    assert load()["marker"] == "edited"
    (system / "qtop.conf").write_text("marker: system\nsystem_only: kept\n")
    assert load()["system_only"] == "kept"
    user_conf.unlink()
    assert load()["marker"] == "system"
    (system / "qtop.conf").unlink()
    assert "marker" not in load()
    (user / "palettes.yaml").write_text("default:\n  Red: '0;31'\n")
    assert load()["palettes"]["default"]["Red"] == "0;31"


def test_recently_modified_layers_are_reparsed(tmp_path, counted_parse):
    layer = tmp_path / "fresh.yaml"
    layer.write_text("marker: one\n")
    assert configuration.parse_layer(str(layer)) == {"marker": "one"}
    assert configuration.parse_layer(str(layer)) == {"marker": "one"}
    assert counted_parse == ["fresh.yaml", "fresh.yaml"]  # inside the racy window: never cached
    _age(layer)
    configuration.parse_layer(str(layer))
    configuration.parse_layer(str(layer))
    assert len(counted_parse) == 3


def test_invalid_layers_are_not_cached(tmp_path, counted_parse):
    layer = tmp_path / "broken.yaml"
    layer.write_text("")
    _age(layer)
    for _ in range(2):
        with pytest.raises(ValueError, match="empty"):
            configuration.parse_layer(str(layer))
    assert counted_parse == ["broken.yaml", "broken.yaml"]
    layer.write_text("a: [1\n")
    with pytest.raises(ValueError, match="never closed"):  # as strict as a configuration file wants
        configuration.parse_layer(str(layer))


def test_palettes_set_by_a_layer_skip_palettes_yaml(tmp_path, counted_parse, monkeypatch):
    defaults, system, user, initial_cwd = _layered_dirs(tmp_path)
    (user / "qtopconf.yaml").write_text("palettes:\n  default:\n    Red: '0;31'\n")
    monkeypatch.setattr(configuration, "load_palettes", lambda directories: pytest.fail("palettes.yaml must not be read"))
    config, _, _ = configuration.load_yaml_config(SimpleNamespace(CONFFILE=None, OPTION=[]), str(defaults), str(initial_cwd), str(system), str(user))
    assert config["palettes"] == {"default": {"Red": "0;31"}}
    assert "palettes.yaml" not in counted_parse


@pytest.mark.parametrize("timeout", (1, "2.5", 30))
def test_collection_settings_normalize_validated_values(timeout):
    raw = {"savepath": "$HOME/qtop", "scheduler_command_timeout": timeout, "extension": {"custom": True}}
    settings = configuration.collection_settings(raw)
    assert settings == ("$HOME/qtop", float(timeout))
    assert raw["extension"] == {"custom": True}


@pytest.mark.parametrize("timeout", (True, 0, "bad", float("inf")))
def test_collection_settings_reject_invalid_timeout_before_commands(timeout):
    with pytest.raises(ValueError, match="scheduler_command_timeout"):
        configuration.collection_settings({"savepath": "/tmp", "scheduler_command_timeout": timeout})


def test_collection_settings_default_timeout_allows_slow_clients(config):
    assert configuration.collection_settings({"savepath": "/tmp"}).TIMEOUT == 180
    assert float(config["scheduler_command_timeout"]) == DEFAULT_SCHEDULER_COMMAND_TIMEOUT
    assert configuration.collection_settings(config).TIMEOUT == DEFAULT_SCHEDULER_COMMAND_TIMEOUT


def test_color_map_overlays_one_entry_rules_in_order():
    rules = [{"alice": "Red"}, {"bob": "Blue"}, {"alice": "Green"}]
    assert configuration.color_map({"alice": "Gray", "carol": "Gray"}, rules) == {"alice": "Green", "bob": "Blue", "carol": "Gray"}
    assert configuration.color_map({"alice": "Gray"}, []) == {"alice": "Gray"}


@pytest.mark.parametrize("rules", ([{}], ["alice"], "alice", [{"unknown": ["alice"]}], [{"or_include_user_pat": 5}]), ids=("empty", "text rule", "text", "kind", "number"))
@pytest.mark.parametrize("key", ("filtering", "highlight"))
def test_a_malformed_filter_or_highlight_rule_is_a_configuration_error(key, rules):
    with pytest.raises(ValueError, match="%s: expected a list of rules" % key):
        configuration._validate_rules({key: rules})


def test_every_rule_that_a_query_makes_is_valid():
    filters = [query.parse_filter(text) for text in ("state:d", "!node:login", "gpu", "num:1", "queue:short")]
    highlights = [query.parse_highlight(text) for text in ("alice", "id:3", "user:alice queue:gpu", "alice id:3")]
    for key, rule_lists in (("filtering", filters), ("highlight", highlights)):
        for rules in rule_lists:
            configuration._validate_rules({key: rules})


def test_a_mistyped_backend_or_command_is_reported(monkeypatch, capsys):
    monkeypatch.setattr(configuration, "_REPORTED_KEYS", set())
    layer = {
        "schedulers": {"slrum": {}, "slurm": {"sinfo_fil": "a, b", "squeue_file": "a, b"}},
        "signature_commands": {"pbs": "qstat"},
        "state_abbreviations": {"sge": {"zz": "x"}},
    }
    configuration.report_unknown_keys(layer, set(layer), "qtopconf.yaml")
    assert capsys.readouterr().err.splitlines() == [
        "qtop: warning: qtopconf.yaml: qtop does not read the key 'schedulers.slrum'; did you mean 'slurm'?",
        "qtop: warning: qtopconf.yaml: qtop does not read the key 'schedulers.slurm.sinfo_fil'; did you mean 'sinfo_file'?",
    ]


def test_a_mistyped_key_in_a_file_is_reported_once_and_the_known_ones_are_not(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(configuration, "_REPORTED_KEYS", set())
    layer = {"savepth": "/tmp", "colour\x1b[31m": 1, "savepath": "/tmp", "palettes": {}, "separator_after_overspill": True}
    known = set(configuration.parse_layer(str(Path(__file__).resolve().parents[1] / "qtopconf.yaml"))) | configuration.OPTION_KEYS
    for _ in range(2):  # as watch mode does for every frame
        configuration.report_unknown_keys(layer, known, "/etc/qtop.conf")
    errors = capsys.readouterr().err
    assert errors.count("\n") == 2 and "\x1b" not in errors
    assert "qtop: warning: /etc/qtop.conf: qtop does not read the key 'savepth'; did you mean 'savepath'?\n" in errors
