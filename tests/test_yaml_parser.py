##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2026 Jacob Hatchett
##
## SPDX-License-Identifier: MIT
##

import pytest

from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.core_yaml_parser import convert_dash_key_in_dict, fix_config_list, get_line, process_code, process_line, read_yaml_config_block


@pytest.mark.parametrize(
    "fin, t",
    (
        (["scheduler: sge"], [0, "scheduler:", "sge"]),
        (["schedulers"], [0, "schedulers"]),
        (["  pbs"], [1, "pbs"]),
        (["   - r'moonshot'"], [2, "-", "r'moonshot'"]),
        ([" - '\\w*cms048': Blue"], [1, "-", "'\\w*cms048': Blue"]),
        (["term_size: [53, 176]"], [0, "term_size:", "[53, 176]"]),
        (["key: a b  # one # two"], [0, "key:", "a b"]),
        (["'key': 'a b'"], [0, "key:", "'a b'"]),
        (['  "key":'], [1, "key:"]),
        (["'word'"], [0, "word"]),
    ),
)
def test_detect_indentation_level(fin, t):
    get_lines = get_line(fin, verbatim=False)
    actual_t = next(get_lines)
    assert actual_t == t


# @pytest.mark.skipif(True, reason="No special reason")
@pytest.mark.parametrize(
    "fin, t",
    (
        (["  oar:\n", "    oarnodes_s_file: oarnodes_s_Y.txt\n"], [[1, "oar:"], [1, "oarnodes_s_file:", "oarnodes_s_Y.txt"]]),
        (["    oarstat_file: oarstat.txt\n", "  sge"], [[2, "oarstat_file:", "oarstat.txt"], [-1, "sge"]]),
        (
            ["    sge_file: qstat.F.xml.stdout", "\n", "faster_xml_parsing: False"],
            [
                [2, "sge_file:", "qstat.F.xml.stdout"],
                [-2],
                [0, "faster_xml_parsing:", "False"],
            ],
        ),
    ),
)
def test_get_more_lines(fin, t):
    get_lines = get_line(fin)
    for idx, _line in enumerate(fin):
        actual_t = next(get_lines)
        assert actual_t == t[idx]


@pytest.mark.parametrize(
    "line_in, fin, block_out, line_out",
    (
        (
            [0],
            """testkey1: testvalue1
testkey2: testvalue2
testkey3: testvalue3
""".split("\n"),
            {"testkey1": "testvalue1", "testkey2": "testvalue2", "testkey3": "testvalue3"},
            [0],
        ),
        (
            [0],
            """testkey4:
  testkey5:
    testkey6: value6
    testkey7: value7
""".split("\n"),
            {"testkey4": {"testkey5": {"testkey6": "value6", "testkey7": "value7"}}},
            [-2],
        ),
        (
            [0],
            """testkey8:
  - testkey9:
     testkey10: value10
  - testkey11:
     testkey12: value12
  - testkey13: value13
  - value14
""".split("\n"),
            {"testkey8": {"-": [{"testkey9": {"testkey10": "value10"}}, {"testkey11": {"testkey12": "value12"}}, {"testkey13": "value13"}, "value14"]}},
            [-1],
        ),
        (
            [0],
            """testkey36:
  - testkey37: testvalue37
    testkey38: testvalue38
  - testkey39: testvalue39
    testkey40: testvalue40
  - testkey41: testvalue41
    testkey42: testvalue42
""".split("\n"),
            {
                "testkey36": {
                    "-": [
                        {"testkey37": "testvalue37", "testkey38": "testvalue38"},
                        {"testkey39": "testvalue39", "testkey40": "testvalue40"},
                        {"testkey41": "testvalue41", "testkey42": "testvalue42"},
                    ]
                }
            },
            [-2],
        ),
        (
            [0],
            """testkey15:
    - testkey16:
        testkey17: testvalue17
        testkey18: [testvalue18]
""".split("\n"),
            {"testkey15": {"-": [{"testkey16": {"testkey17": "testvalue17", "testkey18": ["testvalue18"]}}]}},
            [-8],
        ),
        (
            [0],
            """testkey19:
 - testkey20:
     testkey21: testvalue21
""".split("\n"),
            {"testkey19": {"-": [{"testkey20": {"testkey21": "testvalue21"}}]}},
            [-5],
        ),
        (
            [0],
            """testkey22:  # order should be from more generic-->more specific
 - testkey23: testvalue23
 - testkey24: testvalue24
 - testkey25: testvalue25
""".split("\n"),
            {"testkey22": {"-": [{"testkey23": "testvalue23"}, {"testkey24": "testvalue24"}, {"testkey25": "testvalue25"}]}},
            [-1],
        ),
        (
            [0],
            """testkey26:
 - testvalue27
 - testvalue28
 - testvalue29
""".split("\n"),
            {"testkey26": {"-": ["testvalue27", "testvalue28", "testvalue29"]}},
            [-1],
        ),
        (
            [0],
            """testkey31:
 - testkey32: [testvalue32, testvalue32b]
 - testkey33:
    - testvalue34
    - testvalue35
""".split("\n"),
            {"testkey31": {"-": [{"testkey32": ["testvalue32", "testvalue32b"]}, {"testkey33": {"-": ["testvalue34", "testvalue35"]}}]}},
            [-2],
        ),
        (
            [0],
            """state_abbreviations:
  pbs:
    Q: queued_of_user
    E: exiting_of_user
    W: waiting_of_user
  oar:
    E: Error
    F: Finishing
    S: cancelled_of_user
  sge:
    r: running_of_user
    E: exiting_of_user  # not real
    qw: queued_of_user
""".split("\n"),
            {
                "state_abbreviations": {
                    "pbs": {"Q": "queued_of_user", "E": "exiting_of_user", "W": "waiting_of_user"},
                    "oar": {"E": "Error", "F": "Finishing", "S": "cancelled_of_user"},
                    "sge": {"r": "running_of_user", "E": "exiting_of_user", "qw": "queued_of_user"},
                }
            },
            [-2],
        ),
    ),
    ids=[
        "3dicts",
        "dict2items_inside_doubly_nested_dict",
        "listof_3dicts_and_a_value_inside_dict",
        "list_dicts",
        "1block",
        "2block",
        "3block",
        "lov_in_dict",
        "nested_lists",
        "state_abbreviations",
        # "code"
    ],
)
def test_read_yaml_config_block(line_in, line_out, fin, block_out):
    get_lines = get_line(fin)
    assert read_yaml_config_block(line_in, fin, get_lines) == (block_out, line_out)


@pytest.mark.parametrize(
    "fin, code",
    (
        (
            [
                "lambda d: (",
                "d['np'],",
                "ord(d['domainname'][0]),",
                "len(d['domainname'].split('.', 1)[0].split('-')[0]),",
                "int(d['domainname'].split('.', 1)[0].split('-')[1]),",
            ],
            "lambda d: (\nd['np'],\nord(d['domainname'][0]),\nlen(d['domainname'].split('.', 1)[0].split('-')[0]),\nint(d['domainname'].split('.', 1)[0].split('-')[1]),",
        ),
    ),
)
def test_process_code(fin, code):
    assert process_code(fin) == code


def test_process_line_expands_literal_tuple_list():
    key_container, container = process_line([0, "term_size:", "[53, 176]"], None, None, {})

    assert key_container == {"term_size": [53, 176]}
    assert container == [53, 176]


# @pytest.mark.current
@pytest.mark.parametrize(
    "dict_a, dict_b",
    (
        (
            {"filt": "a", "filtb": "b"},  # nothing should change here
            {"filt": "a", "filtb": "b"},
        ),
        (
            {"testkey22": {"-": [{"testkey23": "testvalue23"}, {"testkey24": "testvalue24"}, {"testkey25": "testvalue25"}]}},
            {"testkey22": [{"testkey23": "testvalue23"}, {"testkey24": "testvalue24"}, {"testkey25": "testvalue25"}]},
        ),
        (
            {"filt": {"-": [{"list_name": [1, 2, 3]}, {"list_pattern": {"-": ["p5", "moonshot"]}}]}},
            {"filt": [{"list_name": [1, 2, 3]}, {"list_pattern": ["p5", "moonshot"]}]},
        ),
    ),
)
def test_convert_dash_key_in_dict(dict_a, dict_b):
    # pass
    assert convert_dash_key_in_dict(dict_a) == dict_b


@pytest.mark.parametrize(
    "config_list, expected",
    (
        (["a, b"], ["a", "b"]),
        (["a,b,c"], ["a", "b", "c"]),
        (["single"], ["single"]),
        (["  spaced ,  out "], ["spaced", "out"]),
        ([], []),
        (None, []),
    ),
)
def test_fix_config_list_valid_inputs(config_list, expected):
    assert fix_config_list(config_list) == expected


@pytest.mark.parametrize("bad_first_element", ([53, 176], [None], [("a", "b")]))
def test_fix_config_list_rejects_non_string_first_element(bad_first_element):
    # A non-string first element previously produced a cryptic AttributeError
    # from str.split deeper in the call; it now raises a clear TypeError.
    with pytest.raises(TypeError):
        fix_config_list(bad_first_element)


@pytest.mark.parametrize("text", ("key: scalar\n  key: nested\n", "-: scalar\n  - value\n"))
def test_nested_yaml_values_do_not_append_to_scalars(tmp_path, text):
    from qtop_py.core_yaml_parser import parse

    path = tmp_path / "invalid.yaml"
    path.write_text(text)
    with pytest.raises(ValueError, match="require a list"):
        parse(str(path))


def test_fuzz_discovered_yaml_scalar_conflict_is_a_controlled_rejection(tmp_path):
    from pathlib import Path

    from qtop_py.core_yaml_parser import parse

    seed = Path(__file__).parent / "fuzz_corpus" / "yaml_scalar.hex"
    path = tmp_path / "invalid.yaml"
    path.write_bytes(bytes.fromhex(seed.read_text())[1:])
    with pytest.raises(ValueError, match="require a list"):
        parse(str(path))


@pytest.mark.parametrize("parent,value", [({"x": "scalar"}, ["a"]), ({}, {}), ({}, 2)])
def test_list_continuations_reject_incompatible_container_shapes(parent, value):
    with pytest.raises(ValueError, match="YAML"):
        yaml_parser._extend_list(parent, "x", value)


def test_list_continuation_preserves_text_as_one_item():
    parent = {}
    yaml_parser._extend_list(parent, "x", "text")
    yaml_parser._extend_list(parent, "x", ["next"])
    assert parent == {"x": ["text", "next"]}


@pytest.mark.parametrize(
    "text, line, problem",
    (
        ("a: [1,\n", 1, "[ is never closed"),
        ("a: 1\n\nb: 'x\n", 3, "' is never closed"),
        ("a:\n  - {x: 1\n", 2, "{ is never closed"),
        ("a:\n  - [1\n", 2, "[ is never closed"),
        ("a:\n  - 'two words': x\n", 2, "a key in a list may not contain spaces: \"'two words': x\""),
        ("a: {b: 1}\n", 1, "on a line of its own, not inside {}"),
        ("a:\n  - {'b': 1, c: 2}\n", 2, "on a line of its own, not inside {}"),
        ("# note\nhello\n", 2, "expected 'key:' or 'key: value', not 'hello'"),
        ("a:1\n", 1, "expected 'key:'"),
        ("a:\n\tb: 1\n", 2, "indent with spaces, not tabs"),
        ("a:\n  - x\n\n  - y\n", 4, "a list item must follow its key"),
        ("a:\n    b:\n        c: 1\nd: 2\n", 4, "indentation"),
    ),
)
def test_a_broken_configuration_file_is_refused_with_its_line(tmp_path, text, line, problem):
    from qtop_py.configuration import parse_layer

    path = tmp_path / "qtopconf.yaml"
    path.write_text(text)
    with pytest.raises(ValueError) as refused:
        parse_layer(str(path))
    assert str(refused.value).startswith("line %d of %s: " % (line, path))
    assert problem in str(refused.value)


def test_quotes_around_a_key_are_not_part_of_it(tmp_path):
    path = tmp_path / "quoted.yaml"
    path.write_text("a:\n  'gpu': red\n  \"cpu\": b c\nb:\n  - 'x': y\n  - \"z\":\n      k: v\n")
    assert yaml_parser.parse(str(path), strict=True) == {"a": {"gpu": "red", "cpu": "b c"}, "b": [{"x": "y"}, {"z": {"k": "v"}}]}


def test_lines_that_only_look_broken_are_accepted():
    for line in ("key: a\tb", "- key: 'b: [c'", "- two words", "key: {ranking}", "key: '{a: b}'", "- [a, b]"):
        yaml_parser.check_line(line, after_blank=False)


def test_a_configuration_file_of_comments_changes_nothing(tmp_path):
    from qtop_py.configuration import parse_layer

    path = tmp_path / "qtopconf.yaml"
    path.write_text("# a: 1\n")
    assert parse_layer(str(path)) == {}
