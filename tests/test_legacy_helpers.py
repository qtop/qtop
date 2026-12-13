## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Stdlib-only compatibility checks for Python 3.6+ and PyPy."""

import importlib
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from xml.etree import ElementTree as etree

from qtop_py import core_safety as safety
from qtop_py.core_api import BackendOptions
from qtop_py.core_source_trace import TraceMasker
from qtop_py.plugins.sge import SGEBatchSystem, SGEStatExtractor
from tools import validate_pbs_samples


class ArchivedPBSCompatibility(unittest.TestCase):
    def test_render_sample_uses_supported_subprocess_arguments(self):
        real_run = subprocess.run

        def scheduler_output(command, **kwargs):
            return real_run([sys.executable, "-c", "print('scheduler frame')"], **kwargs)

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with patch.object(validate_pbs_samples.subprocess, "run", side_effect=scheduler_output):
                result = validate_pbs_samples.render_sample(output / "trace", output)
            self.assertEqual(result["sample"], "trace")
            self.assertEqual((output / "trace.ans").read_text(), "scheduler frame\n")


class SchedulerXMLCompatibility(unittest.TestCase):
    def test_rejects_dtds_before_entity_expansion(self):
        declarations = [
            '<!DOCTYPE job_info [<!ENTITY x "expanded">]><job_info>&x;</job_info>',
            '<!DOCTYPE job_info [<!ENTITY a "x"><!ENTITY b "&a;&a;">]><job_info>&b;</job_info>',
            '<!DOCTYPE job_info SYSTEM "file:///nonexistent"><job_info/>',
            '<!DOCTYPE job_info [<!ENTITY x SYSTEM "file:///nonexistent">]><job_info>&x;</job_info>',
            "<!DOCTYPE job_info><job_info/>",
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "qstat.xml"
            extractor = SGEStatExtractor({}, BackendOptions())
            for encoding in ("utf-8", "utf-16", "utf-16-be"):
                for xml in declarations:
                    with self.subTest(encoding=encoding, xml=xml):
                        path.write_bytes(xml.encode(encoding))
                        with self.assertRaisesRegex(etree.ParseError, "DTD declarations are not supported"):
                            extractor.get_xml_tree(str(path))
                        with self.assertRaisesRegex(etree.ParseError, "DTD declarations are not supported"):
                            SGEBatchSystem({}, {}, extractor.options).mask_source_trace("sge_file", path.read_bytes(), TraceMasker({}))

    def test_predefined_entities_remain_supported(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "qstat.xml"
            extractor = SGEStatExtractor({}, BackendOptions())
            for encoding in ("utf-8", "utf-16", "utf-16-be"):
                with self.subTest(encoding=encoding):
                    path.write_bytes("<root>alice &amp; bob</root>".encode(encoding))
                    _, root = extractor.get_xml_tree(str(path))
                    self.assertEqual(root.text, "alice & bob")

    def test_parser_enforces_input_budgets(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "qstat.xml"
            path.write_text("<root><child/><child/></root>")
            extractor = SGEStatExtractor({}, BackendOptions())
            for name, limit in (("MAX_INPUT_BYTES", 8), ("MAX_DEPTH", 1), ("MAX_ITEMS", 2)):
                with self.subTest(limit=name), patch.object(safety, name, limit):
                    with self.assertRaisesRegex(etree.ParseError, "XML input exceeds"):
                        extractor.get_xml_tree(str(path))


class RuntimeImportCompatibility(unittest.TestCase):
    def test_qtop_preserves_extracted_public_helpers(self):
        from qtop_py import qtop

        owners = (
            ("qtop_py.ui.terminal", "raw_mode calculate_term_size wait_for_keypress_or_autorefresh"),
            ("qtop_py.user_details", "MVU_resolve_user_details"),
            ("qtop_py.ui.effects", "MVU_effects"),
            ("qtop_py.schedulers.registry", "discover_qtop_batch_systems"),
            ("qtop_py.runtime", "RunPaths get_output_size init_dirs pick_frames_to_replay MVU_export_snapshot"),
            ("qtop_py.core_errors", "NoSchedulerFound SchedulerNotSpecified InvalidScheduler"),
        )
        for path, names in owners:
            owner = importlib.import_module(path)
            for name in names.split():
                with self.subTest(helper=name):
                    self.assertIs(getattr(qtop, name), getattr(owner, name))

    def test_qtop_no_longer_binds_helpers_only_its_tests_used(self):
        from qtop_py import qtop

        ## removed in 0.9.20261128; import them from their owning modules
        for name in ("fetch_scheduler_files", "execute_shell_batch_commands", "navigate_prompt", "get_primary_group_names", "termios"):
            with self.subTest(helper=name):
                self.assertFalse(hasattr(qtop, name))
        self.assertFalse(hasattr(qtop, "MVU_collect_snapshot"))  # removed in 0.9.20261207; use qtop_py.schedulers.collector
