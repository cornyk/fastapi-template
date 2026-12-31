"""CLI helpers remain independent of service clients and own terminal presentation."""

import io
import json
import subprocess
import sys
import unittest
from contextlib import redirect_stdout

from foundation.core.config.settings import ConfigurationError
from foundation.entry import console
from tests.support import BACKEND


class CLIBoundaryTests(unittest.TestCase):
    def test_discovery_and_worker_control_do_not_load_resources_or_http(self):
        script = """
import sys, tempfile
from pathlib import Path
for name in (
    'aioboto3', 'src.bootstrap.application',
    'src.bootstrap.resources',
):
    sys.modules[name] = None
from dataclasses import replace
import cli
from foundation.entry.host import cli_main
with tempfile.TemporaryDirectory() as folder:
    host = replace(cli.HOST, runtime_dir=Path(folder))
    assert cli_main(host, ['list']) == 0
    assert cli_main(host, ['worker', 'list']) == 0
    assert cli_main(host, ['worker', 'alarm', 'status']) == 3
"""
        result = subprocess.run(
            [sys.executable, "-Bc", script],
            cwd=BACKEND,
            text=True,
            capture_output=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("dev:clean", result.stdout)

    def test_framework_import_does_not_load_unused_service_clients(self):
        script = (
            "import sys,json; import foundation.entry.cli.application; "
            "print(json.dumps([name for name in "
            "('sqlalchemy','sqlmodel','redis','httpx') if name in sys.modules]))"
        )
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=BACKEND,
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        self.assertEqual(json.loads(result.stdout), [])

    def test_health_report_formats_outcomes_and_rejects_empty_configuration(self):
        for report, expected in (({"redis": "ok"}, 0), ({"redis": "unavailable"}, 1)):
            with self.subTest(report=report), redirect_stdout(io.StringIO()) as output:
                self.assertEqual(console.report_health(report), expected)
                self.assertEqual(json.loads(output.getvalue()), report)
        with self.assertRaises(ConfigurationError):
            console.report_health({})
