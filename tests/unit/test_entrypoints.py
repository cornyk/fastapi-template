"""Process entrypoints, flags, server dispatch and safe configuration failures."""

import os
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import api
from foundation.entry import host as entry_host
from foundation.entry.process import APIProcess
from foundation.entry.server import runner as server
from tests.support import BACKEND, ENV, settings


class EntrypointTests(unittest.TestCase):
    def setUp(self):

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        for target, name, value in [
            (
                server,
                "APIProcess",
                lambda directory_override: APIProcess(directory.name),
            ),
            (api, "HOST", replace(api.HOST, log_dir=Path(directory.name))),
        ]:
            patched = patch.object(target, name, value)
            patched.start()
            self.addCleanup(patched.stop)

    def test_api_dev_and_start_dispatch_to_respective_servers(self):

        config = settings(API_HOST="0.0.0.0", API_PORT="9001", APP_ENV="production")
        calls = []
        with (
            patch.object(entry_host, "configure_entry", return_value=config),
            patch.object(
                entry_host,
                "serve_development",
                side_effect=lambda value, **kw: calls.append(("dev", value)),
            ),
            patch.object(
                entry_host,
                "serve_production",
                side_effect=lambda value, **kw: calls.append(("start", value)),
            ),
        ):
            self.assertEqual(api.main(["dev"]), 0)
            self.assertEqual(api.main(["start"]), 0)
        self.assertEqual(calls, [("dev", config), ("start", config)])
        result = self.run_cli("api.py")
        self.assertEqual(result.returncode, 2)

    def test_api_start_is_independent_of_app_environment(self):

        with (
            patch.object(entry_host, "configure_entry", return_value=settings()),
            patch.object(entry_host, "serve_production") as production,
        ):
            self.assertEqual(api.main(["start"]), 0)
            production.assert_called_once()

    def test_auto_worker_count_uses_available_cpu_with_safe_cap(self):

        with patch.object(
            server.os, "sched_getaffinity", return_value=set(range(16)), create=True
        ):
            self.assertEqual(server.api_worker_count(settings()), 4)
            self.assertEqual(server.api_worker_count(settings(API_WORKERS="2")), 2)

    def test_start_configures_gunicorn_with_uvicorn_worker(self):

        options = {}
        expected_app = object()

        class FakeBaseApplication:
            def __init__(self):
                self.cfg = SimpleNamespace(
                    set=lambda key, value: options.update({key: value})
                )

            def run(self):
                self.load_config()
                options["app"] = self.load()

        modules = {
            name: ModuleType(name)
            for name in ["gunicorn", "gunicorn.app", "gunicorn.app.base"]
        }
        modules["gunicorn.app.base"].BaseApplication = FakeBaseApplication
        config = settings(
            API_HOST="0.0.0.0",
            API_PORT="9001",
            API_WORKERS="2",
            API_FORWARDED_ALLOW_IPS="172.17.0.1,::1",
        )
        with (
            patch.dict(sys.modules, modules),
            patch.object(entry_host, "configure_entry", return_value=config),
            patch("src.bootstrap.application.create_app", return_value=expected_app),
        ):
            self.assertEqual(api.main(["start"]), 0)
        self.assertEqual(options["bind"], "0.0.0.0:9001")
        self.assertEqual(options["workers"], 2)
        self.assertEqual(options["worker_class"], "uvicorn_worker.UvicornWorker")
        self.assertIs(options["app"], expected_app)
        self.assertEqual(options["graceful_timeout"], 30)
        # Longer than nginx's 60 s idle upstream default, so the proxy closes first.
        self.assertGreater(options["keepalive"], 60)
        self.assertFalse(options["capture_output"])
        self.assertNotIn("console", options["logconfig_dict"]["handlers"])
        self.assertIsNone(options["errorlog"])
        self.assertTrue(options["control_socket_disable"])
        # Set from the env file so Gunicorn never falls back to its process
        # environment default; the Uvicorn worker trusts only these peers.
        self.assertEqual(options["forwarded_allow_ips"], "172.17.0.1,::1")

    def test_api_uses_only_configured_listener(self):

        calls = []
        config = settings(API_HOST="0.0.0.0", API_PORT="9001")
        with (
            patch.object(entry_host, "configure_entry", return_value=config),
            patch("src.bootstrap.application.create_app", return_value=object()),
            patch(
                "foundation.entry.server.reload.run_reloading_factory",
                side_effect=lambda app, **kwargs: calls.append(kwargs),
            ),
        ):
            self.assertEqual(api.main(["dev"]), 0)
        self.assertEqual(
            [(call["host"], call["port"]) for call in calls], [("0.0.0.0", 9001)]
        )
        self.assertTrue(calls[0]["proxy_headers"])
        self.assertEqual(calls[0]["forwarded_allow_ips"], ["127.0.0.1", "::1"])
        for flag, value in [("--host", "127.0.0.1"), ("--port", "8001")]:
            with self.subTest(flag=flag):
                result = self.run_cli("api.py", flag, value)
                self.assertEqual(result.returncode, 2)
                self.assertIn("api.py: error:", result.stderr)

    def run_cli(self, *args):
        env = {key: value for key, value in os.environ.items() if key not in ENV}
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        return subprocess.run(
            [sys.executable, *args],
            cwd=BACKEND,
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

    def test_help_is_available_without_connections_or_installed_sdks(self):
        for arguments in (["api.py"], ["cli.py"], ["cli.py", "worker"]):
            with self.subTest(arguments=arguments):
                result = self.run_cli(*arguments, "--help")
                self.assertEqual(result.returncode, 0, result.stderr)
                # The console's top-level help is its grouped command list.
                self.assertIn("usage:", result.stdout.lower())

    def test_api_rejects_service_check_at_argument_parsing(self):
        result = self.run_cli("api.py", "--env-file", os.devnull, "--check")
        self.assertEqual(result.returncode, 2)
        self.assertIn("usage:", result.stderr)

    def test_cli_lists_registered_commands_without_opening_connections(self):
        result = self.run_cli("cli.py", "list")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("check:services", result.stdout)

    def test_missing_config_exits_nonzero_without_traceback(self):
        result = self.run_cli(
            "cli.py", "check:services", "--env-file", "/nonexistent/.env"
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("Configuration file not found", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_empty_config_has_no_services_to_check(self):
        result = self.run_cli("cli.py", "check:services", "--env-file", os.devnull)
        self.assertEqual(result.returncode, 2)
        self.assertIn("No service connections configured", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_unknown_cli_command_fails_before_configuration(self):
        result = self.run_cli("cli.py", "missing-task")
        self.assertEqual(result.returncode, 2)
        self.assertIn("invalid choice", result.stderr)


if __name__ == "__main__":
    unittest.main()
