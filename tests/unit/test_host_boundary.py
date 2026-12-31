"""Host paths and metadata remain independent of the framework source location."""

import argparse
import io
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack, chdir, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from fastapi import FastAPI

import api
import cli
from foundation.core.logging.setup import configure_logging, server_logging
from foundation.core.logging.writer import flush_logs, shutdown_logging
from foundation.entry import host as entry_host
from foundation.entry.console import guarded
from foundation.entry.setup import configure
from foundation.http.application import configure_http
from src.bootstrap import host as project_host
from src.bootstrap.host import HOST
from src.bootstrap.settings import (
    DEFAULT_ENV_FILE,
    RUNTIME_DIR,
    create_exception_handler,
)
from src.common.response_policy import resolve_http_error
from src.exceptions.exception_handler import ExceptionHandler
from src.utils.alarm_util import get_alarm_util
from tests.support import BACKEND, isolated_logging, settings
from tests.support import build_app as create_app


class HostBoundaryTests(unittest.TestCase):
    def test_http_infrastructure_preserves_host_route_table(self):
        app = FastAPI(openapi_url=None)
        routes = list(app.routes)
        configure_http(
            app,
            settings(),
            error_resolver=resolve_http_error,
            exception_handler=create_exception_handler(),
            configure_logs=False,
            dev_console=False,
            log_dir=Path("unused"),
            cache_control=None,
            allow_cross_origin=False,
        )
        self.assertEqual(app.routes, routes)

    def test_foundation_source_runs_without_the_project_host(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            library = root / "library"
            framework = shutil.copytree(
                BACKEND / "foundation",
                library / "foundation",
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
            )
            host = root / "host"
            host.mkdir()
            shutil.copyfile(
                BACKEND / "tests/fixtures/foundation_host.py", host / "main.py"
            )
            before = set(root.rglob("*"))
            # Use the project interpreter for third-party libraries. Its only extra
            # import path is the relocated framework, and the host owns the cwd.
            script = """
import importlib, importlib.util, pathlib, pkgutil, runpy, sys, threading

for name in ("src", "api", "cli"):
    assert importlib.util.find_spec(name) is None, name
# aioboto3 is the S3 provider SDK inside foundation; PIL and sqids stay host-only.
for name in ("tests", "PIL", "sqids"):
    sys.modules[name] = None

threads = threading.active_count()
package = importlib.import_module("foundation")
assert pathlib.Path(package.__file__).parent == pathlib.Path(sys.argv[1])
for module in pkgutil.walk_packages(package.__path__, "foundation."):
    importlib.import_module(module.name)
assert threading.active_count() == threads
runpy.run_path("main.py", run_name="__main__")
"""
            result = subprocess.run(
                [sys.executable, "-sB", "-c", script, str(framework)],
                cwd=host,
                env={"PATH": os.defpath, "PYTHONPATH": str(library)},
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(set(root.rglob("*")), before)

    def test_shell_entrypoints_work_without_activating_the_virtual_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            for name in ("api", "cli"):
                with self.subTest(entry=name):
                    result = subprocess.run(
                        [str(BACKEND / f"{name}.sh"), "--help"],
                        cwd=directory,
                        env={"PATH": "/usr/bin:/bin"},
                        capture_output=True,
                        text=True,
                        timeout=10,
                        check=False,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    # The console's top-level help is its grouped command list.
                    self.assertIn("usage:", result.stdout.lower())

    def test_shell_entrypoints_preserve_arguments_pid_working_directory_and_exit_code(
        self,
    ):
        with tempfile.TemporaryDirectory(prefix="entry points ") as directory:
            project = Path(directory)
            (project / ".venv").symlink_to(BACKEND / ".venv", target_is_directory=True)
            for name in ("api", "cli"):
                with self.subTest(entry=name):
                    script = project / f"{name}.sh"
                    shutil.copy2(BACKEND / script.name, script)
                    (project / f"{name}.py").write_text(
                        "import json, os, sys\n"
                        "print(json.dumps([sys.argv[1:], os.getpid(), os.getcwd()]))\n"
                        "sys.exit(7)\n"
                    )
                    arguments = ["--env-file", "path with spaces.env", "", "$literal"]
                    with subprocess.Popen(
                        [str(script), *arguments],
                        cwd=BACKEND,
                        env={"PATH": "/usr/bin:/bin"},
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                    ) as process:
                        stdout, stderr = process.communicate(timeout=10)
                        self.assertEqual(process.returncode, 7, stderr)
                        self.assertEqual(
                            json.loads(stdout), [arguments, process.pid, str(BACKEND)]
                        )

    def test_shell_entrypoints_report_missing_virtual_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            for name in ("api", "cli"):
                with self.subTest(entry=name):
                    script = Path(directory, f"{name}.sh")
                    shutil.copy2(BACKEND / script.name, script)
                    result = subprocess.run(
                        [str(script), "--help"],
                        env={"PATH": "/usr/bin:/bin"},
                        capture_output=True,
                        text=True,
                        timeout=10,
                        check=False,
                    )
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stdout, "")
                    self.assertIn(
                        "Project virtual environment is missing", result.stderr
                    )

    def test_entrypoints_run_directly_with_the_project_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            environment = os.environ | {
                "PATH": str(BACKEND / ".venv/bin") + os.pathsep + os.environ["PATH"]
            }
            for name in ("api.py", "cli.py"):
                with self.subTest(entry=name):
                    result = subprocess.run(
                        [str(BACKEND / name), "--help"],
                        cwd=directory,
                        env=environment,
                        capture_output=True,
                        text=True,
                        timeout=10,
                        check=False,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    # The console's top-level help is its grouped command list.
                    self.assertIn("usage:", result.stdout.lower())

    def test_settings_do_not_read_working_directory_without_an_explicit_file(self):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, ".env").write_text("APP_ENV=staging\n")
            result = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import json; from foundation.core.config.settings import load_settings; "
                        "print(json.dumps(load_settings().app_env))"
                    ),
                ],
                cwd=directory,
                env=os.environ | {"PYTHONPATH": str(BACKEND)},
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            )
        self.assertEqual(json.loads(result.stdout), "development")

    def test_explicit_log_directory_is_shared_by_setup_and_server_configuration(self):
        with isolated_logging() as directory, ExitStack() as cleanup:
            path = directory / "host-logs"
            cleanup.callback(shutdown_logging, directory=path)
            with patch("foundation.entry.setup.load_settings", return_value=settings()):
                configure(None, log_dir=path)
            logging.getLogger("app").info("host-selected-destination")
            self.assertTrue(flush_logs(directory=path))
            self.assertIn(
                "host-selected-destination",
                next(path.glob("app_[0-9]*.log")).read_text(),
            )
            config = server_logging("INFO", log_dir=path)
            self.assertEqual(config["handlers"]["server"]["directory"], str(path))
            self.assertEqual(config["handlers"]["errors"]["directory"], str(path))

    def test_framework_metadata_is_supplied_by_host(self):
        app = create_app(
            settings(),
            error_resolver=resolve_http_error,
            configure_logs=False,
            title="Host contract",
            version="7.2.1",
            exception_handler=create_exception_handler(),
        )
        self.assertEqual(
            app.openapi()["info"], {"title": "Host contract", "version": "7.2.1"}
        )

    def test_direct_logging_accepts_a_host_destination(self):
        with isolated_logging() as directory:
            configure_logging("INFO", log_dir=directory)
            logging.getLogger("app").info("direct-host-output")
            self.assertTrue(flush_logs(directory=directory))
            self.assertIn(
                "direct-host-output",
                next(directory.glob("app_[0-9]*.log")).read_text(),
            )

    def test_entrypoints_keep_project_paths_from_another_working_directory(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            with (
                patch("foundation.entry.server.runner.APIProcess") as process,
                patch.object(
                    entry_host, "configure_entry", return_value=settings()
                ) as setup,
                patch.object(entry_host, "run_production") as serve,
                patch(
                    "foundation.entry.server.runner.guarded",
                    side_effect=lambda operation, **kwargs: operation(),
                ) as guard,
                redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(api.main(["start"]), 0)
            process.assert_called_once_with(RUNTIME_DIR)
            setup.assert_called_once_with(
                HOST, str(DEFAULT_ENV_FILE), kind="api", dev_console=False
            )
            serve.assert_called_once_with(HOST, setup.return_value)
            self.assertIsInstance(
                guard.call_args.kwargs["exception_handler"], ExceptionHandler
            )
            with patch.object(entry_host, "run_cli", return_value=0) as run:
                self.assertEqual(cli.main(["list"]), 0)
            options = run.call_args.kwargs
            self.assertEqual(options["env_file"], DEFAULT_ENV_FILE)
            # 异常告警出错时才读取所选 env；手动告警依赖不在绑定时读取配置。
            with patch.object(
                project_host, "load_alarm_settings", side_effect=AssertionError("read")
            ) as load:
                handler = options["exception_handler_factory"](str(DEFAULT_ENV_FILE))
                bindings = options["dependency_overrides_factory"](
                    argparse.Namespace(env_file=str(DEFAULT_ENV_FILE))
                )
            load.assert_not_called()
            self.assertIsInstance(handler, ExceptionHandler)
            self.assertIsNotNone(handler.report_alarm)
            self.assertIn(get_alarm_util, bindings)
            # 命令日志写入 cli_ 前缀文件并使用 CLI 的保留天数。
            with patch.object(entry_host, "configure") as configure_logs:
                options["load_settings"](str(DEFAULT_ENV_FILE))
            self.assertEqual(configure_logs.call_args.kwargs["log_entry"], "cli")
            self.assertIs(configure_logs.call_args.kwargs["load"], HOST.load_settings)
            # worker 子命令绑定同一套宿主路径。
            worker_options = options["workers"].keywords
            self.assertEqual(worker_options["env_file"], DEFAULT_ENV_FILE)
            self.assertEqual(worker_options["runtime_dir"], RUNTIME_DIR)
            self.assertEqual(
                [worker.name for worker in worker_options["builtin_workers"]],
                ["schedule"],
            )

    def test_startup_failure_uses_host_log_directory_before_configuration(self):
        def fail():
            raise RuntimeError("fixture startup failure")

        with isolated_logging() as directory, ExitStack() as cleanup:
            destination = directory / "failure-logs"
            cleanup.callback(shutdown_logging, directory=destination)
            with patch.object(logging.getLogger("app"), "handlers", []):
                self.assertEqual(
                    guarded(
                        fail,
                        exception_handler=create_exception_handler(log_dir=destination),
                    ),
                    1,
                )
            output = next(destination.glob("error_*.log")).read_text()
            self.assertIn("fixture startup failure", output)
