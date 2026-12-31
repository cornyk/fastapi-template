"""Console policy is chosen by the command mode; all modes retain file logs."""

import importlib
import io
import json
import logging
import logging.config
import os
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

from gunicorn.config import Config as GunicornConfig
from gunicorn.glogging import Logger
from uvicorn.supervisors.watchfilesreload import FileFilter

import api
from foundation.core.logging.setup import configure_logging, server_logging
from foundation.core.logging.writer import flush_logs, shutdown_logging
from foundation.entry import host as entry_host
from foundation.entry import setup
from foundation.entry.console import guarded
from foundation.entry.process import APIProcess, ProcessError
from foundation.entry.server.reload import FactoryConfig
from src.bootstrap import host as project_host
from src.bootstrap.settings import create_exception_handler
from tests.support import BACKEND, isolated_logging, patched_host, settings

# 开发热重载子进程按此路径导入宿主描述。
HOST_PATH = "src.bootstrap.host:HOST"


class ConsoleModeTests(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(isolated_logging())
        for name in (
            "uvicorn",
            "uvicorn.error",
            "uvicorn.access",
            "gunicorn.error",
            "gunicorn.access",
        ):
            logger = logging.getLogger(name)
            self.enterContext(patch.object(logger, "handlers", []))
            for attribute in ("level", "propagate", "disabled"):
                self.enterContext(
                    patch.object(logger, attribute, getattr(logger, attribute))
                )

            def close_handlers(logger=logger):
                for handler in logger.handlers:
                    handler.close()

            self.addCleanup(close_handlers)

    def emit_logs(self):
        logging.getLogger("app").info("application-info")
        logging.getLogger("app").warning("application-warning")
        logging.getLogger("access").info("access-entry")
        logging.getLogger("sql").info("SELECT 42")
        logging.getLogger("redis").info("GET 'fixture-key'")
        try:
            raise ValueError("example failure")
        except ValueError:
            logging.getLogger("sql_err").exception("sql-failed")
            logging.getLogger("redis_err").exception("redis-failed")
            logging.getLogger("app").exception("application-failed")
            logging.getLogger().exception("library-failed")

    def test_default_logging_is_file_only_including_exceptions(self):
        terminal = io.StringIO()
        with redirect_stderr(terminal):
            configure_logging("INFO", log_dir=self.directory)
            self.emit_logs()
        self.assertTrue(flush_logs())
        self.assertEqual(terminal.getvalue(), "")
        self.assertIn(
            "application-info", next(self.directory.glob("app_[0-9]*.log")).read_text()
        )
        for category, message in [
            ("access", "access-entry"),
            ("sql", "SELECT 42"),
            ("sql_err", "sql-failed"),
            ("redis", "GET 'fixture-key'"),
            ("redis_err", "redis-failed"),
            ("error", "application-failed"),
        ]:
            content = next(self.directory.glob(f"{category}_[0-9]*.log")).read_text()
            self.assertIn(message, content)
            if category in {"sql_err", "redis_err", "error"}:
                self.assertIn("Traceback (most recent call last):", content)
        self.assertIn(
            "library-failed", next(self.directory.glob("error_[0-9]*.log")).read_text()
        )

    def test_dev_console_has_sql_and_exception_stacks_but_no_access_or_normal_logs(
        self,
    ):
        terminal = io.StringIO()
        with redirect_stderr(terminal):
            configure_logging("INFO", log_dir=self.directory, dev_console=True)
            self.emit_logs()
        output = terminal.getvalue()
        for value in (
            "SELECT 42",
            "sql-failed",
            "GET 'fixture-key'",
            "redis-failed",
            "application-failed",
            "library-failed",
            "Traceback (most recent call last):",
            "ValueError: example failure",
        ):
            self.assertIn(value, output)
        for value in ("application-info", "application-warning", "access-entry"):
            self.assertNotIn(value, output)

    def test_switching_from_dev_to_default_removes_owned_console_handlers(self):
        terminal = io.StringIO()
        with redirect_stderr(terminal):
            configure_logging("INFO", log_dir=self.directory, dev_console=True)
            configure_logging("INFO", log_dir=self.directory, dev_console=True)
            logging.getLogger("sql").info("dev-query")
            configure_logging("INFO", log_dir=self.directory)
            self.emit_logs()
        self.assertEqual(terminal.getvalue().count("dev-query"), 1)
        self.assertNotIn("SELECT 42", terminal.getvalue())
        self.assertNotIn("application-failed", terminal.getvalue())
        self.assertTrue(flush_logs())
        sql = next(self.directory.glob("sql_[0-9]*.log")).read_text()
        self.assertEqual(sql.count("SELECT 42"), 1)

    def test_common_cli_defaults_and_app_environment_do_not_enable_console(self):
        for mode, environment in [
            (None, "development"),
            ("start", "development"),
            (None, "staging"),
            ("start", "staging"),
            ("dev", "staging"),
            ("dev", "production"),
        ]:
            with self.subTest(mode=mode, environment=environment):
                args = SimpleNamespace(env_file="unused")
                if mode is not None:
                    args.mode = mode
                terminal = io.StringIO()
                with (
                    redirect_stderr(terminal),
                    patch.object(
                        setup,
                        "load_settings",
                        return_value=settings(APP_ENV=environment),
                    ),
                ):
                    setup.configure(
                        args.env_file, log_dir=self.directory, dev_console=mode == "dev"
                    )
                    logging.getLogger("sql").info("cli-query")
                self.assertEqual("cli-query" in terminal.getvalue(), mode == "dev")

    def test_dev_server_configuration_keeps_sql_and_error_console_after_app_creation(
        self,
    ):
        terminal = io.StringIO()

        def serve(app, **options):
            self.assertIsInstance(app, str)
            logging.config.dictConfig(options["log_config"])
            module, name = app.split(":")
            getattr(importlib.import_module(module), name)(**options["factory_kwargs"])
            self.emit_logs()
            logging.getLogger("uvicorn.error").info("server-started")
            try:
                raise RuntimeError("server failure")
            except RuntimeError:
                logging.getLogger("uvicorn.error").exception("server-failed")

        with (
            redirect_stderr(terminal),
            patch(
                "foundation.entry.server.reload.run_reloading_factory",
                side_effect=serve,
            ),
            patched_host(
                load_settings=Mock(return_value=settings(APP_ENV="production"))
            ),
        ):
            entry_host.run_development(
                project_host.HOST, settings(APP_ENV="production")
            )
        output = terminal.getvalue()
        self.assertIn("SELECT 42", output)
        self.assertIn("server-failed", output)
        self.assertIn("RuntimeError: server failure", output)
        self.assertEqual(output.count("server-started"), 1)
        self.assertNotIn("access-entry", output)

    def test_dev_reload_preserves_custom_environment_file_and_restores_parent_environment(
        self,
    ):
        env_file = self.directory / "custom.env"
        env_file.write_text("")
        before = dict(os.environ)

        def serve(app, **options):
            module, name = app.split(":")
            getattr(importlib.import_module(module), name)(**options["factory_kwargs"])
            raise RuntimeError("server failed")

        with (
            patch(
                "foundation.entry.server.reload.run_reloading_factory",
                side_effect=serve,
            ),
            patched_host(load_settings=Mock(return_value=settings())) as changed,
            self.assertRaisesRegex(RuntimeError, "server failed"),
        ):
            entry_host.run_development(changed, settings(), env_file=env_file)
        changed.load_settings.assert_called_once_with(str(env_file.resolve()))
        self.assertEqual(dict(os.environ), before)

    def test_dev_reload_filters_runtime_dependencies_and_tests_from_any_working_directory(
        self,
    ):

        backend = BACKEND

        def serve(app, **options):
            config = FactoryConfig(app, **options)
            self.assertEqual(config.reload_dirs, [backend])
            include = FileFilter(config)
            for path in (
                "api.py",
                "foundation/core/logging/setup.py",
                "src/controllers/health_controller.py",
            ):
                self.assertTrue(include(backend / path), path)
            for path in (
                ".venv/lib/example.py",
                "runtime/example.py",
                "tests/unit/test_api.py",
                "runtime/logs/server_20261029.log",
                ".env",
            ):
                self.assertFalse(include(backend / path), path)

        with (
            patch(
                "foundation.entry.server.reload.run_reloading_factory",
                side_effect=serve,
            ),
            patch("pathlib.Path.cwd", return_value=self.directory),
        ):
            entry_host.run_development(project_host.HOST, settings())

    def test_dev_factory_import_failure_is_preserved_and_persisted_once(self):
        config = settings()
        terminal = io.StringIO()
        with (
            redirect_stderr(terminal),
            patched_host(load_settings=Mock(return_value=config)),
            patch(
                "src.bootstrap.application.create_app",
                side_effect=RuntimeError("password=private-password"),
            ),
            self.assertRaises(SystemExit) as exit_error,
        ):
            entry_host.create_dev_app(host=HOST_PATH)
        self.assertEqual(exit_error.exception.code, 1)
        console = terminal.getvalue()
        self.assertTrue(flush_logs())
        errors = next(self.directory.glob("error_*.log")).read_text()
        for output in (console, errors):
            self.assertIn("RuntimeError", output)
            self.assertIn("Traceback (most recent call last):", output)
            self.assertIn("private-password", output)
            self.assertEqual(output.count("system_error boundary=api_startup"), 1)

    def test_dev_configuration_failure_uses_project_reporter_and_console(self):
        terminal = io.StringIO()
        with (
            redirect_stderr(terminal),
            patch.object(logging.getLogger("app"), "handlers", []),
            patched_host(
                load_settings=Mock(side_effect=ValueError("fixture config failure"))
            ),
            self.assertRaises(SystemExit) as result,
        ):
            entry_host.create_dev_app(host=HOST_PATH)
        self.assertEqual(result.exception.code, 1)
        self.assertTrue(flush_logs())
        errors = next(self.directory.glob("error_*.log")).read_text()
        for output in (terminal.getvalue(), errors):
            self.assertEqual(output.count("system_error boundary=api_startup"), 1)
            self.assertIn("ValueError: fixture config failure", output)

    def test_restart_rejects_incomplete_metadata_before_loading_configuration(self):
        process = APIProcess(self.directory / "invalid-restart")
        process.directory.mkdir()
        process.state_path.write_text(json.dumps({"mode": "dev", "env_file": "unused"}))
        with (
            redirect_stdout(io.StringIO()),
            patch("foundation.entry.server.runner.APIProcess", return_value=process),
            patch.object(
                entry_host, "configure_entry", return_value=settings()
            ) as configure,
            patch.object(
                process, "stop", side_effect=ProcessError("Invalid state")
            ) as stop,
        ):
            self.assertEqual(api.main(["restart"]), 1)
        configure.assert_not_called()
        stop.assert_not_called()

    def test_restart_restores_console_policy_before_stopping_and_serving(self):
        for mode in ("dev", "start"):
            with self.subTest(mode=mode):
                process = APIProcess(self.directory / mode)
                process.directory.mkdir(parents=True, exist_ok=True)
                state = {
                    "pid": os.getpid(),
                    "identity": "a" * 32,
                    "mode": mode,
                    "env_file": "unused",
                    "timeout": 30,
                }
                process.state_path.write_text(json.dumps(state))

                def stop(process=process, state=state):
                    logging.getLogger("sql").info("before-stop")
                    process.state_path.unlink()
                    return state

                def serve(host, config, **kwargs):
                    logging.getLogger("sql").info("after-restart")

                terminal = io.StringIO()
                with (
                    redirect_stderr(terminal),
                    redirect_stdout(io.StringIO()),
                    patch(
                        "foundation.entry.server.runner.APIProcess",
                        return_value=process,
                    ),
                    patch(
                        "src.bootstrap.settings.load_settings", return_value=settings()
                    ),
                    patch.object(process, "stop", side_effect=stop),
                    patch.object(entry_host, "run_development", side_effect=serve),
                    patch.object(entry_host, "run_production", side_effect=serve),
                ):
                    self.assertEqual(api.main(["restart"]), 0)
                for message in ("before-stop", "after-restart"):
                    self.assertEqual(message in terminal.getvalue(), mode == "dev")

    def test_guarded_runtime_error_prints_traceback_once_in_file_only_mode(self):
        # 文件日志模式不向终端输出日志；边界只打印一次调用栈，避免命令静默失败。
        def fail():
            raise RuntimeError("example failure")

        terminal = io.StringIO()
        with redirect_stderr(terminal):
            configure_logging("INFO", log_dir=self.directory)
            self.assertEqual(
                guarded(fail, exception_handler=create_exception_handler()), 1
            )
        self.assertIn("Traceback (most recent call last)", terminal.getvalue())
        self.assertEqual(terminal.getvalue().count("RuntimeError: example failure"), 1)
        self.assertIn(
            "RuntimeError: example failure",
            next(self.directory.glob("error_[0-9]*.log")).read_text(),
        )

    def test_production_server_is_file_only_even_with_development_app_environment(self):

        test = self

        class Application:
            def __init__(self):
                self.cfg = GunicornConfig()

            def run(self):
                self.load_config()
                Logger(self.cfg)
                self.load()
                test.emit_logs()
                logging.getLogger("gunicorn.error").error("production-server-failed")

        terminal = io.StringIO()
        with (
            redirect_stderr(terminal),
            patch("gunicorn.app.base.BaseApplication", Application),
        ):
            entry_host.run_production(
                project_host.HOST, settings(APP_ENV="development")
            )
        self.assertTrue(flush_logs())
        self.assertEqual(terminal.getvalue(), "")
        self.assertIn(
            "SELECT 42", next(self.directory.glob("sql_[0-9]*.log")).read_text()
        )
        self.assertIn(
            "production-server-failed",
            next(self.directory.glob("server_[0-9]*.log")).read_text(),
        )
        self.assertFalse((self.directory / "server.log").exists())
        errors = next(self.directory.glob("error_[0-9]*.log")).read_text()
        self.assertEqual(errors.count("library-failed"), 1)

    def test_production_app_load_failure_uses_project_reporting(self):
        # A worker must select its own destination before importing the app,
        # even when a parent/embedded host has already configured another one.
        previous = self.directory / "previous"
        self.addCleanup(shutdown_logging, directory=previous)
        configure_logging("INFO", log_dir=previous)

        class Application:
            def __init__(self):
                self.cfg = GunicornConfig()

            def run(self):
                self.load_config()
                Logger(self.cfg)
                self.load()

        terminal = io.StringIO()
        with (
            redirect_stderr(terminal),
            patch("gunicorn.app.base.BaseApplication", Application),
            patch(
                "src.bootstrap.application.create_app",
                side_effect=ValueError("fixture boot detail"),
            ),
            self.assertRaisesRegex(RuntimeError, "Application startup failed"),
        ):
            entry_host.run_production(project_host.HOST, settings())
        self.assertEqual(terminal.getvalue(), "")
        self.assertTrue(flush_logs())
        errors = next(self.directory.glob("error_*.log")).read_text()
        self.assertEqual(errors.count("system_error boundary=api_startup"), 1)
        self.assertIn("ValueError: fixture boot detail", errors)

    def test_process_control_failure_reports_without_resetting_console_policy(self):
        configure_logging("INFO", log_dir=self.directory, dev_console=True)
        terminal = io.StringIO()
        with (
            redirect_stderr(terminal),
            redirect_stdout(io.StringIO()),
            patch.object(
                APIProcess,
                "control",
                side_effect=ProcessError("fixture control failure"),
            ),
        ):
            # Reconfigure after redirect so the console handler owns this fixture stream.
            configure_logging("INFO", log_dir=self.directory, dev_console=True)
            self.assertEqual(api.main(["dev"]), 1)
        self.assertTrue(flush_logs())
        errors = next(self.directory.glob("error_*.log")).read_text()
        self.assertEqual(errors.count("business_error boundary=api"), 1)
        self.assertIn("fixture control failure", terminal.getvalue())

    def test_server_logs_switch_dates_without_restarting_uvicorn_or_gunicorn(self):

        terminal = io.StringIO()
        with redirect_stderr(terminal):
            for dev in (False, True):
                with self.subTest(dev=dev):
                    config = server_logging(
                        "INFO", log_dir=self.directory, dev_console=dev
                    )
                    if dev:
                        logging.config.dictConfig(config)
                        logger = logging.getLogger("uvicorn.error")
                    else:
                        gunicorn = GunicornConfig()
                        gunicorn.set("errorlog", None)
                        gunicorn.set("logconfig_dict", config)
                        Logger(gunicorn)
                        logger = logging.getLogger("gunicorn.error")
                    for day in (28, 29):
                        record = logging.LogRecord(
                            logger.name,
                            logging.INFO,
                            "",
                            0,
                            f"day-{day}-{dev}",
                            (),
                            None,
                        )
                        record.created = datetime(
                            2026, 10, day, 23, 59, 59, tzinfo=UTC
                        ).timestamp()
                        logger.handle(record)
                    self.assertTrue(flush_logs())
                    for day in (28, 29):
                        content = (
                            self.directory / f"server_202610{day}.log"
                        ).read_text()
                        self.assertEqual(content.count(f"day-{day}-{dev}"), 1)
                        other = 29 if day == 28 else 28
                        self.assertNotIn(f"day-{other}-", content)
        for day in (28, 29):
            self.assertEqual(terminal.getvalue().count(f"day-{day}-True"), 1)
            self.assertNotIn(f"day-{day}-False", terminal.getvalue())
        self.assertFalse((self.directory / "server.log").exists())

    def test_invalid_restart_state_is_file_only_without_raw_parser_details(self):
        process = APIProcess(self.directory / "broken-state")
        process.directory.mkdir()
        process.state_path.write_text("invalid json")
        terminal = io.StringIO()
        with (
            redirect_stderr(terminal),
            patch.object(logging.getLogger("app"), "handlers", []),
            patch("foundation.entry.server.runner.APIProcess", return_value=process),
        ):
            try:
                self.assertEqual(api.main(["restart"]), 1)
            finally:
                for handler in logging.getLogger("app").handlers:
                    handler.close()
        self.assertEqual(terminal.getvalue(), "")
        errors = next(self.directory.glob("error_[0-9]*.log")).read_text()
        self.assertIn("business_error", errors)
        self.assertIn("Cannot identify the running API", errors)
        self.assertNotIn("Traceback (most recent call last):", errors)
        self.assertNotIn("JSONDecodeError", errors)
