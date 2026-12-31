"""各入口的告警绑定：异常告警经 Handler 回调推送，手动告警经依赖注入取得工具。"""

import tempfile
import unittest
from functools import partial
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import httpx
from fastapi import Depends

import cli
from foundation.entry import host as entry_host
from foundation.entry.cli.command import Command
from foundation.entry.worker.base_worker import BaseWorker
from src.bootstrap import host as project_host
from src.bootstrap.application import create_app
from src.bootstrap.settings import create_exception_handler, load_alarm_settings
from src.utils.alarm_util import AlarmUtil, get_alarm_util
from tests.support import isolated_logging, patched_host, settings


class AlarmReporterTests(unittest.IsolatedAsyncioTestCase):
    async def test_reporter_reads_selected_environment_and_keeps_mode(self):
        with tempfile.TemporaryDirectory() as directory:
            env = Path(directory, "fixture.env")
            env.write_text(
                "APP_NAME=File Project\nAPP_ENV=test\nAPP_TIMEZONE=Asia/Shanghai\n"
                "BEANSTALKD_ALARM_HOST=broker.invalid\nBEANSTALKD_ALARM_TUBE=alarm\n"
            )
            for mode in ("cli", "worker"):
                queue = AsyncMock()
                with (
                    self.subTest(mode=mode),
                    patch.dict(
                        "os.environ", {"APP_NAME": "Environment Project"}, clear=True
                    ),
                    patch("src.utils.alarm_util.BeanstalkQueue", return_value=queue),
                    patch(
                        "foundation.patterns.alarm.time.time", return_value=1700000000
                    ),
                ):
                    report = AlarmUtil.reporter(
                        partial(load_alarm_settings, env), app_mode=mode
                    )
                    await report(ValueError("Fixture"), boundary="cli")
                event = queue.publish.call_args.kwargs["payload"]
                self.assertEqual(event["project"], "File Project")
                self.assertEqual(event["env"], "test")
                self.assertEqual(event["appMode"], mode)
                self.assertEqual(event["time"], "2023-11-15 06:13:20")

    async def test_reporter_ignores_unrelated_invalid_connections(self):
        # 配置错误导致命令失败时，失败告警仍须只凭告警队列配置入队；
        # 未配置邮件连接也不阻断上报。
        with tempfile.TemporaryDirectory() as directory:
            env = Path(directory, "fixture.env")
            env.write_text(
                "APP_NAME=File Project\n"
                "BEANSTALKD_ALARM_HOST=broker.invalid\nBEANSTALKD_ALARM_TUBE=alarm-fixture\n"
                "DATABASE_DEFAULT_HOST=db.invalid\nREDIS_DEFAULT_PORT=invalid\n"
                "S3_DEFAULT_BUCKET=partial-fixture\n"
            )
            queue = AsyncMock()
            with patch(
                "src.utils.alarm_util.BeanstalkQueue", return_value=queue
            ) as create:
                report = AlarmUtil.reporter(
                    partial(load_alarm_settings, env), app_mode="cli"
                )
                await report(ValueError("Fixture"), boundary="cli")
        self.assertEqual(create.call_args.args[0].host, "broker.invalid")
        self.assertEqual(create.call_args.args[0].tube, "alarm-fixture")
        queue.publish.assert_awaited_once()

    async def test_reporter_reads_nothing_until_a_failure_is_reported(self):
        load = Mock()
        AlarmUtil.reporter(load, app_mode="cli")
        load.assert_not_called()


class HttpAlarmBindingsTests(unittest.IsolatedAsyncioTestCase):
    async def test_http_application_binds_web_mode(self):
        queue = AsyncMock()
        with patch("src.utils.alarm_util.BeanstalkQueue", return_value=queue):
            app = create_app(settings(), configure_logs=False)
            alarms = await app.dependency_overrides[get_alarm_util]()
            await alarms.send(message="Fixture")
        self.assertEqual(queue.publish.call_args.kwargs["payload"]["appMode"], "web")

    async def test_explicit_http_callback_is_preserved(self):
        callback = AsyncMock()
        handler = create_exception_handler(report_alarm=callback)
        create_app(settings(), configure_logs=False, exception_handler=handler)
        self.assertIs(handler.report_alarm, callback)
        error = ValueError("fixture")
        await handler.report_external(error, boundary="http", business=False)
        callback.assert_awaited_once_with(error, boundary="http")

    async def test_disabled_automatic_reporting_stays_disabled_after_manual_use(self):
        queue = AsyncMock()
        handler = create_exception_handler()
        with patch("src.utils.alarm_util.BeanstalkQueue", return_value=queue):
            overrides = create_app(
                settings(), configure_logs=False, exception_handler=handler
            ).dependency_overrides
        util = await overrides[get_alarm_util]()
        await util.send(message="Manual fixture", channel="business")
        await handler.report_external(
            ValueError("Automatic fixture"), boundary="http", business=False
        )
        queue.publish.assert_awaited_once()
        self.assertIsNone(handler.report_alarm)

    async def test_http_manual_and_automatic_use_same_producer(self):
        queue = AsyncMock()
        with (
            isolated_logging(),
            patch("src.utils.alarm_util.BeanstalkQueue", return_value=queue),
        ):
            app = create_app(settings(), configure_logs=False)
            alarms = await app.dependency_overrides[get_alarm_util]()

            @app.get("/fixture/manual")
            async def manual(util: AlarmUtil = Depends(get_alarm_util)):
                self.assertIs(util, alarms)
                result = await util.send(message="Manual fixture", channel="http")
                return {"confirmed": result[1]}

            @app.get("/fixture/failure")
            async def failure():
                raise ValueError("Automatic fixture")

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                self.assertEqual((await client.get("/fixture/manual")).status_code, 200)
                with self.assertLogs("app", level="ERROR"):
                    self.assertEqual(
                        (await client.get("/fixture/failure")).status_code, 500
                    )
        self.assertEqual(queue.publish.await_count, 2)


class WorkerAlarmBindingsTests(unittest.TestCase):
    def test_worker_entry_reports_manual_and_automatic_alarms(self):
        queue = AsyncMock()

        class FixtureWorker(BaseWorker):
            name = "fixture"
            description = "Alarm binding fixture"

            async def run_once(
                self, context, util: AlarmUtil = Depends(get_alarm_util)
            ):
                await util.send(message="Manual fixture", channel="worker")
                raise ValueError("Automatic fixture")

        with (
            isolated_logging(),
            tempfile.TemporaryDirectory() as directory,
            patched_host(runtime_dir=Path(directory)),
            patch.object(entry_host, "configure_entry", return_value=settings()),
            patch.object(project_host, "load_alarm_settings", return_value=settings()),
            patch(
                "foundation.entry.worker.discovery.discover_workers",
                return_value={"fixture": FixtureWorker},
            ),
            patch("src.utils.alarm_util.BeanstalkQueue", return_value=queue),
            self.assertLogs("app", level="ERROR"),
        ):
            self.assertEqual(cli.main(["worker", "fixture", "start"]), 1)
        modes = {
            call.kwargs["payload"]["appMode"] for call in queue.publish.call_args_list
        }
        self.assertEqual(queue.publish.await_count, 2)
        self.assertEqual(modes, {"worker"})


class CLIAlarmBindingsTests(unittest.TestCase):
    def test_cli_entry_reports_manual_and_automatic_alarms(self):
        queue = AsyncMock()

        async def command(args, util: AlarmUtil = Depends(get_alarm_util)):
            await util.send(message="Manual fixture", channel="cli")
            raise ValueError("Automatic fixture")

        definition = Command("fixture", "Alarm binding fixture", command)
        with (
            isolated_logging(),
            patch(
                "foundation.entry.cli.discovery.discover_commands",
                side_effect=lambda package: (
                    {"fixture": definition}
                    if package.__name__ == "src.commands"
                    else {}
                ),
            ),
            patch.object(entry_host, "configure_entry", return_value=settings()),
            patch.object(project_host, "load_alarm_settings", return_value=settings()),
            patch("src.utils.alarm_util.BeanstalkQueue", return_value=queue),
            self.assertLogs("app", level="ERROR"),
        ):
            self.assertEqual(cli.main(["fixture"]), 1)
        modes = {
            call.kwargs["payload"]["appMode"] for call in queue.publish.call_args_list
        }
        self.assertEqual(queue.publish.await_count, 2)
        self.assertEqual(modes, {"cli"})
