"""项目调度 Worker：调度文件选择、自动发现及仓库内调度文件的有效性。"""

import json
import subprocess
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from foundation.core.config.settings import ConfigurationError
from foundation.entry.cli.recording import CommandRunEnd, RunStatus
from foundation.entry.worker.discovery import collect_workers
from src import workers
from src.bootstrap.host import HOST
from src.workers.schedule_settings import parse_schedule_file
from tests.fixtures.scheduled_host import SCHEDULED_HOST
from tests.support import BACKEND, settings


class ScheduleSettingsTests(unittest.TestCase):
    def test_default_and_named_schedule_files(self):
        self.assertEqual(parse_schedule_file({}), "schedule.cron")
        self.assertEqual(parse_schedule_file({"SCHEDULE_FILE": " "}), "schedule.cron")
        self.assertEqual(
            parse_schedule_file({"SCHEDULE_FILE": "schedule.test.cron"}),
            "schedule.test.cron",
        )

    def test_paths_outside_the_backend_root_are_rejected(self):
        for value in (
            "/etc/crontab",
            "../schedule.cron",
            "config/schedule.cron",
            "schedule.txt",
            "crontab",
            "schedule..cron",
            "schedule.Test.cron",
        ):
            with self.subTest(value=value), self.assertRaises(ConfigurationError):
                parse_schedule_file({"SCHEDULE_FILE": value})

    def test_project_settings_load_the_extension(self):
        loaded = settings(SCHEDULE_FILE="schedule.production.cron")
        self.assertEqual(
            loaded.extension(parse_schedule_file), "schedule.production.cron"
        )


class LaunchPreloadTests(unittest.TestCase):
    def test_scheduled_commands_load_ahead_without_threads_or_failures(self):
        """启动进程须在 fork 前只有一个线程；预加载失败只降级为慢启动，不会自行暴露。"""
        probe = """
import json, sys, threading
from foundation.entry.host import _load_commands
from foundation.entry.schedule.schedule_file import parse_schedule
from tests.fixtures.scheduled_host import SCHEDULE_FILE, SCHEDULED_HOST

text = SCHEDULE_FILE.read_text(encoding="utf-8")
entries = parse_schedule(text, source="schedule.cron")
_load_commands(SCHEDULED_HOST, [[e.command, *e.arguments] for e in entries])
print(json.dumps([len(entries), threading.active_count(), sorted(sys.modules)]))
"""
        completed = subprocess.run(
            [sys.executable, "-c", probe],
            cwd=BACKEND,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertNotIn("Traceback", completed.stderr)
        entries, threads, modules = json.loads(completed.stdout)
        self.assertGreater(entries, 0)
        self.assertEqual(threads, 1)
        self.assertLessEqual(set(HOST.schedule_modules), set(modules))
        # 命令经 bind 延迟加载的代码也已加载，不只是公共客户端库。
        self.assertIn("tests.fixtures.scheduled_service", modules)


def ScheduleWorker():
    """项目 Host 生成的调度 Worker 实例。"""
    return HOST.schedule_worker()


class ScheduleWorkerTests(unittest.TestCase):
    def test_schedule_is_a_resident_worker_alongside_project_workers(self):
        found = collect_workers(workers, HOST.builtin_workers)
        self.assertIs(found["schedule"], type(HOST.schedule_worker()))
        self.assertIn("alarm", found)

    def test_scheduler_validates_against_the_full_console_command_set(self):
        names = {command.name for command in type(ScheduleWorker()).builtin_commands}
        self.assertIn("schedule:status", names)
        self.assertEqual(names, {command.name for command in HOST.all_commands})

    def test_schedule_path_is_resolved_in_the_backend_root(self):
        context = SimpleNamespace(settings=settings(SCHEDULE_FILE="schedule.x.cron"))
        self.assertEqual(
            ScheduleWorker().schedule_path(context), BACKEND / "schedule.x.cron"
        )

    def test_repository_schedule_uses_existing_commands_and_arguments(self):
        # 逐行校验 schedule.cron：命令须存在、参数有效并声明 record_runs；空文件合法。
        ScheduleWorker().load_jobs(SimpleNamespace(settings=settings()))

    def test_schedule_loads_every_declared_entry(self):
        jobs = SCHEDULED_HOST.schedule_worker().load_jobs(
            SimpleNamespace(settings=settings())
        )
        self.assertEqual(
            {job.entry.command for job in jobs},
            {"demo:sync", "demo:report", "demo:clean"},
        )


class ScheduleWorkerRecordTests(unittest.IsolatedAsyncioTestCase):
    def context(self, service):
        return SimpleNamespace(
            settings=settings(),
            dependency_overrides={HOST.run_store: lambda: service},
        )

    async def test_validate_checks_the_run_record_table(self):
        service = SimpleNamespace(check_table=AsyncMock())
        await ScheduleWorker().validate(self.context(service))
        service.check_table.assert_awaited_once_with()

    async def test_missing_table_rejects_startup(self):
        service = SimpleNamespace(
            check_table=AsyncMock(side_effect=ConfigurationError("missing"))
        )
        with self.assertRaises(ConfigurationError):
            await ScheduleWorker().validate(self.context(service))

    async def test_record_end_closes_the_record_through_the_service(self):
        service = SimpleNamespace(finish=AsyncMock(return_value=True))
        end = CommandRunEnd("rid", RunStatus.TIMED_OUT, -15, 1, 2000)
        await ScheduleWorker().record_end(self.context(service), end)
        service.finish.assert_awaited_once_with(end)
