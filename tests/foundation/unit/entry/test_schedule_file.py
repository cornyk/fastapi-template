"""The crontab-style schedule file accepts cron times and rejects shell syntax."""

import unittest
from datetime import datetime
from zoneinfo import ZoneInfo

from foundation.core.config.settings import ConfigurationError
from foundation.entry.cli.command import MAX_TIMEOUT_SECONDS, Command
from foundation.entry.schedule.schedule_file import (
    ScheduleEntry,
    ScheduleFileError,
    parse_schedule,
)


def parse(text):
    return parse_schedule(text, source="schedule.cron")


class ScheduleFileTests(unittest.TestCase):
    def test_lines_keep_cron_fields_command_and_quoted_arguments(self):
        entries = parse(
            "# comment\n"
            "\n"
            "*/5  *  *  *  1-5   cache:clean\n"
            '  0 3 * * mon   report:clean --batch-size 500 --note "a b"\n'
            "@daily report:export\n"
        )
        self.assertEqual(
            entries,
            (
                ScheduleEntry(3, "*/5 * * * 1-5", "cache:clean", ()),
                ScheduleEntry(
                    4,
                    "0 3 * * mon",
                    "report:clean",
                    ("--batch-size", "500", "--note", "a b"),
                ),
                ScheduleEntry(5, "@daily", "report:export", ()),
            ),
        )

    def test_empty_file_has_no_entries(self):
        self.assertEqual(parse("# nothing scheduled\n\n"), ())

    def test_invalid_lines_name_the_line_and_reject_the_whole_file(self):
        cases = {
            "CRON_TZ=UTC\n": "CRON_TZ",
            "MAILTO=ops\n": "CRON_TZ",
            "* * * *\n": "five valid cron time fields",
            "61 * * * * cache:clean\n": "five valid cron time fields",
            "0 0 31 2 * cache:clean\n": "five valid cron time fields",
            "* * * * *\n": "missing command",
            "@reboot cache:clean\n": "@reboot",
            "@every_minute cache:clean\n": "unknown schedule alias",
            "* * * * * ./cli.sh cache:clean\n": "console command name",
            "* * * * * /usr/bin/python cli.py\n": "console command name",
            "* * * * * cache:clean >> /tmp/log 2>&1\n": "shell syntax",
            "* * * * * cache:clean | tee x\n": "shell syntax",
            "* * * * * cache:clean && report:clean\n": "shell syntax",
            "* * * * * cache:clean $HOME\n": "shell syntax",
            "* * * * * cache:clean --env-file .env\n": "--env-file",
            "* * * * * cache:clean --env-file=.env\n": "--env-file",
            "* * * * * cache:clean 'open\n": "unbalanced quotes",
        }
        for text, message in cases.items():
            with self.subTest(text=text):
                with self.assertRaises(ScheduleFileError) as raised:
                    parse("# header\n" + text)
                self.assertIn("schedule.cron:2:", str(raised.exception))
                self.assertIn(message, str(raised.exception))
                self.assertIsInstance(raised.exception, ConfigurationError)

    def test_errors_do_not_echo_the_line(self):
        with self.assertRaises(ScheduleFileError) as raised:
            parse("* * * * * cache:clean --token=secret|x\n")
        self.assertNotIn("secret", str(raised.exception))

    def test_due_minutes_follow_the_given_timezone(self):
        (entry,) = parse("0 3 * * 1 report:clean\n")
        los_angeles = ZoneInfo("America/Los_Angeles")
        self.assertTrue(entry.is_due(datetime(2026, 12, 7, 3, 0, tzinfo=los_angeles)))
        self.assertFalse(entry.is_due(datetime(2026, 12, 7, 3, 1, tzinfo=los_angeles)))
        self.assertFalse(entry.is_due(datetime(2026, 12, 8, 3, 0, tzinfo=los_angeles)))
        utc = ZoneInfo("UTC")
        same_instant = datetime(2026, 12, 7, 11, 0, tzinfo=utc)
        self.assertFalse(entry.is_due(same_instant))

    def test_day_of_month_or_day_of_week_follows_cron(self):
        (entry,) = parse("0 0 1 * 1 cache:clean\n")
        utc = ZoneInfo("UTC")
        # 2026-12-01 is a Tuesday (day of month matches).
        self.assertTrue(entry.is_due(datetime(2026, 12, 1, tzinfo=utc)))
        # 2026-12-07 is a Monday (day of week matches).
        self.assertTrue(entry.is_due(datetime(2026, 12, 7, tzinfo=utc)))
        self.assertFalse(entry.is_due(datetime(2026, 12, 8, tzinfo=utc)))


class CommandSchedulePolicyTests(unittest.TestCase):
    async def handler(self, args):
        return 0

    def test_defaults_forbid_overlap_and_use_the_scheduler_timeout(self):
        command = Command("fixture", "Fixture command", self.handler)
        self.assertFalse(command.allow_overlap)
        self.assertIsNone(command.timeout_seconds)

    def test_policy_values_are_validated(self):
        for timeout in (0, -1, MAX_TIMEOUT_SECONDS + 1, 1.5, True, "60"):
            with self.subTest(timeout=timeout), self.assertRaises(ValueError):
                Command("fixture", "Fixture", self.handler, timeout_seconds=timeout)
        with self.assertRaises(ValueError):
            Command("fixture", "Fixture", self.handler, allow_overlap=1)
        command = Command(
            "fixture",
            "Fixture",
            self.handler,
            allow_overlap=True,
            timeout_seconds=MAX_TIMEOUT_SECONDS,
        )
        self.assertTrue(command.allow_overlap)
        self.assertEqual(command.timeout_seconds, MAX_TIMEOUT_SECONDS)
