"""业务队列连接必须显式配置，缺失或指向同一队列时启动失败。"""

import unittest
from unittest.mock import patch

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.services.queue.provider import BEANSTALKD
from src.bootstrap.settings import (
    ALARM_QUEUE_PROFILES,
    project_settings_from_mapping,
    validate_queue_routes,
)
from tests.support import BASE_ENV, QUEUE_ENV, settings


class QueueProfileTests(unittest.TestCase):
    def test_alarm_connection_is_selected_by_name(self):
        config = settings(
            BEANSTALKD_ALARM_HOST="alarm.invalid",
            BEANSTALKD_ALARM_PORT="11301",
            BEANSTALKD_ALARM_TUBE="ops-alarm",
        )
        alarm = config.profile(BEANSTALKD, "alarm")
        self.assertEqual(
            (alarm.host, alarm.port, alarm.tube), ("alarm.invalid", 11301, "ops-alarm")
        )
        # 默认连接保持独立，业务队列不回退到它。
        self.assertEqual(config.profile(BEANSTALKD).tube, "default")

    def test_missing_host_or_tube_fails_startup_without_fallback(self):
        cases = (
            ("BEANSTALKD_ALARM_HOST", "BEANSTALKD_ALARM_HOST: required"),
            ("BEANSTALKD_ALARM_TUBE", "BEANSTALKD_ALARM_TUBE: required"),
        )
        for missing, message in cases:
            values = BASE_ENV | {
                key: value for key, value in QUEUE_ENV.items() if key != missing
            }
            with (
                self.subTest(missing=missing),
                self.assertRaisesRegex(ConfigurationError, message),
            ):
                project_settings_from_mapping(values)

    def test_business_queues_cannot_share_one_queue(self):
        def check(**overrides):
            """以两个业务队列校验路由；第二个队列代表项目后续新增的队列。"""
            values = {
                "BEANSTALKD_ALARM_HOST": "Queue.Invalid",
                "BEANSTALKD_ALARM_TUBE": "jobs",
                "BEANSTALKD_REPORTS_HOST": "queue.invalid",
                "BEANSTALKD_REPORTS_PORT": "011300",
                "BEANSTALKD_REPORTS_TUBE": "jobs",
            }
            validate_queue_routes(
                Settings.from_mapping(values | overrides, providers=(BEANSTALKD,))
            )

        with patch(
            "src.bootstrap.settings.QUEUE_PROFILES",
            ((BEANSTALKD, "alarm"), (BEANSTALKD, "reports")),
        ):
            # 端口写法不同（011300）仍是同一端口，比较已校验的值而不是原始字符串。
            with self.assertRaisesRegex(ConfigurationError, "must not share one queue"):
                check(BEANSTALKD_REPORTS_TUBE="other", BEANSTALKD_ALARM_TUBE="other")
            # 同一服务器上的不同 Tube、或不同端口上的同名 Tube 均可共存。
            check(BEANSTALKD_REPORTS_TUBE="reports")
            check(BEANSTALKD_REPORTS_PORT="11301")

    def test_alarm_loader_requires_only_the_alarm_connection(self):
        alarm_only = {
            "BEANSTALKD_ALARM_HOST": "alarm.invalid",
            "BEANSTALKD_ALARM_TUBE": "a",
            "DATABASE_DEFAULT_USERNAME": "",
        }
        config = Settings.from_mapping(
            alarm_only,
            providers=(BEANSTALKD,),
            required=ALARM_QUEUE_PROFILES,
        )
        self.assertEqual(config.profile(BEANSTALKD, "alarm").tube, "a")
        with self.assertRaisesRegex(ConfigurationError, "BEANSTALKD_ALARM_TUBE"):
            Settings.from_mapping(
                {"BEANSTALKD_ALARM_HOST": "alarm.invalid"},
                providers=(BEANSTALKD,),
                required=ALARM_QUEUE_PROFILES,
            )


if __name__ == "__main__":
    unittest.main()
