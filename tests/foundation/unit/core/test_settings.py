"""Configuration validation and explicit connection selection."""

import importlib.util
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from foundation.core.config.service import ConfigReader, ServiceProvider
from foundation.core.config.settings import (
    ConfigurationError,
    Settings,
    load_settings,
    require_profiles,
)
from foundation.services.database.drivers import DatabaseDriver
from foundation.services.database.provider import DATABASE, SqlDatabaseProvider
from foundation.services.meilisearch.provider import MEILISEARCH
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.redis.provider import REDIS
from tests.foundation.support import BASE_ENV, settings

# 框架自带的四个 provider；foundation 测试不依赖项目的启用清单。
PROVIDERS = (DATABASE, REDIS, MEILISEARCH, BEANSTALKD)


class PostgresDriverForTest(DatabaseDriver):
    """与内置 PostgreSQL 驱动同名的替身，避免测试依赖其连接参数。"""

    name = "postgresql"
    default_port = 5432

    def url(self, config):
        raise AssertionError("not connected in this test")

    def connect_args(self, config):
        return {}

    def is_unavailable(self, error):
        return False


class SettingsTests(unittest.TestCase):
    def test_file_values_are_literal_and_missing_values_use_code_defaults(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("APP_NAME=${APP_NAME}\n")
            with patch.dict(
                "os.environ",
                {
                    "APP_NAME": "host-value",
                    "APP_ENV": "invalid",
                    "LOG_RETENTION_DAYS": "invalid",
                },
            ):
                config = load_settings(path)
                self.assertEqual(config.app_name, "${APP_NAME}")
                self.assertEqual(config.app_env, "development")
                self.assertEqual(config.log_retention_days, 0)
                self.assertEqual(load_settings(None).app_name, "Application")

    def test_explicit_missing_file_fails_instead_of_using_defaults(self):
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / "missing.env"
            with self.assertRaises(ConfigurationError) as caught:
                load_settings(missing)
        self.assertIn("Configuration file not found", str(caught.exception))

    def test_worker_graceful_timeout_is_independent_and_bounded(self):
        self.assertEqual(settings().worker_graceful_timeout_seconds, 30)
        configured = settings(WORKER_GRACEFUL_TIMEOUT_SECONDS="60")
        self.assertEqual(configured.worker_graceful_timeout_seconds, 60)
        self.assertEqual(configured.api_graceful_timeout_seconds, 30)
        for value in ("0", "3601", "not-a-number"):
            with self.subTest(value=value), self.assertRaises(ConfigurationError):
                settings(WORKER_GRACEFUL_TIMEOUT_SECONDS=value)

    def test_staging_environment_loads_only_from_selected_dotenv(
        self,
    ):

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("APP_ENV=staging\n")
            config = load_settings(path)
            self.assertEqual(config.app_env, "staging")
            with patch.dict("os.environ", {"APP_ENV": "production"}):
                self.assertEqual(load_settings(path).app_env, "staging")

    def test_queue_default_is_generic_and_explicit_names_are_preserved(self):
        self.assertEqual(settings().profile(BEANSTALKD).tube, "default")
        self.assertEqual(
            settings(BEANSTALKD_DEFAULT_TUBE="custom-jobs").profile(BEANSTALKD).tube,
            "custom-jobs",
        )

    def test_required_queue_must_declare_its_host_and_tube(self):
        required = ((BEANSTALKD, "jobs"),)
        with self.assertRaises(ConfigurationError) as caught:
            Settings.from_mapping(BASE_ENV, providers=PROVIDERS, required=required)
        self.assertIn("BEANSTALKD_JOBS_HOST: required", str(caught.exception))
        with self.assertRaises(ConfigurationError) as caught:
            Settings.from_mapping(
                BASE_ENV | {"BEANSTALKD_JOBS_HOST": "queue.test"},
                providers=PROVIDERS,
                required=required,
            )
        self.assertIn("BEANSTALKD_JOBS_TUBE: required", str(caught.exception))
        config = Settings.from_mapping(
            BASE_ENV
            | {"BEANSTALKD_JOBS_HOST": "queue.test", "BEANSTALKD_JOBS_TUBE": "jobs"},
            providers=PROVIDERS,
            required=required,
        )
        self.assertEqual(config.profile(BEANSTALKD, "jobs").tube, "jobs")
        with self.assertRaises(ValueError):
            Settings.from_mapping(
                BASE_ENV, providers=PROVIDERS, required=((BEANSTALKD, "Bad"),)
            )

    def test_require_profiles_names_missing_hosts(self):
        config = settings()
        require_profiles(config, ((DATABASE, "default"),))
        with self.assertRaises(ConfigurationError) as caught:
            require_profiles(config, ((REDIS, "sessions"),))
        self.assertIn("REDIS_SESSIONS_HOST: required", str(caught.exception))

    def test_only_enabled_providers_are_parsed(self):
        values = BASE_ENV | {"REDIS_DEFAULT_PORT": "not-a-port"}
        with self.assertRaises(ConfigurationError):
            Settings.from_mapping(values, providers=PROVIDERS)
        # 未启用 Redis 时其配置键整组忽略，非法值也不会阻断启动。
        config = Settings.from_mapping(values, providers=(DATABASE, BEANSTALKD))
        self.assertEqual(set(config.providers), {"database", "queue"})
        with self.assertRaises(KeyError):
            config.profile(REDIS)
        self.assertEqual(config.profile(DATABASE).host, "127.0.0.1")

    def test_database_driver_is_required_and_must_be_registered(self):
        values = {
            key: value
            for key, value in BASE_ENV.items()
            if key != "DATABASE_DEFAULT_DRIVER"
        }
        with self.assertRaises(ConfigurationError) as caught:
            Settings.from_mapping(values, providers=(DATABASE,))
        self.assertIn("DATABASE_DEFAULT_DRIVER: required", str(caught.exception))
        with self.assertRaises(ConfigurationError) as caught:
            Settings.from_mapping(
                values | {"DATABASE_DEFAULT_DRIVER": "oracle"}, providers=(DATABASE,)
            )
        self.assertIn("DATABASE_DEFAULT_DRIVER: expected", str(caught.exception))

    def test_profiles_of_different_drivers_coexist_in_one_provider(self):
        class FixtureDriver(DatabaseDriver):
            name = "fixturesql"
            default_port = 3306

            def url(self, config):
                raise AssertionError("not connected in this test")

            def connect_args(self, config):
                return {}

            def is_unavailable(self, error):
                return isinstance(error, ConnectionRefusedError)

        provider = SqlDatabaseProvider(
            drivers=(PostgresDriverForTest(), FixtureDriver())
        )
        config = Settings.from_mapping(
            BASE_ENV
            | {
                "DATABASE_LEGACY_DRIVER": "fixturesql",
                "DATABASE_LEGACY_HOST": "legacy.test",
                "DATABASE_LEGACY_USERNAME": "legacy",
                "DATABASE_LEGACY_PASSWORD": "legacy-password",
                "DATABASE_LEGACY_NAME": "legacy",
            },
            providers=(provider,),
        )
        legacy = config.profile(DATABASE, "legacy")
        self.assertEqual((legacy.driver, legacy.port), ("fixturesql", 3306))
        self.assertEqual(config.profile(DATABASE).driver, "postgresql")
        # 就绪报告按各连接的驱动标注产品名。
        self.assertEqual(provider.label(legacy), "fixturesql")
        self.assertEqual(provider.label(config.profile(DATABASE)), "postgresql")
        self.assertFalse(provider.is_unavailable(ConnectionRefusedError()))

    def test_a_host_can_enable_its_own_provider(self):
        class FixtureConfig:
            def __init__(self, name, endpoint):
                self.name, self.endpoint = name, endpoint

        class FixtureProvider(ServiceProvider):
            key = "fixture"
            env_prefix = "FIXTURE"
            profile_fields = ("ENDPOINT",)

            def parse_profile(self, reader: ConfigReader, *, name, prefix, **_):
                return FixtureConfig(
                    name, reader.string(prefix + "ENDPOINT", required=True)
                )

            def create(self, config):
                raise AssertionError("not opened in this test")

        provider = FixtureProvider()
        config = Settings.from_mapping(
            {"FIXTURE_DEFAULT_ENDPOINT": "fixture.test"},
            providers=(provider,),
            required=((provider, "default"),),
        )
        self.assertEqual(config.profile(provider).endpoint, "fixture.test")
        self.assertIsInstance(config.profile(provider), FixtureConfig)

    def test_shared_kind_settings_apply_to_every_profile(self):
        config = settings(
            DATABASE_POOL_SIZE="7",
            REDIS_SLOW_LOG_MS="250",
            MEILISEARCH_MAX_CONNECTIONS="8",
            BEANSTALKD_TTR_SECONDS="60",
            IO_TIMEOUT_SECONDS="9",
            REDIS_SESSIONS_HOST="cache.test",
        )
        self.assertEqual(config.profile(DATABASE).pool_size, 7)
        self.assertEqual(config.profile(REDIS, "sessions").slow_log_ms, 250)
        self.assertEqual(config.profile(REDIS).io_timeout_seconds, 9)
        self.assertEqual(config.profile(MEILISEARCH).max_connections, 8)
        self.assertEqual(config.profile(MEILISEARCH).max_keepalive_connections, 4)
        self.assertEqual(config.profile(BEANSTALKD).ttr_seconds, 60)

    def test_former_queue_keys_are_reported_with_their_new_names(self):
        with self.assertRaises(ConfigurationError) as caught:
            settings(QUEUE_TTR_SECONDS="60")
        self.assertIn(
            "QUEUE_TTR_SECONDS: renamed to BEANSTALKD_TTR_SECONDS",
            str(caught.exception),
        )

    def test_api_workers_allow_auto_or_bounded_explicit_count(self):

        self.assertEqual(settings().api_workers, 0)
        self.assertEqual(settings(API_WORKERS="3").api_workers, 3)
        for value in ["-1", "33", "not-a-number"]:
            with self.subTest(value=value), self.assertRaises(ConfigurationError):
                settings(API_WORKERS=value)

    def test_named_service_connections_are_validated_and_keep_default(self):
        config = settings(
            DATABASE_ANALYTICS_DRIVER="postgresql",
            DATABASE_ANALYTICS_HOST="db.test",
            DATABASE_ANALYTICS_NAME="analytics",
            DATABASE_ANALYTICS_USERNAME="reader",
            DATABASE_ANALYTICS_PASSWORD="fake",
            REDIS_SESSIONS_HOST="cache.test",
            REDIS_SESSIONS_DB="2",
            MEILISEARCH_PRODUCTS_HOST="search.test",
            MEILISEARCH_PRODUCTS_SCHEME="https",
            MEILISEARCH_PRODUCTS_API_KEY="fake-search-key",
            BEANSTALKD_EMAIL_HOST="queue.test",
            BEANSTALKD_EMAIL_PORT="11301",
            BEANSTALKD_EMAIL_TUBE="emails",
        )
        self.assertEqual(config.profile(DATABASE, "analytics").host, "db.test")
        self.assertEqual(config.profile(DATABASE, "analytics").database, "analytics")
        self.assertEqual(config.profile(REDIS, "sessions").db, 2)
        self.assertEqual(
            config.profile(MEILISEARCH, "products").api_key, "fake-search-key"
        )
        self.assertEqual(config.profile(BEANSTALKD, "email").port, 11301)
        self.assertEqual(config.profile(BEANSTALKD, "email").tube, "emails")
        self.assertEqual(config.profile(DATABASE).host, "127.0.0.1")
        self.assertEqual(config.profile(DATABASE, "analytics").name, "analytics")
        self.assertNotIn("fake-search-key", repr(config))
        self.assertNotIn(
            "fake-search-key", repr(config.profile(MEILISEARCH, "products"))
        )

    def test_named_database_requires_its_own_fields_and_uses_its_own_port_default(self):
        with self.assertRaises(ConfigurationError) as caught:
            settings(
                DATABASE_ANALYTICS_DRIVER="postgresql",
                DATABASE_ANALYTICS_HOST="db.test",
                DATABASE_ANALYTICS_PASSWORD="named-private-password",
            )
        message = str(caught.exception)
        self.assertIn("DATABASE_ANALYTICS_USERNAME", message)
        self.assertIn("DATABASE_ANALYTICS_NAME", message)
        self.assertNotIn("named-private-password", message)

        config = settings(
            DATABASE_DEFAULT_PORT="5544",
            DATABASE_ANALYTICS_DRIVER="postgresql",
            DATABASE_ANALYTICS_HOST="db.test",
            DATABASE_ANALYTICS_USERNAME="analytics-user",
            DATABASE_ANALYTICS_PASSWORD="analytics-password",
            DATABASE_ANALYTICS_NAME="analytics",
        )
        self.assertEqual(config.profile(DATABASE, "analytics").port, 5432)

    def test_named_redis_uses_code_defaults_instead_of_default_profile(self):
        config = settings(
            REDIS_DEFAULT_PORT="6380",
            REDIS_DEFAULT_USERNAME="default-user",
            REDIS_DEFAULT_PASSWORD="default-password",
            REDIS_DEFAULT_DB="9",
            REDIS_DEFAULT_SSL="true",
            REDIS_SESSIONS_HOST="cache.test",
        )
        sessions = config.profile(REDIS, "sessions")
        self.assertEqual(sessions.port, 6379)
        self.assertEqual(sessions.username, "")
        self.assertEqual(sessions.password, "")
        self.assertEqual(sessions.db, 0)
        self.assertFalse(sessions.ssl)

    def test_named_search_uses_code_defaults_instead_of_default_profile(self):
        config = settings(
            MEILISEARCH_DEFAULT_PORT="7701",
            MEILISEARCH_DEFAULT_SCHEME="https",
            MEILISEARCH_DEFAULT_API_KEY="default-search-key",
            MEILISEARCH_PRODUCTS_HOST="search.test",
        )
        products = config.profile(MEILISEARCH, "products")
        self.assertEqual(products.port, 7700)
        self.assertEqual(products.scheme, "http")
        self.assertEqual(products.api_key, "")

    def test_named_queue_uses_code_defaults_instead_of_default_profile(self):
        config = settings(
            BEANSTALKD_DEFAULT_PORT="11301",
            BEANSTALKD_DEFAULT_TUBE="default-jobs",
            BEANSTALKD_EMAIL_HOST="queue.test",
        )
        email = config.profile(BEANSTALKD, "email")
        self.assertEqual(email.port, 11300)
        self.assertEqual(email.tube, "default")

    def test_named_connection_requires_endpoint_and_rejects_bad_names(self):

        for overrides in [
            {"MEILISEARCH_PRODUCTS_API_KEY": "secret"},
            {"DATABASE_ANALYTICS_HOST": "bad/host"},
            {"BEANSTALKD_EMAIL_PORT": "99999", "BEANSTALKD_EMAIL_HOST": "queue.test"},
            {"REDIS_bad_HOST": "cache.test"},
            {"DATABASE_URL": "postgresql://fake:secret@db.test/app"},
            {"DATABASE_HOST": "db.test"},
        ]:
            with (
                self.subTest(overrides=overrides),
                self.assertRaises(ConfigurationError),
            ):
                settings(**overrides)

    def test_split_connection_fields_do_not_leak_in_settings_repr(self):
        config = settings()
        self.assertEqual(config.profile(DATABASE).host, "127.0.0.1")
        self.assertEqual(config.profile(DATABASE).password, "private-password")
        for value in ["private-password", "redis-secret", "search-secret", "127.0.0.1"]:
            self.assertNotIn(value, repr(config))
            for kind in PROVIDERS:
                for profile in config.profiles(kind).values():
                    self.assertNotIn(value, repr(profile))

    def test_unconfigured_services_are_allowed_and_cannot_be_selected(self):

        config = Settings.from_mapping({}, providers=PROVIDERS)
        for provider in PROVIDERS:
            with self.subTest(provider=provider), self.assertRaises(KeyError):
                config.profile(provider)

    def test_partially_configured_service_reports_missing_fields_safely(self):

        # 必填字段随驱动而定：已选驱动时一次报告该驱动缺失的全部字段。
        with self.assertRaises(ConfigurationError) as result:
            Settings.from_mapping(
                {
                    "DATABASE_DEFAULT_DRIVER": "postgresql",
                    "DATABASE_DEFAULT_PASSWORD": "private-password",
                },
                providers=PROVIDERS,
            )
        self.assertIn("DATABASE_DEFAULT_HOST", str(result.exception))
        self.assertIn("DATABASE_DEFAULT_USERNAME", str(result.exception))
        self.assertNotIn("private-password", str(result.exception))
        # 未选驱动时字段规则未知，只报告 DRIVER。
        with self.assertRaises(ConfigurationError) as result:
            Settings.from_mapping(
                {"DATABASE_DEFAULT_PASSWORD": "private-password"}, providers=PROVIDERS
            )
        self.assertEqual(str(result.exception), "DATABASE_DEFAULT_DRIVER: required")

    def test_named_only_connection_does_not_require_other_defaults(self):

        config = Settings.from_mapping(
            {"REDIS_SESSIONS_HOST": "cache.test"}, providers=PROVIDERS
        )
        self.assertEqual(config.profile(REDIS, "sessions").host, "cache.test")
        with self.assertRaises(KeyError):
            config.profile(REDIS)

    def test_api_listener_settings_validate_host_and_port(self):

        config = settings(API_HOST="0.0.0.0", API_PORT="9001")
        self.assertEqual((config.api_host, config.api_port), ("0.0.0.0", 9001))
        for invalid in [
            {"API_HOST": "https://example.test"},
            {"API_PORT": "0"},
            {"API_PORT": "65536"},
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ConfigurationError):
                settings(**invalid)

    def test_forwarded_allow_ips_default_to_loopback_and_accept_networks(self):

        self.assertEqual(settings().api_forwarded_allow_ips, ("127.0.0.1", "::1"))
        config = settings(
            API_FORWARDED_ALLOW_IPS=" 172.17.0.1, 10.0.0.0/8 ,::1,172.17.0.1,"
        )
        self.assertEqual(
            config.api_forwarded_allow_ips, ("172.17.0.1", "10.0.0.0/8", "::1")
        )
        # Explicitly empty: no peer may set the client address.
        empty = settings(API_FORWARDED_ALLOW_IPS="")
        self.assertEqual(empty.api_forwarded_allow_ips, ())

    def test_forwarded_allow_ips_reject_wildcards_hostnames_and_host_bits(self):

        for invalid in ["*", "nginx", "172.17.0.1/16", "127.0.0.1;10.0.0.1"]:
            with (
                self.subTest(invalid=invalid),
                self.assertRaisesRegex(ConfigurationError, "API_FORWARDED_ALLOW_IPS"),
            ):
                settings(API_FORWARDED_ALLOW_IPS=invalid)

    def test_invalid_config_is_rejected_without_echoing_input(self):

        for key, value in [
            ("DATABASE_DEFAULT_HOST", "bad/private-password"),
            ("REDIS_DEFAULT_HOST", "bad/redis-secret"),
            ("MEILISEARCH_DEFAULT_HOST", "bad/search-secret"),
            ("BEANSTALKD_DEFAULT_PORT", "0"),
            ("BEANSTALKD_DEFAULT_TUBE", "-bad"),
            ("IO_TIMEOUT_SECONDS", "0"),
            ("BEANSTALKD_TTR_SECONDS", "1"),
            ("APP_ENV", "Prod Typo"),
        ]:
            with self.subTest(key=key):
                with self.assertRaises(ConfigurationError) as result:
                    settings(**{key: value})
                self.assertIn(key, str(result.exception))
                self.assertNotIn("private-password", str(result.exception))
                self.assertNotIn("search-secret", str(result.exception))

    @unittest.skipUnless(
        importlib.util.find_spec("dotenv"), "python-dotenv not installed"
    )
    def test_environment_does_not_override_explicit_dotenv_file(self):

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / ".env"
            path.write_text(
                "\n".join(f"{key}={value}" for key, value in BASE_ENV.items())
            )
            with patch.dict("os.environ", {"BEANSTALKD_DEFAULT_PORT": "11400"}):
                config = load_settings(path, providers=PROVIDERS)
            self.assertEqual(config.profile(BEANSTALKD).port, 11300)
            self.assertEqual(config.profile(BEANSTALKD).host, "127.0.0.1")


def _host_section(values):
    """宿主扩展：读取同一份原始值，不做 I/O。"""
    return {"label": values.get("HOST_LABEL")}


def _broken_first(values):
    raise ConfigurationError("HOST_FIRST: required")


def _broken_second(values):
    raise ConfigurationError("HOST_SECOND: required")


class SettingsExtensionTests(unittest.TestCase):
    def test_extension_parses_the_selected_file_once_with_base_settings(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("APP_NAME=Fixture\nHOST_LABEL=from-file\n")
            with patch.dict("os.environ", {"HOST_LABEL": "from-process"}):
                config = load_settings(path, extensions=(_host_section,))
        self.assertEqual(config.app_name, "Fixture")
        self.assertEqual(config.extension(_host_section), {"label": "from-file"})
        # 复制配置快照时保留已解析的扩展。
        self.assertEqual(
            replace(config, app_name="Other").extension(_host_section),
            {"label": "from-file"},
        )

    def test_unrequested_extension_fails_instead_of_returning_defaults(self):
        with self.assertRaises(KeyError) as caught:
            settings().extension(_host_section)
        self.assertIn("_host_section", str(caught.exception))

    def test_all_extension_errors_are_reported_after_base_validation(self):
        with self.assertRaises(ConfigurationError) as caught:
            Settings.from_mapping(
                BASE_ENV,
                providers=PROVIDERS,
                extensions=(_broken_first, _broken_second),
            )
        self.assertIn("HOST_FIRST", str(caught.exception))
        self.assertIn("HOST_SECOND", str(caught.exception))
        with self.assertRaises(ConfigurationError) as caught:
            Settings.from_mapping(
                BASE_ENV | {"DATABASE_DEFAULT_USERNAME": ""},
                providers=PROVIDERS,
                extensions=(_broken_first,),
            )
        self.assertIn("DATABASE_DEFAULT_USERNAME", str(caught.exception))
        with self.assertRaises(ValueError):
            Settings.from_mapping(
                BASE_ENV, providers=PROVIDERS, extensions=(_host_section, _host_section)
            )

    def test_selected_services_ignore_unrelated_connection_errors(self):
        values = BASE_ENV | {
            "DATABASE_DEFAULT_USERNAME": "",
            "DATABASE_REPORTING_DRIVER": "postgresql",
            "DATABASE_REPORTING_HOST": "reporting.invalid",
            "REDIS_MAX_CONNECTIONS": "invalid",
        }
        with self.assertRaises(ConfigurationError):
            Settings.from_mapping(values, providers=PROVIDERS)
        config = Settings.from_mapping(values, providers=(BEANSTALKD,))
        self.assertEqual(config.profile(BEANSTALKD).host, "127.0.0.1")
        for provider in (DATABASE, REDIS, MEILISEARCH):
            with self.subTest(provider=provider), self.assertRaises(KeyError):
                config.profile(provider)
        with self.assertRaises(KeyError):
            config.profile(DATABASE, "reporting")
        # 所选服务自身的错误仍然拒绝。
        with self.assertRaises(ConfigurationError):
            Settings.from_mapping(
                values | {"BEANSTALKD_DEFAULT_PORT": "0"}, providers=(BEANSTALKD,)
            )
        with self.assertRaises(ValueError):
            Settings.from_mapping(values, providers=(BEANSTALKD, BEANSTALKD))


class ConfigurationKeyTests(unittest.TestCase):
    """Misspelled or contradictory connection keys fail instead of being ignored."""

    def error(self, values, providers=(REDIS,), required=()):
        with self.assertRaises(ConfigurationError) as caught:
            Settings.from_mapping(values, providers=providers, required=required)
        return str(caught.exception)

    def test_unknown_keys_under_a_provider_prefix_are_rejected(self):
        base = {"REDIS_DEFAULT_HOST": "127.0.0.1"}
        for key in ("REDIS_DEFAULT_PASWORD", "REDIS_DEFAULT_TLS", "REDIS_MAXCONN"):
            with self.subTest(key=key):
                message = self.error(base | {key: "secret-value"})
                self.assertIn(f"{key}: unknown configuration key", message)
                self.assertNotIn("secret-value", message)
        # Declared service-wide fields stay accepted.
        Settings.from_mapping(
            base | {"REDIS_MAX_CONNECTIONS": "5", "REDIS_SLOW_LOG_MS": "10"},
            providers=(REDIS,),
        )

    def test_check_fields_need_a_declared_connection(self):
        message = self.error(
            {
                "REDIS_REPORTING_HOST": "127.0.0.1",
                "REDIS_REPORTNG_STARTUP_CHECK": "strict",
            }
        )
        self.assertIn("REDIS_REPORTNG_STARTUP_CHECK: no such connection", message)
        message = self.error(
            {"REDIS_DEFAULT_HOST": "", "REDIS_DEFAULT_STARTUP_CHECK": "strict"}
        )
        self.assertIn("strict check on a switched-off connection", message)
        # A switched-off template line with the default policy is fine.
        Settings.from_mapping(
            {"REDIS_DEFAULT_HOST": "", "REDIS_DEFAULT_STARTUP_CHECK": "warn"},
            providers=(REDIS,),
        )

    def test_missing_required_profiles_name_their_real_address_field(self):
        from foundation.services.s3.provider import S3  # noqa: PLC0415

        self.assertIn(
            "S3_DEFAULT_ENDPOINT: required",
            self.error({}, providers=(S3,), required=((S3, "default"),)),
        )
        self.assertIn(
            "DATABASE_LOCAL_PATH: required",
            self.error(
                {"DATABASE_LOCAL_DRIVER": "sqlite"},
                providers=(DATABASE,),
                required=((DATABASE, "local"),),
            ),
        )


class HostAddressTests(unittest.TestCase):
    def test_ipv6_addresses_are_hosts_but_url_parts_are_not(self):
        from foundation.core.config.service import is_hostname, url_host  # noqa: PLC0415

        for value in ("::1", "fd00::5", "127.0.0.1", "db.internal"):
            with self.subTest(value=value):
                self.assertTrue(is_hostname(value))
        for value in (
            "",
            "[::1]",
            "host:5432",
            "user@host",
            "a/b",
            "fe80::1%eth0",
            "a b",
        ):
            with self.subTest(value=value):
                self.assertFalse(is_hostname(value))
        self.assertEqual(url_host("::1"), "[::1]")
        self.assertEqual(url_host("db.internal"), "db.internal")
        config = Settings.from_mapping(
            {"API_HOST": "::", "REDIS_DEFAULT_HOST": "::1"}, providers=(REDIS,)
        )
        self.assertEqual(config.profile(REDIS).host, "::1")
