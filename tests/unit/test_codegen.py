"""Exercise generated SQLModel metadata, DAO queries and CLI file safety."""

import importlib.util
import inspect
import subprocess
import sys
import tempfile
import unittest
from contextlib import asynccontextmanager, chdir
from ipaddress import ip_address, ip_interface
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, patch

import anyio
from pydantic import ValidationError
from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    FetchedValue,
    Float,
    Identity,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
    create_engine,
    func,
    text,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects import postgresql as pg
from sqlalchemy.engine import URL
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import registry
from sqlalchemy.schema import CreateIndex, CreateTable
from sqlmodel import Session, SQLModel

from src.commands import make_dao_command as make_dao
from src.commands import make_model_command as make_model
from src.commands.make_dao_command import render_dao
from src.commands.make_model_command import (
    DatabaseConfig,
    GenerationError,
    read_table,
    reflect_table,
    render_model,
)

BACKEND = Path(__file__).resolve().parents[2]


def member_table():
    table = Table(
        "member_accounts",
        MetaData(),
        Column(
            "id",
            BigInteger(),
            Identity(always=True, start=1, increment=1),
            primary_key=True,
        ),
        Column("team_id", BigInteger(), nullable=False),
        Column("email", String(254), nullable=False, comment="登录邮箱"),
        Column("password_hash", Text(), nullable=False),
        Column("is_enabled", Boolean(), nullable=False, server_default=text("false")),
        Column("role_id", BigInteger(), nullable=False, server_default=text("0")),
        Column("auth_version", BigInteger(), nullable=False, server_default=text("1")),
        Column("last_login_at", BigInteger(), nullable=False, server_default=text("0")),
        Column("created_at", BigInteger(), nullable=False),
        Column("updated_at", BigInteger(), nullable=False),
        Column("deleted_at", BigInteger(), nullable=False, server_default=text("0")),
        UniqueConstraint("team_id", "email", name="uq_member_accounts_team_email"),
        schema="public",
        comment="成员账号",
    )
    Index(
        "ix_member_accounts_team_id_id_active",
        table.c.team_id,
        table.c.id,
        postgresql_where=text("deleted_at = 0"),
    )
    return table


def load_generated(source, name, base=None):
    if base is None:

        class ModelBase(SQLModel, registry=registry()):
            pass

        base = ModelBase
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "generated.py"
        path.write_text(source)
        spec = importlib.util.spec_from_file_location(Path(directory).name, path)
        module = importlib.util.module_from_spec(spec)
        with patch("sqlmodel.SQLModel", base):
            spec.loader.exec_module(module)
    return getattr(module, name)


class ModelGeneratorTests(unittest.IsolatedAsyncioTestCase):
    def test_fetched_server_default_is_rejected_with_generation_error(self):
        column = Column("example", Integer, server_default=FetchedValue())
        with self.assertRaisesRegex(GenerationError, "Unsupported server default"):
            make_model.default_expression(column, "int")
        table = Table(
            "examples", MetaData(), Column("id", Integer, primary_key=True), column
        )
        with self.assertRaisesRegex(GenerationError, "Unsupported server default"):
            render_model("ExampleModel", table)

    async def test_generated_models_and_daos_pass_project_static_checks(self):
        # Cover every supported SQL type and both nullable/required declarations.
        supported_types = (
            BigInteger(),
            Integer(),
            SmallInteger(),
            Boolean(),
            String(30),
            Text(),
            Numeric(12, 2),
            Float(),
            Date(),
            DateTime(),
            Uuid(),
            LargeBinary(),
            pg.BIGINT(),
            pg.INTEGER(),
            pg.SMALLINT(),
            pg.BOOLEAN(),
            pg.VARCHAR(30),
            pg.CHAR(2),
            pg.TEXT(),
            pg.CITEXT(),
            pg.NUMERIC(12, 2),
            pg.FLOAT(),
            pg.REAL(),
            pg.DOUBLE_PRECISION(),
            pg.DATE(),
            pg.TIMESTAMP(timezone=True),
            pg.UUID(),
            pg.BYTEA(),
            pg.INET(),
        )
        examples = Table(
            "examples",
            MetaData(),
            Column("id", Integer, primary_key=True),
            *(
                Column(
                    f"value_{index}_{str(nullable).lower()}",
                    sql_type,
                    nullable=nullable,
                )
                for index, sql_type in enumerate(supported_types)
                for nullable in (False, True)
            ),
            Column("positive", Integer, nullable=False, server_default=text("+12")),
            Column("negative", Integer, nullable=False, server_default=text("-12")),
            Column("enabled", Boolean, nullable=False, server_default=text("true")),
            Column("ratio", Float, nullable=False, server_default=text("1.25")),
            Column(
                "amount", Numeric(12, 2), nullable=False, server_default=text("-1.25")
            ),
            Column(
                "label",
                String,
                nullable=False,
                server_default=text("'it''s safe'::text"),
            ),
            Column("note", Text, nullable=True, server_default=text("NULL")),
        )
        teams = Table(
            "teams",
            MetaData(),
            Column(
                "id",
                BigInteger,
                primary_key=True,
                server_default=text("nextval('teams_id_seq'::regclass)"),
            ),
            Column("deleted_at", BigInteger, nullable=False, server_default=text("0")),
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "src"
            models = package / "models"
            daos = package / "daos"
            common = package / "common"
            for folder in (package, models, daos, common):
                folder.mkdir(exist_ok=True)
                (folder / "__init__.py").touch()
            (common / "constants.py").write_text(
                (BACKEND / "src/common/constants.py").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            for class_name, table in (
                ("ExampleModel", examples),
                ("MemberAccountModel", member_table()),
                ("TeamModel", teams),
            ):
                stem = make_model.class_stem(class_name, "Model")
                source = await make_model.format_source(render_model(class_name, table))
                (models / f"{stem}_model.py").write_text(source, encoding="utf-8")
                if class_name != "ExampleModel":
                    model = load_generated(source, class_name)
                    dao_source = await make_dao.format_source(
                        render_dao(
                            class_name.removesuffix("Model") + "DAO",
                            model,
                            f"src.models.{stem}_model",
                        )
                    )
                    (daos / f"{stem}_dao.py").write_text(dao_source, encoding="utf-8")
            (package / "read_ids.py").write_text(
                "from src.models.example_model import ExampleModel\n"
                "from src.models.member_account_model import MemberAccountModel\n"
                "from src.models.team_model import TeamModel\n\n\n"
                "def persisted_id(row: ExampleModel | TeamModel | MemberAccountModel) -> int:\n"
                "    return row.id\n",
                encoding="utf-8",
            )
            config = str(BACKEND / "pyproject.toml")
            for arguments in (
                ("ruff", "format", "--check", "--config", config, str(package)),
                ("ruff", "check", "--config", config, str(package)),
                (
                    "mypy",
                    "--config-file",
                    config,
                    "--cache-dir",
                    str(BACKEND / ".mypy_cache"),
                    str(package),
                ),
            ):
                with self.subTest(check=arguments[:2]):
                    with anyio.fail_after(60):
                        result = await anyio.run_process(
                            [sys.executable, "-m", *arguments], cwd=root, check=False
                        )
                    self.assertEqual(
                        result.returncode,
                        0,
                        result.stdout.decode() + result.stderr.decode(),
                    )

    def test_model_preserves_types_identity_defaults_comments_and_indexes(self):
        model = load_generated(
            render_model("MemberAccountModel", member_table()), "MemberAccountModel"
        )
        table = model.__table__
        self.assertEqual(table.fullname, "public.member_accounts")
        self.assertIsInstance(table.c.id.type, BigInteger)
        self.assertTrue(table.c.id.identity.always)
        self.assertFalse(table.c.id.nullable)
        self.assertEqual(table.c.email.type.length, 254)
        self.assertEqual(table.c.email.comment, "登录邮箱")
        self.assertEqual(table.comment, "成员账号")
        instance = model(
            id=42,
            team_id=1,
            email="member@example.invalid",
            password_hash="fixture",
            created_at=1,
            updated_at=1,
        )
        self.assertEqual(instance.id, 42)
        self.assertTrue(model.model_fields["id"].is_required())
        with self.assertRaises(ValidationError):
            model.model_validate(instance.model_dump() | {"id": None})
        self.assertFalse(instance.is_enabled)
        self.assertEqual(instance.role_id, 0)
        self.assertEqual(instance.auth_version, 1)
        self.assertEqual(instance.last_login_at, 0)
        self.assertFalse(table.c.last_login_at.nullable)
        self.assertEqual(str(table.c.last_login_at.server_default.arg), "0")
        unique = next(c for c in table.constraints if isinstance(c, UniqueConstraint))
        self.assertEqual(list(unique.columns.keys()), ["team_id", "email"])
        index = next(iter(table.indexes))
        self.assertEqual(list(index.columns.keys()), ["team_id", "id"])
        self.assertEqual(
            str(index.dialect_options["postgresql"]["where"]), "deleted_at = 0"
        )

    def test_expression_index_keeps_its_database_expression(self):
        table = member_table()
        Index(
            "ix_member_accounts_email_lower",
            table.c.team_id,
            text("lower((email)::text)"),
            postgresql_where=text("(deleted_at = 0)"),
        )
        source = render_model("MemberAccountModel", table)
        model = load_generated(source, "MemberAccountModel")
        [index] = [
            index
            for index in model.__table__.indexes
            if index.name == "ix_member_accounts_email_lower"
        ]
        self.assertEqual(
            str(CreateIndex(index).compile(dialect=postgresql.dialect())),
            "CREATE INDEX ix_member_accounts_email_lower ON public.member_accounts "
            "(team_id, lower((email)::text)) WHERE (deleted_at = 0)",
        )

    def test_unsupported_index_expression_fails_instead_of_being_dropped(self):
        table = member_table()
        Index("ix_member_accounts_email_upper", func.upper(table.c.email))
        with self.assertRaisesRegex(GenerationError, "Unsupported index expression"):
            render_model("MemberAccountModel", table)

    def test_nullable_and_quoted_default_are_valid_python_values(self):
        table = Table(
            "examples",
            MetaData(),
            Column("id", Integer, primary_key=True, autoincrement=False),
            Column(
                "label",
                String(30),
                nullable=False,
                server_default=text("'it''s safe'::character varying"),
            ),
            Column("note", Text, nullable=True),
        )
        model = load_generated(render_model("ExampleModel", table), "ExampleModel")
        self.assertEqual(model(id=1).label, "it's safe")
        self.assertIsNone(model(id=1).note)
        self.assertTrue(model.model_fields["id"].is_required())

    def test_sequence_generated_primary_key_is_required_on_persisted_models(self):
        table = Table(
            "examples",
            MetaData(),
            Column(
                "id",
                BigInteger,
                primary_key=True,
                server_default=text("nextval('examples_id_seq'::regclass)"),
            ),
        )
        model = load_generated(render_model("ExampleModel", table), "ExampleModel")
        self.assertEqual(model.model_validate({"id": 42}).id, 42)
        for payload in ({}, {"id": None}):
            with self.subTest(payload=payload), self.assertRaises(ValidationError):
                model.model_validate(payload)
        self.assertEqual(
            str(model.__table__.c.id.server_default.arg),
            "nextval('examples_id_seq'::regclass)",
        )

    def test_unknown_type_and_reserved_field_fail_instead_of_losing_information(self):
        for column in (Column("payload", JSON), Column("metadata", Text)):
            table = Table(
                "examples", MetaData(), Column("id", Integer, primary_key=True), column
            )
            with self.subTest(column=column.name), self.assertRaises(GenerationError):
                render_model("ExampleModel", table)

    def test_names_are_validated_before_used_as_paths(self):
        for generator, suffix in ((make_model, "Model"), (make_dao, "DAO")):
            with self.subTest(command=generator.__name__):
                self.assertEqual(
                    generator.class_stem("MemberAccount" + suffix, suffix),
                    "member_account",
                )
                for name in ("../Team", "Team", "team", "", "Team.py"):
                    with (
                        self.subTest(name=name),
                        self.assertRaises(generator.GenerationError),
                    ):
                        generator.class_stem(name, suffix)

    async def test_writer_refuses_existing_file_and_explicit_force_replaces(self):
        for generator in (make_model, make_dao):
            with (
                self.subTest(command=generator.__name__),
                tempfile.TemporaryDirectory() as directory,
            ):
                path = Path(directory) / "generated.py"
                await generator.write_source(path, "value = 1\n")
                with self.assertRaises(generator.GenerationError):
                    await generator.write_source(path, "value = 2\n")
                self.assertEqual(path.read_text(), "value = 1\n")
                await generator.write_source(path, "value = 2\n", force=True)
                self.assertEqual(path.read_text(), "value = 2\n")
                with self.assertRaises(generator.GenerationError):
                    await generator.write_source(path, "value =\n", force=True)
                self.assertEqual(path.read_text(), "value = 2\n")

    async def test_formatter_uses_async_processes_and_preserves_formatted_output(self):
        for generator in (make_model, make_dao):
            with self.subTest(command=generator.__name__):
                source = await generator.format_source("value=1\n")
                self.assertEqual(source, "value = 1\n")

    async def test_formatter_failures_are_safe(self):
        for generator in (make_model, make_dao):
            for failure in (OSError("fixture-secret"), TimeoutError("fixture-secret")):
                with (
                    self.subTest(command=generator.__name__, failure=type(failure)),
                    patch.object(
                        generator.anyio,
                        "run_process",
                        new=AsyncMock(side_effect=failure),
                    ),
                    self.assertRaises(generator.GenerationError) as caught,
                ):
                    await generator.format_source("value=1\n")
                self.assertNotIn("fixture-secret", str(caught.exception))

    async def test_formatter_uses_project_rules_from_another_directory(self):
        source = "from sqlmodel import SQLModel\nfrom src.common.constants import DAO_MAX_PAGE_SIZE\n"
        for generator in (make_model, make_dao):
            with (
                self.subTest(command=generator.__name__),
                tempfile.TemporaryDirectory() as directory,
                chdir(directory),
            ):
                formatted = await generator.format_source(source)
                result = await anyio.run_process(
                    [
                        sys.executable,
                        "-m",
                        "ruff",
                        "check",
                        "--config",
                        str(BACKEND / "pyproject.toml"),
                        "--select",
                        "I",
                        "-",
                    ],
                    input=formatted.encode(),
                    check=False,
                )
                self.assertEqual(result.returncode, 0, result.stdout.decode())

    def test_generators_work_without_the_other_generator_or_shared_module(self):
        script = """
import importlib
import sys

target, blocked = sys.argv[1:]
sys.modules["src.commands." + blocked + "_command"] = None
sys.modules["src.commands._codegen"] = None
generator = importlib.import_module("src.commands." + target + "_command")
if target == "make_model":
    from sqlalchemy import Column, Integer, MetaData, Table
    table = Table("teams", MetaData(), Column("id", Integer, primary_key=True))
    source = generator.render_model("TeamModel", table)
else:
    from sqlmodel import Field, SQLModel

    class TeamModel(SQLModel, table=True):
        __tablename__ = "teams"
        id: int = Field(primary_key=True)
        deleted_at: int = 0

    source = generator.render_dao("TeamDAO", TeamModel, "src.models.team_model")
compile(source, "generated.py", "exec")
"""
        for target, blocked in (("make_model", "make_dao"), ("make_dao", "make_model")):
            with self.subTest(command=target):
                result = subprocess.run(
                    [sys.executable, "-c", script, target, blocked],
                    cwd=BACKEND,
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=False,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_database_config_needs_no_other_services_and_selects_explicit_profile(self):
        values = {
            "DATABASE_REPORTING_DRIVER": "postgresql",
            "DATABASE_REPORTING_HOST": "database.example.invalid",
            "DATABASE_REPORTING_USERNAME": "fixture",
            "DATABASE_REPORTING_PASSWORD": "fixture-secret",
            "DATABASE_REPORTING_NAME": "fixture",
        }
        config = DatabaseConfig.from_mapping(values, "reporting")
        self.assertEqual(config.url.host, "database.example.invalid")
        self.assertNotIn("fixture-secret", repr(config))
        with self.assertRaises(GenerationError):
            DatabaseConfig.from_mapping(values, "default")
        with self.assertRaises(GenerationError) as caught:
            DatabaseConfig.from_mapping(
                values | {"DATABASE_REPORTING_PORT": "fixture-secret"}, "reporting"
            )
        self.assertNotIn("fixture-secret", str(caught.exception))

    def test_database_config_never_inherits_default_profile_fields(self):
        defaults = {
            "DATABASE_DEFAULT_DRIVER": "postgresql",
            "DATABASE_DEFAULT_HOST": "default.example.invalid",
            "DATABASE_DEFAULT_PORT": "5544",
            "DATABASE_DEFAULT_USERNAME": "default-user",
            "DATABASE_DEFAULT_PASSWORD": "default-secret",
            "DATABASE_DEFAULT_NAME": "default-db",
        }
        with self.assertRaises(GenerationError) as caught:
            DatabaseConfig.from_mapping(
                defaults
                | {
                    "DATABASE_REPORTING_DRIVER": "postgresql",
                    "DATABASE_REPORTING_HOST": "reporting.example.invalid",
                },
                "reporting",
            )
        message = str(caught.exception)
        self.assertIn("DATABASE_REPORTING_USERNAME", message)
        self.assertNotIn("default-secret", message)

        config = DatabaseConfig.from_mapping(
            defaults
            | {
                "DATABASE_REPORTING_DRIVER": "postgresql",
                "DATABASE_REPORTING_HOST": "reporting.example.invalid",
                "DATABASE_REPORTING_USERNAME": "reporting-user",
                "DATABASE_REPORTING_PASSWORD": "reporting-secret",
                "DATABASE_REPORTING_NAME": "reporting-db",
            },
            "reporting",
        )
        self.assertEqual(config.url.port, 5432)

    def test_cli_offers_command_help_from_another_directory(self):
        for command in ("make:model", "make:dao"):
            result = subprocess.run(
                [sys.executable, str(BACKEND / "cli.py"), command, "--help"],
                cwd="/tmp",
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("usage:", result.stdout)


class GeneratedDAOTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        class Base(SQLModel, registry=registry()):
            pass

        self.model = load_generated(
            render_model("MemberAccountModel", member_table()),
            "MemberAccountModel",
            base=Base,
        )
        self.model.__table__.schema = None
        source = render_dao("MemberAccountDAO", self.model, "fixture_model")
        module = ModuleType("fixture_model")
        module.MemberAccountModel = self.model
        with patch.dict(sys.modules, {"fixture_model": module}):
            self.dao_class = load_generated(source, "MemberAccountDAO")
        self.engine = create_engine("sqlite://")
        self.addCleanup(self.engine.dispose)
        with self.engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE member_accounts (id BIGINT PRIMARY KEY, "
                "team_id BIGINT NOT NULL, email VARCHAR(254), password_hash TEXT, is_enabled BOOLEAN, "
                "role_id BIGINT, auth_version BIGINT, last_login_at BIGINT, created_at BIGINT, "
                "updated_at BIGINT, deleted_at BIGINT NOT NULL)"
            )
            connection.exec_driver_sql(
                "INSERT INTO member_accounts (id, team_id, email, deleted_at) "
                "VALUES (1, 10, 'a@example.invalid', 0), (2, 20, 'b@example.invalid', 0), "
                "(3, 10, 'c@example.invalid', 100), (4, 10, 'd@example.invalid', 0)"
            )
        self.session = Session(self.engine)
        self.addCleanup(self.session.close)
        sync_session = self.session

        class AsyncSessionFixture:
            async def exec(self, statement):
                return sync_session.exec(statement)

        self.db = AsyncSessionFixture()
        self.dao = self.dao_class()

    def test_generated_dao_signature_requires_db_and_explicit_business_fields(self):
        self.assertIs(self.dao_class.model, self.model)
        for name in ("get_by_id", "list_after"):
            parameters = inspect.signature(getattr(self.dao_class, name)).parameters
            self.assertEqual(list(parameters)[:2], ["self", "db"])
            self.assertIs(parameters["db"].default, inspect.Parameter.empty)
            for field_name, parameter in list(parameters.items())[2:]:
                with self.subTest(method=name, parameter=field_name):
                    self.assertIs(parameter.kind, inspect.Parameter.KEYWORD_ONLY)

    async def test_queries_enforce_soft_delete_filters(self):
        self.assertEqual(
            (await self.dao.get_by_id(self.db, record_id=1)).email,
            "a@example.invalid",
        )
        self.assertIsNone(await self.dao.get_by_id(self.db, record_id=3))
        self.assertIsNone(await self.dao.get_by_id(self.db, record_id=999))

    async def test_generated_queries_only_select_the_bound_model_table(self):
        statements = []
        db = self.db

        class Recorder:
            async def exec(self, statement):
                statements.append(statement)
                return await db.exec(statement)

        await self.dao.get_by_id(Recorder(), record_id=1)
        await self.dao.list_after(Recorder(), after_id=1, limit=1)
        self.assertEqual(len(statements), 2)
        for statement in statements:
            self.assertEqual(statement.get_final_froms(), [self.model.__table__])
            self.assertEqual(len(statement.column_descriptions), 1)
            self.assertIs(statement.column_descriptions[0]["entity"], self.model)

    async def test_keyset_listing_is_bounded_and_stable(self):
        first = await self.dao.list_after(self.db, limit=1)
        second = await self.dao.list_after(self.db, after_id=first[0].id, limit=1)
        self.assertEqual([item.id for item in first + second], [1, 2])
        # 已软删除的记录 3 不出现在结果中。
        self.assertEqual(
            [item.id for item in await self.dao.list_after(self.db)], [1, 2, 4]
        )
        self.assertEqual(await self.dao.list_after(self.db, after_id=4), [])
        for limit in (0, -1, 101):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                await self.dao.list_after(self.db, limit=limit)

    async def test_each_call_uses_its_explicit_database(self):
        first_row = SimpleNamespace(id=1, email="first@example.invalid")
        second_row = SimpleNamespace(id=1, email="second@example.invalid")
        first_db = SimpleNamespace(
            exec=AsyncMock(return_value=SimpleNamespace(one_or_none=lambda: first_row))
        )
        second_db = SimpleNamespace(
            exec=AsyncMock(return_value=SimpleNamespace(one_or_none=lambda: second_row))
        )
        self.assertIs(await self.dao.get_by_id(first_db, record_id=1), first_row)
        self.assertIs(await self.dao.get_by_id(second_db, record_id=1), second_row)
        self.assertIs(await self.dao.get_by_id(first_db, record_id=1), first_row)
        self.assertEqual(first_db.exec.await_count, 2)
        second_db.exec.assert_awaited_once()
        with self.assertRaises(TypeError):
            await self.dao.get_by_id(record_id=1)

    async def test_models_without_soft_delete_or_single_id_are_rejected(self):
        for table in (
            Table(
                "permanent_things",
                MetaData(),
                Column("id", Integer, primary_key=True),
            ),
            Table(
                "nullable_things",
                MetaData(),
                Column("id", Integer, primary_key=True),
                Column("deleted_at", BigInteger),
            ),
            Table(
                "things",
                MetaData(),
                Column("id", Integer, primary_key=True),
                Column("team_id", Integer, primary_key=True),
                Column("deleted_at", BigInteger),
            ),
        ):
            model = load_generated(render_model("ThingModel", table), "ThingModel")
            with self.assertRaises(make_dao.GenerationError):
                render_dao("ThingDAO", model, "fixture_model")


class MetadataFidelityTests(unittest.TestCase):
    def test_reflected_primary_and_unique_include_options_are_preserved(self):

        for included in ([], ["name"]):
            with self.subTest(included=included):
                table = Table(
                    "teams",
                    MetaData(),
                    Column("id", BigInteger, Identity(always=True), nullable=False),
                    Column("code", String(64), nullable=False),
                    Column("name", String(100), nullable=False),
                    PrimaryKeyConstraint(
                        "id", name="teams_pkey", postgresql_include=included
                    ),
                    UniqueConstraint(
                        "code",
                        name="uq_teams_code",
                        postgresql_include=included,
                        postgresql_nulls_not_distinct=False,
                    ),
                    schema="public",
                )
                model = load_generated(render_model("TeamModel", table), "TeamModel")
                constraints = {c.name: c for c in model.__table__.constraints}
                self.assertEqual(list(constraints["teams_pkey"].columns.keys()), ["id"])
                self.assertEqual(
                    list(constraints["uq_teams_code"].columns.keys()), ["code"]
                )
                for name in ("teams_pkey", "uq_teams_code"):
                    self.assertEqual(
                        constraints[name].dialect_options["postgresql"]["include"],
                        included,
                    )
                self.assertEqual(
                    str(
                        CreateTable(model.__table__).compile(
                            dialect=postgresql.dialect()
                        )
                    ),
                    str(CreateTable(table).compile(dialect=postgresql.dialect())),
                )

    def test_postgresql_types_keep_their_exact_semantics(self):

        table = Table(
            "examples",
            MetaData(),
            Column("id", Integer, primary_key=True),
            Column("label", pg.CITEXT()),
            Column("score", pg.REAL()),
            Column("created", pg.TIMESTAMP(precision=3, timezone=True)),
        )
        model = load_generated(render_model("ExampleModel", table), "ExampleModel")
        columns = model.__table__.c
        self.assertIsInstance(columns.label.type, pg.CITEXT)
        self.assertIsInstance(columns.score.type, pg.REAL)
        self.assertEqual(columns.created.type.precision, 3)
        self.assertTrue(columns.created.type.timezone)

    def test_constraint_options_are_preserved(self):

        table = Table(
            "examples",
            MetaData(),
            Column("id", Integer, primary_key=True),
            Column("label", Text),
            UniqueConstraint(
                "label", name="uq_label", deferrable=True, initially="DEFERRED"
            ),
            CheckConstraint("id > 0", name="ck_id", postgresql_not_valid=True),
        )
        model = load_generated(render_model("ExampleModel", table), "ExampleModel")
        constraints = {c.name: c for c in model.__table__.constraints}
        self.assertTrue(constraints["uq_label"].deferrable)
        self.assertEqual(constraints["uq_label"].initially, "DEFERRED")
        self.assertTrue(constraints["ck_id"].dialect_options["postgresql"]["not_valid"])

    def test_inet_model_accepts_native_addresses_interfaces_and_null(self):
        table = Table(
            "ip_examples",
            MetaData(),
            Column("id", Integer, primary_key=True),
            Column("address", pg.INET()),
        )
        model = load_generated(render_model("IpExampleModel", table), "IpExampleModel")
        self.assertIsInstance(model.__table__.c.address.type, pg.INET)
        for value in [
            None,
            ip_address("192.0.2.1"),
            ip_address("2001:db8::1"),
            ip_interface("192.0.2.1/24"),
            ip_interface("2001:db8::1/64"),
        ]:
            self.assertEqual(
                model.model_validate({"id": 1, "address": value}).address, value
            )
        with self.assertRaises(ValidationError):
            model.model_validate({"id": 1, "address": "invalid"})

    def test_unrecognized_dialect_types_have_an_actionable_error(self):

        table = Table(
            "examples",
            MetaData(),
            Column("id", Integer, primary_key=True),
            Column("address", pg.CIDR()),
        )
        with self.assertRaises(GenerationError):
            render_model("ExampleModel", table)


class ReflectionBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_read_only_mode_precedes_reflection_and_engine_is_closed(self):

        state = {"read_only": False, "closed": False}
        expected = member_table()

        class Connection:
            async def execute(self, statement):
                if str(statement) != "SET TRANSACTION READ ONLY":
                    raise AssertionError("Unexpected statement before inspection")
                state["read_only"] = True

            async def run_sync(self, operation, name, schema):
                if not state["read_only"]:
                    raise AssertionError("Inspection must be read-only")
                if (name, schema) != ("member_accounts", "public"):
                    raise AssertionError("Wrong reflection scope")
                return expected

        class Engine:
            @asynccontextmanager
            async def connect(self):
                yield Connection()

            async def dispose(self):
                state["closed"] = True

        config = DatabaseConfig(URL.create("postgresql+psycopg"))
        with patch(
            "src.commands.make_model_command.create_async_engine", return_value=Engine()
        ):
            self.assertIs(
                await read_table(config, "member_accounts", "public"), expected
            )
        self.assertTrue(state["closed"])

    async def test_database_error_is_sanitized_and_engine_is_closed(self):

        state = {"closed": False}

        class Engine:
            @asynccontextmanager
            async def connect(self):
                raise OperationalError(
                    "fixture-private-statement", {}, Exception("fixture-secret")
                )
                yield  # Required to implement an async context manager that fails on entry.

            async def dispose(self):
                state["closed"] = True

        config = DatabaseConfig(URL.create("postgresql+psycopg"))
        with (
            patch(
                "src.commands.make_model_command.create_async_engine",
                return_value=Engine(),
            ),
            self.assertRaises(GenerationError) as caught,
        ):
            await read_table(config, "teams", "public")
        self.assertNotIn("fixture-secret", str(caught.exception))
        self.assertNotIn("fixture-private-statement", str(caught.exception))
        self.assertTrue(state["closed"])

    async def test_reflection_supplements_constraint_timing_from_catalog(self):

        table = member_table()
        table.primary_key.name = "member_accounts_pkey"

        class Result:
            def scalar_one_or_none(self):
                return "r"

            def mappings(self):
                return [
                    {
                        "conname": "member_accounts_pkey",
                        "condeferrable": False,
                        "condeferred": False,
                    },
                    {
                        "conname": "uq_member_accounts_team_email",
                        "condeferrable": True,
                        "condeferred": True,
                    },
                ]

        class Connection:
            dialect = postgresql.dialect()

            def execute(self, statement, parameters):
                return Result()

        with patch("src.commands.make_model_command.Table", return_value=table):
            reflected = reflect_table(Connection(), "member_accounts", "public")
        unique = next(
            c for c in reflected.constraints if isinstance(c, UniqueConstraint)
        )
        self.assertTrue(unique.deferrable)
        self.assertEqual(unique.initially, "DEFERRED")
