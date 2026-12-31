"""项目启用的 foundation 内置命令：按本项目路径、服务、测试范围与运行记录装配。

控制台入口把这里的命令与 src/commands 自动发现的项目命令合并，名称重复时拒绝启动。
本模块导入时不读取配置、不加载 ORM、业务路由或调度器；这些依赖都在命令实际执行时
按需导入。
"""

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from foundation.core.config.settings import Settings
from foundation.entry.cli.builtin.clean import clean_command
from foundation.entry.cli.builtin.integration import check_integration_command
from foundation.entry.cli.builtin.openapi import export_openapi_command, render_openapi
from foundation.entry.cli.builtin.quality import check_quality_command
from foundation.entry.cli.builtin.services import check_services_command
from foundation.entry.cli.command import Command
from src.bootstrap.settings import BACKEND_DIR, LOG_DIR, SERVICE_PROVIDERS

if TYPE_CHECKING:
    from fastapi import FastAPI


# 版本控制中的接口契约路径，导出和校验共用。
CONTRACT_PATH = BACKEND_DIR / "contracts" / "openapi" / "openapi.json"

# 单测范围：默认只跑业务（app）；foundation 只跑框架；all 两者都跑（合并前门禁）。
UNIT_TEST_SCOPES = {
    "app": ("tests/unit",),
    "foundation": ("tests/foundation/unit",),
    "all": ("tests/unit", "tests/foundation/unit"),
}
# 集成测试范围，含义同上。
INTEGRATION_TEST_SCOPES = {
    "app": ("tests/integration",),
    "foundation": ("tests/foundation/integration",),
    "all": ("tests/integration", "tests/foundation/integration"),
}


def create_offline_app() -> "FastAPI":
    """用虚构配置装配实际应用，只注册路由，不启动生命周期或客户端。"""
    from src.bootstrap.application import create_app  # noqa: PLC0415 - 导出时才加载业务路由。

    # 告警工具在装配时按连接名选取队列，因此虚构配置同样声明告警连接。
    settings = Settings.from_mapping(
        {
            "DATABASE_DEFAULT_DRIVER": "postgresql",
            "DATABASE_DEFAULT_HOST": "documentation.invalid",
            "DATABASE_DEFAULT_USERNAME": "documentation",
            "DATABASE_DEFAULT_PASSWORD": "not-used",
            "DATABASE_DEFAULT_NAME": "documentation",
            "REDIS_DEFAULT_HOST": "documentation.invalid",
            "BEANSTALKD_ALARM_HOST": "documentation.invalid",
            "BEANSTALKD_ALARM_TUBE": "alarm",
        },
        providers=SERVICE_PROVIDERS,
    )
    return create_app(settings, configure_logs=False)


def check_fixed_paths(schema: Mapping[str, Any]) -> None:
    """业务接口使用固定 URL：/api/ 下的路径不得含路径模板或 path 参数。"""
    for path, path_item in schema.get("paths", {}).items():
        if not path.startswith("/api/"):
            continue
        if "{" in path or "}" in path:
            raise ValueError(
                f"Path parameters are not allowed for business APIs: {path}"
            )
        entries = [path_item] + [
            item for item in path_item.values() if isinstance(item, dict)
        ]
        for entry in entries:
            if any(
                parameter.get("in") == "path"
                for parameter in entry.get("parameters", [])
            ):
                raise ValueError(
                    f"Path parameters are not allowed for business APIs: {path}"
                )


def project_contracts() -> dict[Path, Mapping[str, Any]]:
    """用离线应用生成接口契约；分端后在此为每个端追加一份文件。"""
    from src.common.contracts import project_openapi  # noqa: PLC0415 - 导出时才加载。

    return {CONTRACT_PATH: project_openapi(create_offline_app())}


def render_contract(schema: Mapping[str, Any] | None = None) -> str:
    """校验固定路径后按稳定格式序列化；省略参数时使用项目契约。"""
    if schema is None:
        from src.common.contracts import project_openapi  # noqa: PLC0415 - 导出时才加载。

        schema = project_openapi(create_offline_app())
    check_fixed_paths(schema)
    return render_openapi(schema)


# 控制台入口合并的全部内置命令；新增或调整只改这里。
BUILTIN_COMMANDS: tuple[Command, ...] = (
    check_services_command(providers=SERVICE_PROVIDERS, log_dir=LOG_DIR),
    check_quality_command(
        root=BACKEND_DIR,
        test_scopes=UNIT_TEST_SCOPES,
        default_scope="app",
        extra_steps=(
            ("OpenAPI contract", ("cli.py", "dev:export_openapi", "--check")),
        ),
    ),
    check_integration_command(
        root=BACKEND_DIR,
        test_scopes=INTEGRATION_TEST_SCOPES,
        default_scope="app",
    ),
    clean_command(root=BACKEND_DIR, source_dirs=("foundation", "src", "tests")),
    export_openapi_command(contracts=project_contracts, validate=check_fixed_paths),
)
