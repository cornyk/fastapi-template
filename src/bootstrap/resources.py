"""项目辅助资源的唯一声明：每项资源只登记一次，三入口共用同一份清单。

每项 HostResource 同时说明业务依赖的绑定点（Service 通过 Depends 声明）和在资源作用域内
的创建方式；作用域生命周期由 foundation 统一管理：HTTP 在应用生命周期、Worker 在进程
生命周期内一次打开，CLI 在单次执行内首次解析时才打开对应的那一项。新增资源只在本文件
追加一项，无需修改入口。告警工具需要在配置加载失败时仍能上报，独立由
src/bootstrap/host.py 的异常处理器工厂在出错时按需创建。
"""

from collections.abc import Sequence
from typing import Any

from foundation.core.resources.scope import HostResource
from foundation.core.security.passwords import PasswordHashing, get_password_hashing

# 项目辅助资源清单，按声明顺序打开、逆序关闭；作用域内共享各自的并发预算。
PROJECT_RESOURCES: Sequence[HostResource[Any]] = (
    # 密码计算器，作用域内共享计算并发限制。
    HostResource.value(get_password_hashing, lambda _: PasswordHashing()),
)
