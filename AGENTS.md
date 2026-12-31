# 后端开发规范

适用于本工程的开发人员和自动化工具。安装与运行方式见 [README.md](README.md)。

## 1. 入口与依赖

- 入口只有 `api.py`（HTTP）和 `cli.py`（命令与 Worker），都以 `src/bootstrap/host.py` 的 `HOST` 启动；项目装配不写在入口文件中。
- 依赖装在项目 `.venv`。`requirements.txt` 是运行依赖的唯一清单，`requirements-dev.txt` 只补充开发工具；直接与传递依赖都固定版本，增删依赖同步清单。
- 支持 Linux 与 macOS，不支持 Windows。
- 导入模块不得读取配置、连接服务或启动任务。

## 2. 目录与依赖方向

```text
foundation/          框架层，不得导入 src、入口或宿主测试
src/
  bootstrap/         总装：启用的服务、资源、命令、应用工厂
  controllers/       路由声明与 HTTP 边界
  schemas/           请求、响应模型与 OpenAPI 声明
  services/          业务规则、授权与事务
  daos/              单表访问
  models/            表映射
  integrations/      外部服务适配
  workers/ commands/ 常驻任务与单次命令
  dependencies/      共用的 HTTP 依赖（如认证），按需建立
  common/            常量、响应码、Redis 键、队列定义
  utils/             共用工具
```

- 调用方向：Controller / Worker / Command → Service → DAO → Model。Service 不写 SQL，Controller 不访问 DAO，DAO 不依赖 Service。
- 按类型分目录，默认平铺，一个资源对应一组同名文件。文件多到难找时再建子目录；`controllers/` 的子目录会被自动发现，地址只由 Controller 的 `prefix` 决定。
- foundation 分组：`core` 不依赖其他分组；`http` 与各 `services/*` 只依赖 `core`，服务之间互不依赖；`entry` 依赖 `core`、`http`；`patterns` 为组合层，不被其他分组依赖。由 `tests/foundation/unit/core/test_foundation_layers.py` 检查。
- `src/bootstrap` 只能被入口和 `src/commands` 导入，由 `tests/unit/test_bootstrap_boundary.py` 检查。
- `__init__.py` 保持空文件，不聚合转发。导入放在模块顶部；确需延迟导入时注明原因并加局部 `# noqa: PLC0415`。

## 3. 命名

| 职责 | 文件 | 类 |
| --- | --- | --- |
| Controller | `note_controller.py` | `NoteController` |
| Service | `note_service.py` | `NoteService` |
| DAO | `note_dao.py` | `NoteDAO` |
| Model | `note_model.py` | `NoteModel` |
| Worker | `note_worker.py` | `NoteWorker` |
| 工具 | `note_util.py` | `NoteUtil` |
| Schema | `note_schema.py` | `*RequestData`、`*ResponseData` |

- 命令名为 `组:动作`，文件为 `<组>_<动作>_command.py`。

## 4. 数据库

- 使用异步 SQLModel。表结构由 `docs/sql/` 人工维护，不自动迁移、不启动建表。
- 每张表有数据库生成的 BIGINT 主键 `id`，以及 Unix 秒字段 `created_at`、`updated_at`、`deleted_at`；`deleted_at = 0` 表示未删除，查询默认过滤已删除记录。
- 一个 DAO 只操作一个 Model 的一张表，不 JOIN；跨表由 Service 分批查询后组装，避免逐行查询。
- DAO 无状态，每个方法显式接收 `db`，其余参数用关键字传入。事务由 Service 管理，DAO 不提交。
- 金额用整数最小货币单位并注明币种。

## 5. 接口

- 路径为 `/api/<资源>/<动作>`，如 `/api/note/list`，不使用 Path 参数；契约导出时检查。
- GET 查询、POST 新建、PUT 修改、DELETE 软删除。GET、DELETE 的输入放 Query，POST、PUT 放 JSON Body。
- Query 模型不使用 `strict=True` 或整数 `Literal`，否则文本参数会被拒绝，由 `tests/unit/test_query_contracts.py` 检查。
- Controller 继承 `BaseController`，用 `@staticmethod` 加 `@route(...)` 声明异步方法；默认受保护，公开接口显式写 `public=True`。
- Pydantic 模型只用于 HTTP 边界。Controller 拆出字段后以关键字参数传给 Service，并逐字段构造响应，不直接返回 ORM 对象。
- 接口新增或变更须同步文档元数据、`TAG_GROUPS`、契约文件与测试。

统一响应：

```json
{"code": 0, "message": "success", "data": {}}
```

- `code` 为 0 表示成功，负数表示失败；`message` 用英文；`data` 始终是对象，列表放 `data.items`，分页另给 `data.total`。
- 成功用 `ApiResponse.success(data=...)`。失败抛 `BusinessError(code, message)`（预期的业务失败）或 `ServerError(code, message)`（系统失败），由统一处理器转换，不在 Controller 中拼错误响应。
- 响应码在 `src/common/response_def.py` 定义，HTTP 状态在 `src/common/response_policy.py` 登记；未登记的业务错误为 400，系统错误为 500。
- 请求标识只通过 `X-Request-ID` 响应头返回。

## 6. 依赖注入与配置

- 数据库、Redis、队列等通过 `Depends(get_db())`、`Depends(get_redis())` 等取得，不自建客户端或连接池。命名连接写作 `get_db("reporting")`。
- 新增项目级共享资源只在 `src/bootstrap/resources.py` 登记一项。
- 启用或停用服务只改 `src/bootstrap/settings.py` 的 `SERVICE_PROVIDERS`；API 必需的连接在 `src/bootstrap/application.py` 的 `API_REQUIRED_PROFILES` 声明。
- 项目配置段写成解析函数并加入 `SETTINGS_EXTENSIONS`，启动时统一校验。配置只来自所选 env 文件，不读进程环境变量。
- 真实地址、账号与密钥不得提交；`.env.example` 只放虚构值。

## 7. 缓存、队列与任务

- Redis 键与 TTL 单位定义在 `redis_key_def.py`。只缓存命中率高的读取，且必须有 TTL；数据库提交后再失效缓存。回源用 `redis.cache.get_or_load`，限流用 `redis.counters`，锁用 `redis.locks`。
- 每个业务队列是一个命名连接：在 `beanstalkd_key_def.py` 定义连接名，在 `QUEUE_PROFILES` 登记，在 env 中配置 `BEANSTALKD_<连接名>_*`。不同业务不共用 Tube。
- 消费者继承 `QueueWorker`，放在 `src/workers/`。任务可能重复投递，处理逻辑须幂等。
- 需要与数据库事务一致的入队使用 `foundation/patterns` 的发件箱，不在事务内直接入队。
- 定时任务写在 `schedule.cron`，命令须声明 `record_runs=True`，并能在中断后重新执行。

## 8. 日志与异常

- 不吞异常，不伪造成功。异常在入口边界统一记录和告警，业务层不重复记录。
- 日志默认不含实际内容，只有操作名、大小、状态与耗时。`LOG_PAYLOADS=true` 会原样写入 SQL／Redis 参数、请求正文和请求头，仅限本地排障。
- 默认模式只处理框架写入的记录，以及异常栈中的 URL 和数据库 `DETAIL`。自己写日志或构造异常消息时，不要放入密码、令牌或个人信息。
- 需要主动告警时注入 `Depends(get_alarm_util)` 并调用 `send(message=...)`。

## 9. 测试

- 使用标准库 `unittest`。`tests/unit`、`tests/integration` 测项目代码；`tests/foundation` 测框架层，不得依赖 `src`。
- 新业务逻辑要有单测，修复缺陷要有回归测试。单测不连接真实服务；集成测试只连接 `.env.test` 中填写的服务，未填写时跳过；只读写自己创建的临时库、Tube 和 Redis 键并在结束时清理，不清空或修改已有数据。
- 合并前 `./cli.sh check:quality --scope all` 须通过。
