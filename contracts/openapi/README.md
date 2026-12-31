# OpenAPI 契约

`openapi.json` 由实际路由生成，不要手工修改。接口变更后重新生成并一起提交：

```bash
./cli.sh dev:export_openapi            # 生成
./cli.sh dev:export_openapi --check    # 缺失或过期时返回非零退出码
```

生成过程使用虚构配置，不读取 `.env`，也不连接任何服务。需要按调用端拆成多份时，在 `src/common/contracts.py` 为每个端声明前缀与分组，并在 `src/bootstrap/commands.py` 的 `project_contracts` 中各登记一份文件。
