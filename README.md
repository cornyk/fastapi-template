# FastAPI Template

English | [简体中文](README.zh-CN.md)

A starting point for Python 3.11 + FastAPI backends. The API, one-off commands, long-running workers and the scheduler share one set of configuration, logging, dependency injection and error handling. It contains no business code and uses an MVC-style layout grouped by type.

| What | Where |
| --- | --- |
| Framework layer (reusable as a whole, no business dependencies) | `foundation/` |
| Project assembly: paths, enabled services, resources, contract | `src/bootstrap/` |
| MVC layers | `src/controllers/`, `src/schemas/` (request and response models), `src/services/`, `src/daos/`, `src/models/` |
| Health checks and online API docs | `src/controllers/health_controller.py`, `src/controllers/docs_controller.py` |
| Feishu (Lark) alerts: enqueue → worker delivery | `src/utils/alarm_util.py`, `src/workers/alarm_worker.py` |
| Code generators: `make:model`, `make:dao`, `make:service`, `make:command` | `src/commands/` |
| Framework table `command_runs` (command run history) | `docs/sql/framework.sql` |

Supported services: PostgreSQL / MySQL / SQLite, Redis, Beanstalkd, Meilisearch and S3. Development conventions are in [AGENTS.md](AGENTS.md) (Chinese). Comments in `.env.example` and `src/` are also in Chinese.

## Getting started

You need Python 3.11, PostgreSQL, Redis and Beanstalkd. Meilisearch and S3 are optional and stay disabled until configured.

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
cp .env.example .env
```

Fill in at least these values in `.env`:

- `DATABASE_DEFAULT_HOST`, `DATABASE_DEFAULT_USERNAME`, `DATABASE_DEFAULT_PASSWORD`, `DATABASE_DEFAULT_NAME`
- `REDIS_DEFAULT_HOST`
- `BEANSTALKD_ALARM_HOST` (the alert queue; the API, CLI and workers all validate it at startup)

Run `docs/sql/framework.sql` once in your database (the application never creates tables), then:

```bash
./cli.sh check:services     # check the configured connections
./api.sh dev                # hot reload; use ./api.sh start for production
```

- API docs: <http://127.0.0.1:8000/docs> (disabled when `APP_ENV=production`)
- Liveness and readiness: `/health/live`, `/health/ready`

## Workers and commands

```bash
./cli.sh list                              # list all commands
./cli.sh worker alarm start                # deliver alerts; needs FEISHU_ALARM_DEVELOPER_WEBHOOK_URL
./cli.sh worker schedule start             # run schedule.cron; only one per environment
./cli.sh schedule:check                    # validate the schedule file and the run history table
```

`start` can be replaced with `stop`, `restart` or `status`. The same applies to `./api.sh`.

## Adding a resource

This example uses a `notes` table. Tables need an `id` primary key and three BIGINT columns: `created_at`, `updated_at` and `deleted_at`.

1. Write the table's SQL in `docs/sql/`, run it yourself, and add the file name to `SQL_FILES` in `tests/support.py`, which integration tests run in an empty database.
2. Generate the data layer: `./cli.sh make:model NoteModel`, then `./cli.sh make:dao NoteDAO`.
3. Generate the service: `./cli.sh make:service NoteService --dao NoteDAO`.
4. Write `src/schemas/note_schema.py` and `src/controllers/note_controller.py`, and set the controller's `prefix`, such as `/api/note`. Controllers are discovered automatically.
5. Add the controller's `tags` to `TAG_GROUPS` in `src/common/contracts.py`, then run `./cli.sh dev:export_openapi`.

The template has no built-in login. Endpoints are protected by default: a controller must either define `authentication` or set `public=True` in `@route(...)`, otherwise startup fails. To add login, create a base controller that declares `authentication = Depends(...)`, and have your business controllers inherit from it.

## Before going live

- CORS: the API accepts browser requests from any origin. To allow only your own frontend, keep `allow_cross_origin=True` in `src/bootstrap/application.py` and add `cors_origins={"https://your-frontend.example"}`.
- Logs: keep `LOG_PAYLOADS=false`. When enabled, passwords, tokens and request bodies are written to `runtime/logs/` as they are.
- Reverse proxy: set `API_FORWARDED_ALLOW_IPS` to match your deployment, otherwise client IPs and rate limits will be wrong.
- Set `APP_ENV=production` to disable the online API docs.

## Checks and tests

```bash
./cli.sh check:quality --scope all         # format, lint, types, unit tests, API contract
./cli.sh check:integration --scope all     # integration tests against the services in .env.test
```

`--scope` accepts `app` (default, project code), `foundation` or `all`. Integration tests run directly on your machine and do not start any service. Put the services to test in `.env.test`, in the same format as `.env`; fill in only the ones you have. Tests that need a missing service are skipped, and `.env` is never used instead.

- Databases: give one connection with `DRIVER=postgresql`, one with `DRIVER=mysql`, or both. The account must be able to create databases.
- Redis and Beanstalkd: fill in the `DEFAULT` connection.
- Tests work in temporary databases, tubes and Redis keys named `test_integration_<random>` and remove them afterwards. An interrupted run may leave some behind. Do not point `.env.test` at production.

## Using it for a new project

Copy the directory without `.venv`, `.env` and the runtime files in `runtime`. Then change `APP_NAME` in `.env` and `CONTRACT_TITLE` in `src/common/contracts.py`.

For Docker deployments, one image serves every role depending on its start command. Set `API_HOST=0.0.0.0` in the mounted `/app/.env`.
