FROM python:3.11-slim-bookworm

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt ./
RUN python -m venv .venv \
    && .venv/bin/python -m pip install --no-cache-dir -r requirements.txt \
    && .venv/bin/python -m pip check

COPY foundation/ foundation/
COPY src/ src/
COPY contracts/openapi/openapi.json contracts/openapi/
COPY api.py api.sh cli.py cli.sh docker-entrypoint.sh schedule*.cron ./

RUN chmod -R a+rX src foundation contracts \
    && chmod 0644 api.py cli.py schedule*.cron \
    && chmod 0755 api.sh cli.sh docker-entrypoint.sh \
    && groupadd --gid 10001 backend \
    && useradd --uid 10001 --gid backend --no-create-home backend \
    && install -d -o backend -g backend -m 0750 /app/runtime
# The entrypoint starts as root only to fix /app/runtime ownership (bind-mounted
# log directories are created by Docker as root), then drops to the backend
# user. Run control commands as that user too: docker exec -u backend ...
ENTRYPOINT ["./docker-entrypoint.sh"]

# One image serves every role; override the command per container, for example
# ["./cli.sh", "worker", "alarm", "start"]; run exactly one
# ["./cli.sh", "worker", "schedule", "start"] per environment for scheduled commands.
# Set the stop grace period above API/WORKER_GRACEFUL_TIMEOUT_SECONDS (default 30s).
# Set API_HOST=0.0.0.0 and API_PORT=8000 in the mounted application dotenv file.
EXPOSE 8000
CMD ["./api.sh", "start"]
