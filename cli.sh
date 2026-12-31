#!/bin/sh
set -eu

# Resolve the project environment without changing the caller's working directory.
backend_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ ! -x "$backend_dir/.venv/bin/python" ]; then
    printf '%s\n' 'Project virtual environment is missing. Create .venv and install dependencies first.' >&2
    exit 1
fi

# Replace the shell so signals, process identity and exit status reach the entry point.
exec "$backend_dir/.venv/bin/python" "$backend_dir/cli.py" "$@"
