#!/bin/sh
set -eu

# Started as root: fix ownership of the runtime directory, including bind mounts
# that Docker created as root (for example the host log directory), then drop
# to the service user. Started as non-root (--user): run the command unchanged.
if [ "$(id -u)" = '0' ]; then
    install -d -o backend -g backend -m 0750 /app/runtime/logs
    find /app/runtime \! -user backend -exec chown backend:backend '{}' +
    exec setpriv --reuid=backend --regid=backend --init-groups -- "$@"
fi

exec "$@"
