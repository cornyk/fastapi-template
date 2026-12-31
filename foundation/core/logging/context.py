"""Execution correlation shared by HTTP middleware and queue consumers.

This context carries an observability identifier only. It is never an identity,
site scope or authorization source; business security context stays explicit.
"""

from contextvars import ContextVar

# Each entry boundary owns its set/reset token, including exceptional exits.
# HTTP uses the request ID; a validated queue envelope uses its task ID. The
# default marks work outside either scope. ContextVar isolates concurrent async
# tasks and follows context copied into worker threads; threads do not own reset.
request_id: ContextVar[str] = ContextVar("log_request_id", default="-")
