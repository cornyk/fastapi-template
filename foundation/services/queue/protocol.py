"""Bounded asyncio implementation of the Beanstalkd commands used by this backend.

Wire format: https://github.com/beanstalkd/beanstalkd/blob/master/doc/protocol.txt
Only flat scalar statistics are needed; no general YAML deserialization is used.
"""

import asyncio
import re
from dataclasses import dataclass

from foundation.services.queue.messages import PublishedButHeld

# Bound buffered job/statistics bodies and complete response lines, in bytes.
MAX_FRAME_BYTES = 1024 * 1024
MAX_LINE_BYTES = 1024
# Beanstalk priority is an unsigned integer; smaller values are served first.
DEFAULT_PRIORITY = 65536
MAX_PRIORITY = 2**32 - 1


class ProtocolError(RuntimeError):
    """A safe error without server response bodies or connection details."""


class JobTooBig(ValueError):
    """The server refused the job as larger than its maximum job size (-z).

    Nothing was stored; the same job can never be accepted by this server.
    """


class JobBuried(ProtocolError, PublishedButHeld):
    """The server stored the job but buried it (it ran out of memory).

    The job exists and will not run until kicked, so publishing again would
    create a duplicate. job_id identifies it for manual handling.
    """

    def __init__(self, job_id: int) -> None:
        """Keep the broker's job ID of the buried job."""
        super().__init__(f"Queue job was stored but buried: job_id={job_id}")
        self.job_id = job_id


@dataclass(frozen=True)
class Job:
    """A broker-issued numeric ID and opaque body bytes from one reservation.

    The ID alone does not establish current lease ownership or authorize the
    payload. Higher layers decode the envelope and track the reserving stream.
    """

    # Broker-assigned numeric job identity, distinct from the envelope task ID.
    id: int
    # Bounded raw message bytes; this transport does not interpret the payload.
    body: bytes


def _encoded_tube(tube: str) -> bytes:
    """Validate one ASCII tube name and return its wire form."""
    if not re.fullmatch(r"[A-Za-z0-9+/$;_.()][A-Za-z0-9+/$;_.()\-]{0,199}", tube):
        raise ValueError("Invalid queue tube")
    return tube.encode("ascii")


class BeanstalkClient:
    """Serialize commands on one stream and close it after a command failure.

    Deadlines include waiting for the stream lock. Cancellation or an incomplete
    reply closes the stream because its framing and command result are uncertain;
    callers must not blindly replay mutations. This layer does not track leases.
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        timeout: float,
    ) -> None:
        """Adopt an already connected reader/writer and a timeout in seconds.

        The creating scope must call close(); construction does not select a
        tube. Callers supply a positive timeout and a bounded StreamReader.
        """
        # Owned stream endpoints and per-command/close budget in seconds.
        self._reader, self._writer, self._timeout = reader, writer, timeout
        # Prevent interleaved requests/replies on the same protocol stream.
        self._lock = asyncio.Lock()

    @property
    def closed(self) -> bool:
        """Report local writer shutdown, without probing remote connectivity."""
        return self._writer.is_closing()

    def abort(self) -> None:
        """Discard the local transport immediately when an outer budget is exhausted.

        No acknowledgment or retry is implied. Publication may have reached the
        broker already; callers must preserve that uncertainty.
        """
        self._writer.transport.abort()

    async def close(self) -> None:
        """Close the writer and await shutdown within the configured seconds.

        Socket/timeout errors during shutdown are ignored after initiating close;
        cancellation propagates. This does not acknowledge any reserved jobs.
        """
        self._writer.close()
        try:
            async with asyncio.timeout(self._timeout):
                await self._writer.wait_closed()
        except asyncio.CancelledError:
            self.abort()
            raise
        except (OSError, TimeoutError):
            # Do not leave buffered transport shutdown pending beyond its budget.
            self.abort()

    async def _command(
        self,
        command: bytes,
        pattern: bytes,
        *,
        body: bytes | None = None,
        frame: bool = False,
        timeout: float | None = None,
    ) -> tuple[tuple[bytes, ...], bytes]:
        """Exchange one serialized command and validate bounded line/body framing.

        Return regex captures plus optional body bytes. The deadline includes
        lock acquisition; any failure closes the stream to prevent reply reuse.
        """
        try:
            async with asyncio.timeout(
                timeout if timeout is not None else self._timeout
            ):
                async with self._lock:
                    if self.closed:
                        raise ProtocolError("Queue connection is closed")
                    self._writer.write(command + b"\r\n")
                    if body is not None:
                        self._writer.write(body + b"\r\n")
                    await self._writer.drain()
                    try:
                        line = await self._reader.readuntil(b"\r\n")
                    except asyncio.LimitOverrunError:
                        raise ProtocolError(
                            "Queue response line exceeds limit"
                        ) from None
                    if len(line) > MAX_LINE_BYTES:
                        raise ProtocolError("Queue response line exceeds limit")
                    match = re.fullmatch(pattern + rb"\r\n", line)
                    if match is None:
                        raise ProtocolError("Unexpected queue response")
                    groups = match.groups()
                    payload = b""
                    if frame and groups[-1] is not None:
                        size = int(groups[-1])
                        if size > MAX_FRAME_BYTES:
                            raise ProtocolError("Queue response body exceeds limit")
                        data = await self._reader.readexactly(size + 2)
                        if not data.endswith(b"\r\n"):
                            raise ProtocolError("Invalid queue body terminator")
                        payload = data[:-2]
                    return groups, payload
        except BaseException:
            # An incomplete reply or canceled write makes reuse and retries unsafe.
            self._writer.close()
            raise

    async def use_tube(self, tube: str) -> None:
        """Select where this stream publishes; reservations keep their watch list.

        Invalid names raise ValueError before any command.
        """
        encoded = _encoded_tube(tube)
        await self._command(b"use " + encoded, b"USING " + re.escape(encoded))

    async def select_tube(self, tube: str) -> None:
        """Configure publication and watch state for one validated ASCII tube name.

        Intended for a fresh stream: non-default tubes remove the default watch,
        but this does not reset arbitrary previous watch state. Invalid names
        raise ValueError before any command; partial setup failures close the
        stream through the command boundary.
        """
        encoded = _encoded_tube(tube)
        await self.use_tube(tube)
        await self._command(b"watch " + encoded, rb"WATCHING [0-9]+")
        if tube != "default":
            await self._command(b"ignore default", rb"WATCHING 1")

    async def put(
        self, body: bytes, *, delay: int, ttr: int, priority: int = DEFAULT_PRIORITY
    ) -> int:
        """Send at most MAX_FRAME_BYTES and return the server-assigned job ID.

        Delay and TTR are seconds, and priority an unsigned 32-bit number (smaller
        is reserved first), all validated by higher layers. Oversized bodies
        raise ValueError before I/O; JobTooBig (a ValueError) means the server
        refused the size, JobBuried that it stored the job but buried it. Other
        failures may already have inserted the job, so their exceptions are not
        evidence that publication was rejected.
        """
        if len(body) > MAX_FRAME_BYTES:
            raise ValueError("Queue message exceeds size limit")
        groups, _ = await self._command(
            f"put {priority} {delay} {ttr} {len(body)}".encode(),
            # Grouped: the caller appends CRLF, which must apply to both forms.
            rb"(?:(INSERTED|BURIED) ([0-9]+)|(JOB_TOO_BIG|DRAINING|OUT_OF_MEMORY))",
            body=body,
        )
        state, job_id, refused = groups
        if refused == b"JOB_TOO_BIG":
            raise JobTooBig("Queue job exceeds the server's maximum job size")
        if refused is not None:
            # DRAINING or OUT_OF_MEMORY: nothing stored; the server may recover.
            raise ProtocolError("Queue server is not accepting jobs")
        if state == b"BURIED":
            raise JobBuried(int(job_id))
        return int(job_id)

    async def reserve(self, *, timeout: int) -> Job | None:
        """Wait up to the broker timeout in seconds; None means TIMED_OUT only.

        The local deadline allows at least one additional second for the reply.
        Transport/protocol failures raise instead of masquerading as an empty
        queue. The caller owns lease renewal and acknowledgment of returned jobs.
        """
        groups, body = await self._command(
            f"reserve-with-timeout {timeout}".encode(),
            rb"(?:TIMED_OUT|RESERVED ([0-9]+) ([0-9]+))",
            frame=True,
            timeout=max(self._timeout, timeout + 1),
        )
        return None if groups[0] is None else Job(int(groups[0]), body)

    async def touch(self, job: Job) -> None:
        """Renew a job reserved on this stream; missing ownership is an error."""
        await self._command(f"touch {job.id}".encode(), b"TOUCHED")

    async def delete(self, job: Job) -> None:
        """Delete the broker job; the lease-aware wrapper must first check ownership."""
        await self._command(f"delete {job.id}".encode(), b"DELETED")

    async def release(self, job: Job, *, delay: int) -> None:
        """Release a reservation with a caller-validated delay in seconds.

        The job returns at the default priority, whatever it was published with.
        """
        await self._command(
            f"release {job.id} {DEFAULT_PRIORITY} {delay}".encode(), b"RELEASED"
        )

    async def bury(self, job: Job) -> None:
        """Move a reservation out of automatic consumption until operator recovery."""
        await self._command(f"bury {job.id} {DEFAULT_PRIORITY}".encode(), b"BURIED")

    async def _stats(self, command: bytes) -> dict[str, str]:
        """Parse unique scalar statistics and close the stream on malformed data."""
        _, body = await self._command(command, rb"OK ([0-9]+)", frame=True)
        try:
            lines = body.decode("ascii").splitlines()
            if not lines or lines[0] != "---":
                raise ValueError
            stats = {}
            for line in lines[1:]:
                key, separator, value = line.partition(": ")
                if (
                    not separator
                    or not re.fullmatch(r"[a-z][a-z0-9-]*", key)
                    or key in stats
                ):
                    raise ValueError
                stats[key] = value
            return stats
        except (UnicodeError, ValueError):
            await self.close()
            raise ProtocolError("Invalid queue statistics") from None

    async def stats_job(self, job: Job) -> dict[str, str]:
        """Read flat scalar job statistics; callers validate required keys/units."""
        return await self._stats(f"stats-job {job.id}".encode())

    async def stats(self) -> dict[str, str]:
        """Read broker statistics without deserializing arbitrary YAML objects."""
        return await self._stats(b"stats")
