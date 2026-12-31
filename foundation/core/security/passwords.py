"""Argon2id password hashing with bounded off-loop CPU work."""

import asyncio
from collections.abc import Callable
from contextvars import copy_context
from functools import partial
from typing import TypeVar

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

# Public dummy hash; a missing or malformed stored hash can never authenticate.
DUMMY_HASH = "$argon2id$v=19$m=19456,t=2,p=1$ChPQ6GwLGDSbOaTQjhkeOA$g5ks1+ddyVMinxv00+YT3vXJyQLsGsAcCA5gIo5Gci4"
# Upper bound on UTF-8 input bytes before scheduling expensive password work.
MAX_PASSWORD_BYTES = 1024
_Result = TypeVar("_Result")


class PasswordHashing:
    """Run Argon2id work in threads with two concurrent calls per instance.

    Share an instance within its event loop to retain the concurrency bound.
    This provides hashing only: callers own account lookup, login rate limits,
    credential storage and any decision to upgrade existing hashes.
    """

    def __init__(self) -> None:
        """Use 19456 KiB memory, two iterations and one Argon2 lane per hash."""
        # Stateless algorithm policy shared by this instance's bounded thread work.
        self._hasher = PasswordHasher(time_cost=2, memory_cost=19456, parallelism=1)
        # Loop-owned permits remain occupied until CPU work actually finishes.
        self._slots = asyncio.Semaphore(2)

    async def hash(self, password: str) -> str:
        """Return a freshly salted hash for a nonempty, at-most-1024-byte password.

        The bound is measured after UTF-8 encoding, not by character count.
        Invalid lengths raise ValueError; hashing errors propagate. Cancellation
        returns promptly, but running thread work retains its concurrency slot.
        """
        if not password or len(password.encode()) > MAX_PASSWORD_BYTES:
            raise ValueError("Invalid password length")
        return await self._run(partial(self._hasher.hash, password))

    async def verify(self, stored: str | None, password: str) -> bool:
        """Verify a stored hash without accepting a missing or corrupt hash.

        Empty or oversized UTF-8 inputs return False without expensive work.
        Missing/invalid hashes perform dummy verification for eligible inputs;
        this does not promise identical timing for every failure. Verification
        failures return False; unrelated operational exceptions propagate.
        """
        if not password or len(password.encode()) > MAX_PASSWORD_BYTES:
            return False
        return await self._run(partial(self._verify, stored, password))

    async def _run(self, operation: Callable[[], _Result]) -> _Result:
        """Keep the permit until actual executor completion, even after cancellation.

        The event loop owns and drains its default executor at shutdown. Copy
        request context into the thread without letting thread changes escape.
        """
        await self._slots.acquire()
        try:
            future = asyncio.get_running_loop().run_in_executor(
                None, copy_context().run, operation
            )
        except BaseException:
            self._slots.release()
            raise

        def completed(result: asyncio.Future[_Result]) -> None:
            """Release the CPU slot and observe failures even after caller cancellation."""
            self._slots.release()
            # A cancelled caller no longer awaits this result. Retrieve failures
            # without suppressing their propagation to a caller still awaiting.
            if not result.cancelled():
                result.exception()

        future.add_done_callback(completed)
        return await asyncio.shield(future)

    def _verify(self, stored: str | None, password: str) -> bool:
        """Run thread-side verification and dummy work for unusable stored hashes."""
        try:
            valid = self._hasher.verify(stored or DUMMY_HASH, password)
            return bool(stored) and valid
        except VerifyMismatchError:
            # A valid hash already performed the full password verification work.
            return False
        except (InvalidHashError, VerificationError):
            # Argon2-looking corrupt hashes can raise VerificationError before
            # doing the costly work, rather than the parser's InvalidHashError.
            try:
                self._hasher.verify(DUMMY_HASH, password)
            except VerificationError:
                pass
            return False


async def get_password_hashing() -> PasswordHashing:
    """Host binding point for a shared hasher and its CPU concurrency budget.

    The host opens one instance per resource scope; unbound use fails loudly.
    """
    raise RuntimeError("Password hashing dependency is not bound by the application")
