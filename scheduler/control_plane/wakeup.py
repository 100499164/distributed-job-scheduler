"""Redis hints that wake idle workers. PostgreSQL alone decides who gets which task.

Each operation has a list of tokens meaning "there may be work". BLPOP hands every token to exactly
one waiter, so a one-task job does not stampede the whole pool. Tokens can be lost, duplicated or
stale: a spurious one costs an empty claim, and a missing one delays work until the next recovery
sweep signals it again or the wait expires.
"""

import asyncio
import time
from collections.abc import Sequence

from redis import Redis, RedisError
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.retry import Retry as AsyncRetry
from redis.backoff import NoBackoff
from redis.exceptions import MaxConnectionsError
from redis.retry import Retry

from scheduler.observability import Metrics, event

MAX_TOKENS = 256
MAX_WAITERS = 2000
# File descriptors kept for heartbeats, completions, PostgreSQL and the rest of the process.
RESERVED_DESCRIPTORS = 256
TOKEN_TTL_SECONDS = 60
TIMEOUT_SECONDS = 0.25
RETRY_AFTER_SECONDS = 1
PROBE_INTERVAL_SECONDS = 0.5
PROBE_TIMEOUT_SECONDS = 0.5

# Top up to the requested level instead of appending, so repeating a signal is harmless.
TOP_UP = """
local missing = tonumber(ARGV[1]) - redis.call('LLEN', KEYS[1])
for _ = 1, missing do redis.call('RPUSH', KEYS[1], 1) end
if missing > 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
"""


def key(operation: str) -> str:
    return "ready:" + operation


def max_waiters() -> int:
    """How many claims may wait without starving other requests of file descriptors.

    Each waiter holds two: its HTTP connection and its Redis connection.
    """
    try:
        import resource
    except ImportError:
        # Windows has no such limit to read, so assume the usual one.
        limit = 1024
    else:
        limit, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        if limit == resource.RLIM_INFINITY:
            return MAX_WAITERS

    return max(1, min(MAX_WAITERS, (limit - RESERVED_DESCRIPTORS) // 2))


class Wakeup:
    def __init__(self, url: str, metrics: Metrics) -> None:
        self.metrics = metrics
        self.sync = Redis.from_url(
            url,
            socket_connect_timeout=TIMEOUT_SECONDS,
            socket_timeout=TIMEOUT_SECONDS,
            retry=Retry(NoBackoff(), 0),
        )
        # BLPOP outlives any sensible socket timeout; _probe() notices when Redis stops answering.
        self.waiting = AsyncRedis.from_url(
            url,
            max_connections=max_waiters(),
            socket_connect_timeout=TIMEOUT_SECONDS,
            socket_timeout=None,
            retry=AsyncRetry(NoBackoff(), 0),
        )
        self.probing = AsyncRedis.from_url(
            url, socket_connect_timeout=TIMEOUT_SECONDS, retry=AsyncRetry(NoBackoff(), 0)
        )
        self.probe: asyncio.Task[None] | None = None
        self.deadlines: set[asyncio.Timeout] = set()
        self.retry_at = 0.0

    def _available(self) -> bool:
        return time.monotonic() >= self.retry_at

    def _failed(self, exc: Exception) -> None:
        # Stop trying for a moment: an unreachable Redis must not add its timeout to every request.
        self.retry_at = time.monotonic() + RETRY_AFTER_SECONDS
        self.metrics.wakeup_errors.inc()
        event("wakeup_unavailable", reason=type(exc).__name__)

    def signal(self, operation: str, count: int) -> None:
        if not self._available():
            return
        try:
            self.sync.eval(TOP_UP, 1, key(operation), min(count, MAX_TOKENS), TOKEN_TTL_SECONDS)
        except (RedisError, OSError) as exc:
            self._failed(exc)

    async def _probe(self) -> None:
        """Release every waiting claim as soon as Redis stops answering.

        One probe serves all of them. Splitting each BLPOP into short ones would also find out, but
        with 1,000 waiters that alone made a healthy Redis miss its deadlines.
        """
        while self.deadlines:
            try:
                async with asyncio.timeout(PROBE_TIMEOUT_SECONDS):
                    await self.probing.ping()
            except (RedisError, OSError) as exc:
                if self._available():
                    self._failed(exc)
                now = asyncio.get_running_loop().time()
                for deadline in self.deadlines:
                    if not deadline.expired():
                        deadline.reschedule(now)
                return
            await asyncio.sleep(PROBE_INTERVAL_SECONDS)

    async def wait(self, operations: Sequence[str], seconds: float) -> bool:
        """Return True when there may be work, False on timeout or if Redis is unavailable."""
        if not self._available():
            return False
        keys = [key(operation) for operation in operations]
        try:
            async with asyncio.timeout(seconds + TIMEOUT_SECONDS * 2) as deadline:
                self.deadlines.add(deadline)
                if self.probe is None or self.probe.done():
                    self.probe = asyncio.create_task(self._probe())
                try:
                    return await self.waiting.blpop(keys, timeout=seconds) is not None
                finally:
                    self.deadlines.discard(deadline)
        except MaxConnectionsError:
            # A local limit, not an outage: this worker polls and the others keep waiting.
            return False
        except (RedisError, OSError) as exc:
            # All waiters fail together, but it is a single outage.
            if self._available():
                self._failed(exc)
            return False

    async def clear(self, operations: Sequence[str]) -> None:
        """Drop leftover tokens, which would otherwise cost an empty claim each.

        Work may be signalled just before this, so the caller must look for it again afterwards.
        """
        if not self._available():
            return
        try:
            async with asyncio.timeout(TIMEOUT_SECONDS):
                await self.waiting.delete(*[key(operation) for operation in operations])
        except MaxConnectionsError:
            pass
        except (RedisError, OSError) as exc:
            if self._available():
                self._failed(exc)

    async def close(self) -> None:
        if self.probe:
            self.probe.cancel()
        self.sync.close()
        await self.probing.aclose()
        await self.waiting.aclose()
