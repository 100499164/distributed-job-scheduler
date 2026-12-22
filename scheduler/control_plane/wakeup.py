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
# Each waiter holds one connection; Redis accepts 10,000 clients by default.
MAX_WAITERS = 2000
TOKEN_TTL_SECONDS = 60
TIMEOUT_SECONDS = 0.25
RETRY_AFTER_SECONDS = 1

# Top up to the requested level instead of appending, so repeating a signal is harmless.
TOP_UP = """
local missing = tonumber(ARGV[1]) - redis.call('LLEN', KEYS[1])
for _ = 1, missing do redis.call('RPUSH', KEYS[1], 1) end
if missing > 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
"""


def key(operation: str) -> str:
    return "ready:" + operation


class Wakeup:
    def __init__(self, url: str, metrics: Metrics) -> None:
        self.metrics = metrics
        self.sync = Redis.from_url(
            url,
            socket_connect_timeout=TIMEOUT_SECONDS,
            socket_timeout=TIMEOUT_SECONDS,
            retry=Retry(NoBackoff(), 0),
        )
        # BLPOP outlives any sensible socket timeout; wait() bounds it instead.
        self.waiting = AsyncRedis.from_url(
            url,
            max_connections=MAX_WAITERS,
            socket_connect_timeout=TIMEOUT_SECONDS,
            socket_timeout=None,
            retry=AsyncRetry(NoBackoff(), 0),
        )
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

    async def wait(self, operations: Sequence[str], seconds: float) -> bool:
        """Return True when there may be work, False on timeout or if Redis is unavailable."""
        if not self._available():
            return False
        keys = [key(operation) for operation in operations]
        try:
            async with asyncio.timeout(seconds + TIMEOUT_SECONDS * 2):
                if await self.waiting.blpop(keys, timeout=seconds) is None:
                    return False
                # The caller claims after this, so it sees all work signalled by the deleted tokens;
                # later work leaves new ones. Otherwise leftovers of a finished job would each cost
                # an empty claim.
                await self.waiting.delete(*keys)
                return True
        except MaxConnectionsError:
            # A local limit, not an outage: this worker polls and the others keep waiting.
            return False
        except (RedisError, OSError) as exc:
            self._failed(exc)
            return False

    async def close(self) -> None:
        self.sync.close()
        await self.waiting.aclose()
