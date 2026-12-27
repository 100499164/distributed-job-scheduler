"""A hint must reach a worker that can use it.

No recovery sweep runs here: it would repair a lost hint within a second and hide the mistake.
"""

import asyncio
import threading
import time
from uuid import uuid4

import pytest
from redis import Redis
from redis.exceptions import MaxConnectionsError
from test_capabilities import job, register

from scheduler.config import Settings
from scheduler.control_plane.domain import Conflict
from scheduler.control_plane.jobs import Jobs
from scheduler.control_plane.scheduling import Scheduler
from scheduler.control_plane.wakeup import Wakeup, key
from scheduler.observability import Metrics
from scheduler.protocol.models import Claim, Heartbeat

pytestmark = pytest.mark.integration


class Pool:
    """Workers waiting on one scheduler, which signals jobs like the API does."""

    def __init__(self, db, url):
        self.redis = Redis.from_url(url)
        self.redis.flushall()
        self.db, self.jobs = db, Jobs(db, Settings())
        self.wakeup = Wakeup(url, Metrics())
        self.scheduler = Scheduler(db, Settings(), wakeup=self.wakeup)

    async def wait(self, scheduler=None, worker=None, leaves=False, wait_ms=3000):
        checks = []

        async def disconnected():
            # Still there when the claim arrives; gone by the time it is woken.
            checks.append(1)
            return leaves and len(checks) > 1

        scheduler = scheduler or self.scheduler
        worker = worker or await asyncio.to_thread(register, scheduler)
        claim = Claim(workerId=worker, claimRequestId=uuid4(), waitMs=wait_ms)
        return await scheduler.claim_or_wait(claim, disconnected)

    def submit(self, count):
        job(self.jobs, count=count)
        self.wakeup.signal("PRIME_COUNT", count)

    def run(self, scenario):
        async def closing():
            try:
                return await scenario()
            finally:
                await self.wakeup.close()

        return asyncio.run(closing())


@pytest.fixture
def pool(db, redis_url):
    return Pool(db, redis_url)


async def soon(waiting):
    started = time.monotonic()
    assignment = await waiting
    assert assignment is not None
    assert time.monotonic() - started < 1


def test_woken_worker_leaves_the_hints_of_others(pool):
    # The late worker has already found nothing to do, but is not waiting on Redis yet.
    late, proceed = Scheduler(pool.db, Settings(), wakeup=pool.wakeup), threading.Event()
    operations = late._operations

    def slow(worker):
        proceed.wait(5)
        return operations(worker)

    late._operations = slow

    async def scenario():
        waiting = [asyncio.create_task(pool.wait()), asyncio.create_task(pool.wait(late))]
        await asyncio.sleep(0.5)
        await asyncio.to_thread(pool.submit, 2)
        await soon(waiting[0])
        proceed.set()
        await soon(waiting[1])

    pool.run(scenario)


def test_hint_of_a_disconnected_worker_reaches_another(pool):
    async def scenario():
        gone = asyncio.create_task(pool.wait(leaves=True))
        await asyncio.sleep(0.3)
        alive = asyncio.create_task(pool.wait())
        await asyncio.sleep(0.3)
        await asyncio.to_thread(pool.submit, 1)
        await soon(alive)
        assert await gone is None

    pool.run(scenario)


def test_hint_of_a_worker_that_may_not_claim_reaches_another(pool):
    draining = register(pool.scheduler)

    async def scenario():
        refused = asyncio.create_task(pool.wait(worker=draining))
        await asyncio.sleep(0.3)
        alive = asyncio.create_task(pool.wait())
        await asyncio.sleep(0.3)
        shutdown = Heartbeat(activeAttemptIds=[], draining=True)
        await asyncio.to_thread(pool.scheduler.heartbeat, draining, shutdown)
        await asyncio.to_thread(pool.submit, 1)
        await soon(alive)
        with pytest.raises(Conflict, match="shutting down"):
            await refused

    pool.run(scenario)


def test_leftover_hints_are_cleared_instead_of_claimed_one_by_one(pool):
    pool.wakeup.signal("PRIME_COUNT", 100)
    claims, claim = [], pool.scheduler.claim
    pool.scheduler.claim = lambda request: claims.append(1) or claim(request)

    assert pool.run(lambda: pool.wait(wait_ms=500)) is None
    assert len(claims) <= 3
    assert pool.redis.llen(key("PRIME_COUNT")) == 0


def test_job_arriving_while_leftovers_are_cleared_is_not_missed(pool):
    pool.wakeup.signal("PRIME_COUNT", 5)
    clear = pool.wakeup.clear

    async def clear_after_a_job(operations):
        await asyncio.to_thread(pool.submit, 1)
        await clear(operations)

    pool.wakeup.clear = clear_after_a_job
    pool.run(lambda: soon(pool.wait()))


def test_failing_to_clear_leftovers_is_harmless(pool):
    async def full(*keys):
        raise MaxConnectionsError("Too many connections")

    pool.wakeup.waiting.delete = full
    pool.wakeup.signal("PRIME_COUNT", 1)
    assert pool.run(lambda: pool.wait(wait_ms=500)) is None
    assert pool.wakeup._available()
