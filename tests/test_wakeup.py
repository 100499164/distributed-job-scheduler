import asyncio
import socket
import subprocess
import sys
import time
from types import SimpleNamespace
from urllib.error import URLError

import pytest
from redis import Redis
from test_capabilities import job
from testcontainers.community.redis import RedisContainer

from scheduler.config import Settings
from scheduler.control_plane import wakeup as wakeup_module
from scheduler.control_plane.jobs import Jobs
from scheduler.control_plane.recovery import Recovery
from scheduler.control_plane.scheduling import Scheduler
from scheduler.control_plane.wakeup import MAX_TOKENS, Wakeup, key
from scheduler.observability import Metrics
from scheduler.worker.runtime import Client, RemoteError, Slot, Worker


@pytest.mark.integration
def test_repeated_signals_top_up_instead_of_accumulating(redis_url):
    redis = Redis.from_url(redis_url)
    redis.flushall()
    wakeup = Wakeup(redis_url, Metrics())

    for _ in range(3):
        wakeup.signal("RANGE_SUM", 5)
    assert redis.llen(key("RANGE_SUM")) == 5
    assert redis.ttl(key("RANGE_SUM")) > 0

    wakeup.signal("RANGE_SUM", 2)
    assert redis.llen(key("RANGE_SUM")) == 5

    wakeup.signal("RANGE_SUM", 10_000)
    assert redis.llen(key("RANGE_SUM")) == MAX_TOKENS


@pytest.mark.integration
def test_sweep_signals_every_operation_with_ready_work(db, redis_url):
    redis = Redis.from_url(redis_url)
    redis.flushall()
    jobs = Jobs(db, Settings())
    job(jobs, "MONTE_CARLO_PI", MAX_TOKENS + 50)
    job(jobs, "RANGE_SUM", 3)
    delayed = job(jobs, "PRIME_COUNT", 2)
    db.run(
        lambda c: c.execute(
            "UPDATE tasks SET available_at = clock_timestamp() + interval '1 hour' WHERE job_id = %s",
            (delayed["id"],),
        )
    )

    metrics = Metrics()
    Recovery(Scheduler(db, Settings(), metrics, wakeup=Wakeup(redis_url, metrics))).sweep()

    assert redis.llen(key("MONTE_CARLO_PI")) == MAX_TOKENS
    assert redis.llen(key("RANGE_SUM")) == 3
    assert redis.llen(key("PRIME_COUNT")) == 0


async def wait_together(wakeup, waiters, seconds):
    """Return how long each of the simultaneous waits took."""

    async def wait():
        started = time.monotonic()
        assert not await wakeup.wait(["RANGE_SUM"], seconds)
        return time.monotonic() - started

    try:
        return await asyncio.gather(*(wait() for _ in range(waiters)))
    finally:
        await wakeup.close()


@pytest.mark.integration
def test_large_idle_pool_keeps_waiting(redis_url):
    Redis.from_url(redis_url).flushall()
    metrics = Metrics()

    # More than the 100 connections that redis-py allows by default.
    durations = asyncio.run(wait_together(Wakeup(redis_url, metrics), 150, 1))

    assert min(durations) >= 0.9
    assert metrics.registry.get_sample_value("scheduler_wakeup_errors_total") == 0


@pytest.mark.integration
def test_waiter_limit_only_affects_the_excess_waiters(redis_url, monkeypatch):
    redis = Redis.from_url(redis_url)
    redis.flushall()
    monkeypatch.setattr(wakeup_module, "MAX_WAITERS", 2)
    metrics = Metrics()
    wakeup = Wakeup(redis_url, metrics)

    durations = sorted(asyncio.run(wait_together(wakeup, 3, 1)))

    assert durations[0] < 0.5
    assert min(durations[1:]) >= 0.9
    # A full pool is not an outage, so signals must keep flowing.
    assert metrics.registry.get_sample_value("scheduler_wakeup_errors_total") == 0
    wakeup.signal("RANGE_SUM", 1)
    assert redis.llen(key("RANGE_SUM")) == 1


def errors(metrics):
    return metrics.registry.get_sample_value("scheduler_wakeup_errors_total")


def test_redis_that_accepts_but_never_answers_does_not_hold_claims():
    metrics = Metrics()
    with socket.create_server(("127.0.0.1", 0)) as silent:
        wakeup = Wakeup(f"redis://127.0.0.1:{silent.getsockname()[1]}/0", metrics)
        durations = asyncio.run(wait_together(wakeup, 20, 5))

    assert max(durations) < 1.2
    # One outage, however many claims were waiting.
    assert errors(metrics) == 1


@pytest.mark.integration
def test_redis_freezing_during_a_wait_releases_the_claims():
    metrics = Metrics()
    with RedisContainer("redis:8.4.0-alpine") as redis:
        container = redis.get_wrapped_container()
        url = f"redis://{redis.get_container_host_ip()}:{redis.get_exposed_port(6379)}/0"

        async def freeze():
            await asyncio.sleep(1)
            await asyncio.to_thread(container.pause)
            return time.monotonic()

        async def scenario():
            started = time.monotonic()
            durations, frozen = await asyncio.gather(wait_together(Wakeup(url, metrics), 20, 5), freeze())
            return min(durations), started + max(durations) - frozen

        try:
            shortest, released_after = asyncio.run(scenario())
        finally:
            container.unpause()

    assert shortest >= 1
    assert released_after < 1.2
    assert errors(metrics) == 1


@pytest.mark.integration
def test_signal_late_in_a_wait_still_wakes_at_once(redis_url):
    Redis.from_url(redis_url).flushall()
    wakeup = Wakeup(redis_url, Metrics())

    async def scenario():
        waiting = asyncio.create_task(wakeup.wait(["RANGE_SUM"], 5))
        await asyncio.sleep(1.7)
        started = time.monotonic()
        await asyncio.to_thread(wakeup.signal, "RANGE_SUM", 1)
        assert await waiting
        await wakeup.close()
        return time.monotonic() - started

    assert asyncio.run(scenario()) < 0.2


@pytest.mark.parametrize("limit, waiters", [(1024, 384), (8192, 2000), (100, 1), (-1, 2000)])
def test_waiters_leave_file_descriptors_for_other_requests(monkeypatch, limit, waiters):
    # -1 is RLIM_INFINITY.
    fake = SimpleNamespace(RLIMIT_NOFILE=7, RLIM_INFINITY=-1, getrlimit=lambda kind: (limit, -1))
    monkeypatch.setitem(sys.modules, "resource", fake)
    assert wakeup_module.max_waiters() == waiters


def test_app_starts_where_descriptor_limits_do_not_exist():
    code = """
import sys
sys.modules["resource"] = None  # Importing it fails, as on Windows.
import scheduler.control_plane.app
from scheduler.control_plane.wakeup import max_waiters
print(max_waiters())
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)
    assert (result.returncode, result.stdout.strip()) == (0, "384"), result.stderr


def test_unreachable_redis_is_not_retried_on_every_signal():
    metrics = Metrics()
    wakeup = Wakeup("redis://127.0.0.1:1/0", metrics)

    started = time.monotonic()
    for _ in range(50):
        wakeup.signal("RANGE_SUM", 1)

    assert time.monotonic() - started < 0.5
    assert metrics.registry.get_sample_value("scheduler_wakeup_errors_total") == 1


class Scripted(Client):
    def __init__(self, outcomes):
        super().__init__(" http://a/ ,http://b")
        self.outcomes, self.sent = outcomes, []

    def _send(self, url, body):
        self.sent.append(url)
        outcome = self.outcomes[url[7]]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_client_fails_over_and_stays_on_the_working_scheduler():
    client = Scripted({"a": URLError("down"), "b": {"ok": True}})
    assert client.post("/x", {}) == {"ok": True}
    assert client.post("/x", {}) == {"ok": True}
    assert client.sent == ["http://a/x", "http://b/x", "http://b/x"]


def test_client_reports_failure_when_every_scheduler_is_down():
    client = Scripted({"a": URLError("down"), "b": TimeoutError()})
    with pytest.raises(OSError):
        client.post("/x", {})
    assert client.sent == ["http://a/x", "http://b/x"]


@pytest.mark.parametrize("status,following", [(503, "http://b"), (409, "http://a")])
def test_only_an_unavailable_scheduler_is_abandoned(status, following):
    client = Scripted({"a": RemoteError(status, {}), "b": {}})
    with pytest.raises(RemoteError):
        client.post("/x", {})
    assert client.base_url == following


def test_worker_only_waits_when_it_has_nothing_else_to_do():
    worker = Worker("unused", drain_timeout=4)
    try:
        assert worker._wait_ms() == 0
        worker.settings = {"claimWaitMs": 5000}
        # Bounded so that a claim in flight cannot consume the whole drain window.
        assert worker._wait_ms() == 2000
        worker.slots["busy"] = Slot({"attemptId": "busy"})
        assert worker._wait_ms() == 0
        worker.slots.clear()
        worker.request_drain()
        assert worker._wait_ms() == 0
    finally:
        worker.executor.shutdown()
