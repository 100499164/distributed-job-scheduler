"""Redis may only affect latency: losing it, or one scheduler, must never affect results."""

import json
import signal
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.request import urlopen
from uuid import uuid4

import pytest
from cluster import Cluster, eventually, free_port
from redis import Redis
from test_end_to_end import get, sieve_count
from testcontainers.community.redis import RedisContainer

from scheduler.worker.runtime import Client, RemoteError
from tools.client import call

pytestmark = [pytest.mark.integration, pytest.mark.e2e]

FAST = {
    "HEARTBEAT_INTERVAL_MS": "100",
    "WORKER_TIMEOUT_MS": "3000",
    "EXECUTION_LEASE_MS": "3000",
    "RECOVERY_INTERVAL_MS": "100",
}


def start_cluster(dsn, tmp_path, url):
    cluster = Cluster(dsn, tmp_path, {**FAST, "REDIS_URL": url})
    try:
        cluster.start_api()
        cluster.start_scheduler()
    except BaseException:
        cluster.close()
        raise
    return cluster


@pytest.fixture
def redis_cluster(db, dsn, redis_url, tmp_path):
    Redis.from_url(redis_url).flushall()
    cluster = start_cluster(dsn, tmp_path, redis_url)
    yield cluster
    cluster.close()


def create(api, count, end):
    payload = {"operation": "PRIME_COUNT", "fromInclusive": 2, "toExclusive": end}
    return call(api, "/v1/jobs", {"name": "wakeup", "taskCount": count, "payload": payload}, str(uuid4()))


def register(client):
    worker = str(uuid4())
    settings = client.post(
        "/internal/v1/workers/register",
        {"workerId": worker, "hostname": "test", "capacity": 1, "version": "1"},
    )["settings"]
    return worker, settings


def waiting_claim(client, worker, wait_ms=5000):
    started = time.monotonic()
    body = {"workerId": worker, "claimRequestId": str(uuid4()), "waitMs": wait_ms}
    return client.post("/internal/v1/claims", body), time.monotonic() - started


def completed(cluster, job, timeout=40):
    def check():
        state = get(cluster.api_url + "/v1/jobs/" + job["id"])
        assert state["status"] != "FAILED"
        return state["status"] == "COMPLETED" and state

    return eventually(check, timeout)


def online_workers(db, count):
    query = "SELECT count(*) AS n FROM workers WHERE status='ONLINE'"
    eventually(lambda: db.run(lambda c: c.execute(query).fetchone())["n"] == count)


def test_waiting_claim_receives_new_job_and_empty_wait_expires(redis_cluster):
    client = Client(redis_cluster.scheduler_url)
    worker, settings = register(client)
    assert settings["claimWaitMs"] == 5000

    assignment, elapsed = waiting_claim(client, worker, 500)
    assert assignment is None
    assert elapsed >= 0.5

    with ThreadPoolExecutor() as pool:
        waiting = pool.submit(waiting_claim, client, worker)
        time.sleep(0.5)
        job = create(redis_cluster.api_url, count=1, end=100)
        assignment, elapsed = waiting.result()

    assert assignment["jobId"] == job["id"]
    assert elapsed < 2


def test_idle_pool_beyond_the_descriptor_limit_does_not_block_heartbeats(db, dsn, redis_url, tmp_path):
    resource = pytest.importorskip("resource", reason="needs POSIX process limits")

    # These workers send no heartbeats while the pool fills up, so their sessions must outlast that.
    cluster = Cluster(dsn, tmp_path, {**FAST, "WORKER_TIMEOUT_MS": "60000", "REDIS_URL": redis_url})
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    try:
        cluster.start_api()
        resource.setrlimit(resource.RLIMIT_NOFILE, (512, hard))
        try:
            cluster.start_scheduler()  # Inherits the limit.
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))

        client = Client(cluster.scheduler_url)
        workers = [register(client)[0] for _ in range(300)]

        with ThreadPoolExecutor(max_workers=300) as pool:
            waiting = []
            for worker in workers:
                # Two descriptors each, more than the scheduler has. Not in a burst, where the failed
                # Redis connections would free descriptors by themselves.
                waiting.append(pool.submit(waiting_claim, client, worker))
                time.sleep(0.005)
            held = sum(not future.done() for future in waiting)

            for worker in workers[:20]:
                started = time.monotonic()
                client.post(f"/internal/v1/workers/{worker}/heartbeat", {"activeAttemptIds": []})
                # Without free descriptors it gets no answer at all and the client gives up after 3 s.
                assert time.monotonic() - started < 2
            assert all(future.result()[0] is None for future in waiting)
    finally:
        cluster.close()

    assert held >= 100


@pytest.fixture
def patient_cluster(db, dsn, redis_url, tmp_path):
    """No worker expires and no sweep repairs a lost hint during the test."""
    Redis.from_url(redis_url).flushall()
    slow = {"WORKER_TIMEOUT_MS": "60000", "RECOVERY_INTERVAL_MS": "60000"}
    cluster = Cluster(dsn, tmp_path, {**FAST, **slow, "REDIS_URL": redis_url})
    try:
        cluster.start_api()
        cluster.start_scheduler()
        yield cluster
    finally:
        cluster.close()


def send_claim(port, worker, wait_ms):
    """Send a claim without waiting for its answer, and return the open connection."""
    claim = {"workerId": worker, "claimRequestId": str(uuid4()), "waitMs": wait_ms}
    body = json.dumps(claim).encode()
    head = (
        "POST /internal/v1/claims HTTP/1.1\r\nHost: scheduler\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n\r\n"
    )
    connection = socket.create_connection(("127.0.0.1", port))
    connection.sendall(head.encode() + body)
    return connection


def test_scheduler_that_thaws_ignores_abandoned_claims(patient_cluster, db):
    port = free_port()
    patient_cluster.spawn_scheduler(port)
    other = Client(f"http://127.0.0.1:{port}")
    workers = [register(other)[0] for _ in range(20)]

    patient_cluster.scheduler.send_signal(signal.SIGSTOP)
    try:
        for worker in workers:
            send_claim(patient_cluster.scheduler_port, worker, 0).close()
        create(patient_cluster.api_url, count=30, end=1000)
    finally:
        patient_cluster.scheduler.send_signal(signal.SIGCONT)

    # Served after the abandoned ones, and shows that the scheduler works again.
    client = Client(patient_cluster.scheduler_url)
    assignment, _ = waiting_claim(client, register(client)[0], 0)
    time.sleep(1)
    attempts = db.run(lambda c: c.execute("SELECT id FROM task_attempts").fetchall())
    assert [str(attempt["id"]) for attempt in attempts] == [assignment["attemptId"]]


def test_hint_taken_by_a_disconnected_worker_reaches_another(patient_cluster):
    client = Client(patient_cluster.scheduler_url)
    gone, alive = register(client)[0], register(client)[0]
    connection = send_claim(patient_cluster.scheduler_port, gone, 5000)
    time.sleep(0.5)
    connection.close()

    with ThreadPoolExecutor() as pool:
        waiting = pool.submit(waiting_claim, client, alive)
        time.sleep(0.5)
        started = time.monotonic()
        create(patient_cluster.api_url, count=1, end=100)
        assignment, _ = waiting.result()

    assert assignment is not None
    assert time.monotonic() - started < 1


def test_waiting_claim_receives_retry_when_its_backoff_elapses(redis_cluster):
    client = Client(redis_cluster.scheduler_url)
    create(redis_cluster.api_url, count=1, end=100)
    worker, _ = register(client)
    first, _ = waiting_claim(client, worker)

    path = f"/internal/v1/attempts/{first['attemptId']}"
    client.post(path + "/start", {"workerId": worker})
    error = {"code": "TRANSIENT_ERROR", "message": "retry"}
    client.post(path + "/completion", {"workerId": worker, "outcome": "FAILED", "error": error})

    # Nothing else signals this task: its backoff is at least 0.8 s and nominally 1 s.
    second, elapsed = waiting_claim(client, worker, 2900)
    assert second["taskId"] == first["taskId"]
    assert second["attemptNumber"] == 2
    assert 0.5 < elapsed < 2.5


def test_more_waiters_than_server_threads_do_not_block_heartbeats(redis_cluster):
    client = Client(redis_cluster.scheduler_url)
    workers = [register(client)[0] for _ in range(60)]

    with ThreadPoolExecutor(max_workers=60) as pool:
        waiting = [pool.submit(waiting_claim, client, worker, 2500) for worker in workers]
        time.sleep(1)

        started = time.monotonic()
        client.post(f"/internal/v1/workers/{workers[0]}/heartbeat", {"activeAttemptIds": []})
        assert time.monotonic() - started < 0.5
        assert not any(future.done() for future in waiting)

        assert all(future.result()[0] is None for future in waiting)


def test_draining_on_one_scheduler_stops_a_claim_held_by_another(redis_cluster):
    port = free_port()
    redis_cluster.spawn_scheduler(port)
    holding, other = Client(redis_cluster.scheduler_url), Client(f"http://127.0.0.1:{port}")
    worker, _ = register(holding)

    with ThreadPoolExecutor() as pool:
        waiting = pool.submit(waiting_claim, holding, worker)
        time.sleep(0.5)
        other.post(f"/internal/v1/workers/{worker}/heartbeat", {"activeAttemptIds": [], "draining": True})
        job = create(redis_cluster.api_url, count=1, end=100)

        with pytest.raises(RemoteError) as error:
            waiting.result()

    assert error.value.code == "WORKER_DRAINING"
    assert get(redis_cluster.api_url + "/v1/jobs/" + job["id"])["status"] == "QUEUED"


def test_stopping_idle_worker_is_not_given_new_work(redis_cluster, db):
    worker = redis_cluster.worker()
    online_workers(db, 1)
    time.sleep(1)  # Its claim is now held open by the scheduler.

    worker.terminate()
    time.sleep(0.5)
    job = create(redis_cluster.api_url, count=1, end=1000)

    assert worker.wait(timeout=10) == 0
    assert get(redis_cluster.api_url + "/v1/jobs/" + job["id"])["status"] == "QUEUED"

    redis_cluster.worker()
    assert completed(redis_cluster, job)["result"]["totalPrimeCount"] == 168


@pytest.mark.fault
def test_flushing_redis_does_not_lose_work(redis_cluster, redis_url, db):
    for _ in range(2):
        redis_cluster.worker()
    online_workers(db, 2)
    redis = Redis.from_url(redis_url)

    job = create(redis_cluster.api_url, count=12, end=400_000)
    redis.flushall()
    assert completed(redis_cluster, job)["result"]["totalPrimeCount"] == sieve_count(400_000)

    # Both workers are idle now. Publish a job and drop its hint before anyone may have used it.
    late = create(redis_cluster.api_url, count=4, end=1000)
    redis.flushall()
    assert completed(redis_cluster, late)["result"]["totalPrimeCount"] == 168


@pytest.mark.fault
def test_redis_crash_falls_back_to_polling(db, dsn, tmp_path):
    with RedisContainer("redis:8.4.0-alpine") as redis:
        url = f"redis://{redis.get_container_host_ip()}:{redis.get_exposed_port(6379)}/0"
        cluster = start_cluster(dsn, tmp_path, url)
        try:
            cluster.worker()
            online_workers(db, 1)
            job = create(cluster.api_url, count=8, end=800_000)
            eventually(lambda: get(cluster.api_url + "/v1/jobs/" + job["id"])["completedTasks"] >= 1)

            redis.get_wrapped_container().kill()
            assert completed(cluster, job)["result"]["totalPrimeCount"] == sieve_count(800_000)

            # Jobs submitted during the outage run too, and the control plane stays ready.
            late = create(cluster.api_url, count=2, end=1000)
            assert completed(cluster, late)["result"]["totalPrimeCount"] == 168
            Cluster.ready(cluster.api_url)
            Cluster.ready(cluster.scheduler_url)

            with urlopen(cluster.scheduler_url + "/metrics", timeout=5) as response:
                metrics = response.read().decode()
            errors = next(
                line for line in metrics.splitlines() if line.startswith("scheduler_wakeup_errors_total ")
            )
            assert float(errors.split()[1]) > 0
        finally:
            cluster.close()


@pytest.mark.fault
def test_workers_fail_over_when_one_scheduler_dies(redis_cluster, db):
    port = free_port()
    redis_cluster.spawn_scheduler(port)
    urls = f"{redis_cluster.scheduler_url},http://127.0.0.1:{port}"
    for _ in range(2):
        redis_cluster.spawn("worker", ["-m", "scheduler.worker.runtime"], {"SCHEDULER_URL": urls})
    online_workers(db, 2)

    job = create(redis_cluster.api_url, count=12, end=800_000)
    eventually(lambda: get(redis_cluster.api_url + "/v1/jobs/" + job["id"])["completedTasks"] >= 1)
    redis_cluster.scheduler.kill()

    assert completed(redis_cluster, job)["result"]["totalPrimeCount"] == sieve_count(800_000)

    # Sessions and leases live in PostgreSQL, so failing over must not cost any attempt.
    states = db.run(lambda c: c.execute("SELECT DISTINCT status FROM task_attempts").fetchall())
    assert states == [{"status": "SUCCEEDED"}]
