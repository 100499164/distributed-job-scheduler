"""Cancelling must have exactly one winner against completion, and must never leave work behind."""

import random
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import make_conninfo
from test_capabilities import claim, finish, job, register

from scheduler.config import Settings
from scheduler.control_plane.app import create_app
from scheduler.control_plane.domain import Conflict
from scheduler.control_plane.jobs import Jobs
from scheduler.control_plane.recovery import Recovery
from scheduler.control_plane.scheduling import Scheduler
from scheduler.persistence import database
from scheduler.protocol.models import Completion, Heartbeat
from scheduler.worker.workload import execute

pytestmark = pytest.mark.integration


@pytest.fixture
def services(db):
    return Jobs(db, Settings()), Scheduler(db, Settings())


def outcome(operation):
    """Run an operation and return the code of its conflict, or None if it was accepted."""
    try:
        operation()
    except Conflict as exc:
        return exc.code
    return None


def complete(scheduler, worker, assignment):
    result = execute(assignment["payload"])
    scheduler.complete(
        assignment["attemptId"], Completion(workerId=worker, outcome="SUCCEEDED", result=result)
    )


def task_states(jobs, job_id):
    return [task["status"] for task in jobs.list_tasks(job_id, 200)["items"]]


def occupied(jobs, worker):
    return jobs.worker(worker)["occupiedSlots"]


def test_cancelling_a_queued_job_is_idempotent_and_sweeps_its_tasks(db, services, monkeypatch):
    monkeypatch.setattr("scheduler.control_plane.recovery.CLEANUP_BATCH", 3)
    jobs, scheduler = services
    created = job(jobs, count=10)

    first, cancelled = jobs.cancel(created["id"])
    assert cancelled
    assert (first["status"], first["startedAt"], first["result"]) == ("CANCELLED", None, None)
    assert jobs.cancel(created["id"]) == (first, False)

    # Nothing can be claimed even before the sweep reaches the tasks.
    assert claim(scheduler, register(scheduler)) is None

    Recovery(scheduler).sweep()
    assert task_states(jobs, created["id"]) == ["CANCELLED"] * 10
    pending = "SELECT count(*) AS n FROM jobs WHERE cleanup_pending"
    assert db.run(lambda c: c.execute(pending).fetchone())["n"] == 0


def test_finished_and_unknown_jobs_cannot_be_cancelled(services):
    jobs, scheduler = services
    created = job(jobs, count=1)
    worker = register(scheduler)
    finish(scheduler, worker, claim(scheduler, worker))

    assert outcome(lambda: jobs.cancel(created["id"])) == "JOB_FINISHED"
    assert outcome(lambda: jobs.cancel(uuid4())) == "NOT_FOUND"
    assert jobs.job(created["id"])["status"] == "COMPLETED"


@pytest.mark.parametrize("step", ["start", "heartbeat", "complete"])
def test_worker_is_told_and_its_slot_is_freed(services, step):
    jobs, scheduler = services
    created = job(jobs, count=1)
    worker = register(scheduler)
    assignment = claim(scheduler, worker)
    attempt = assignment["attemptId"]
    if step != "start":
        scheduler.start(attempt, worker)

    jobs.cancel(created["id"])
    assert occupied(jobs, worker) == 1

    if step == "start":
        assert outcome(lambda: scheduler.start(attempt, worker)) == "JOB_CANCELLED"
    elif step == "heartbeat":
        response = scheduler.heartbeat(worker, Heartbeat(activeAttemptIds=[attempt]))
        assert response == {"renewed": [], "rejected": [{"attemptId": attempt, "reason": "JOB_CANCELLED"}]}
    else:
        assert outcome(lambda: complete(scheduler, worker, assignment)) == "JOB_CANCELLED"

    # The rejection is an error for the worker, but its effect on the state is committed.
    assert occupied(jobs, worker) == 0
    assert task_states(jobs, created["id"]) == ["CANCELLED"]
    # A worker that lost the first response gets the same answer.
    assert outcome(lambda: complete(scheduler, worker, assignment)) == "JOB_CANCELLED"


def test_lost_worker_does_not_cause_a_retry(db, services):
    jobs, scheduler = services
    created = job(jobs, count=1)
    worker = register(scheduler)
    scheduler.start(claim(scheduler, worker)["attemptId"], worker)
    jobs.cancel(created["id"])

    age = "UPDATE workers SET registered_at=registered_at-interval '1 hour', last_heartbeat_at=last_heartbeat_at-interval '1 hour'"
    db.run(lambda c: c.execute(age))
    recovery = Recovery(scheduler)
    recovery.sweep()
    assert task_states(jobs, created["id"]) == ["CANCELLED"]


def test_completion_first_wins(services):
    jobs, scheduler = services
    created = job(jobs, count=1)
    worker = register(scheduler)
    assignment = claim(scheduler, worker)
    scheduler.start(assignment["attemptId"], worker)

    with ThreadPoolExecutor() as pool:
        waiting = []

        def cancel_meanwhile(name, connection):
            if name == "completion_before_commit":
                waiting.append(pool.submit(outcome, lambda: jobs.cancel(created["id"])))
                time.sleep(0.2)
                assert not waiting[0].done()

        scheduler.hook = cancel_meanwhile
        complete(scheduler, worker, assignment)
        assert waiting[0].result() == "JOB_FINISHED"

    assert jobs.job(created["id"])["status"] == "COMPLETED"


def test_cancellation_first_wins(services):
    jobs, scheduler = services
    created = job(jobs, count=1)
    worker = register(scheduler)
    assignment = claim(scheduler, worker)
    scheduler.start(assignment["attemptId"], worker)

    with ThreadPoolExecutor() as pool:
        waiting = []

        def complete_meanwhile(name, connection):
            waiting.append(pool.submit(outcome, lambda: complete(scheduler, worker, assignment)))
            time.sleep(0.2)
            assert not waiting[0].done()

        jobs.hook = complete_meanwhile
        jobs.cancel(created["id"])
        assert waiting[0].result() == "JOB_CANCELLED"

    state = jobs.job(created["id"])
    assert (state["status"], state["completedTasks"], state["result"]) == ("CANCELLED", 0, None)


def test_claim_moves_on_when_its_job_is_cancelled_after_selection(services):
    jobs, scheduler = services
    doomed, other = job(jobs, count=3), job(jobs, count=1)
    worker = register(scheduler)

    with ThreadPoolExecutor() as pool:
        waiting = []

        def claim_meanwhile(name, connection):
            # The job still looks active to this claim, which then blocks on its row.
            waiting.append(pool.submit(claim, scheduler, worker))
            time.sleep(0.2)
            assert not waiting[0].done()

        jobs.hook = claim_meanwhile
        jobs.cancel(doomed["id"])
        assert waiting[0].result()["jobId"] == other["id"]


def test_simultaneous_cancel_and_completion_have_one_winner(services):
    jobs, scheduler = services
    worker = register(scheduler)

    with ThreadPoolExecutor(max_workers=2) as pool:
        for _ in range(40):
            created = job(jobs, "RANGE_SUM", 1)
            assignment = claim(scheduler, worker)
            scheduler.start(assignment["attemptId"], worker)
            barrier = Barrier(2)

            def race(operation):
                barrier.wait()
                time.sleep(random.uniform(0, 0.004))
                return outcome(operation)

            cancelling = pool.submit(race, lambda: jobs.cancel(created["id"]))
            completing = pool.submit(race, lambda: complete(scheduler, worker, assignment))
            result = cancelling.result(), completing.result(), jobs.job(created["id"])["status"]
            assert result in {(None, "JOB_CANCELLED", "CANCELLED"), ("JOB_FINISHED", None, "COMPLETED")}


def test_concurrent_traffic_and_cancellations_do_not_deadlock(db, services):
    jobs, scheduler = services
    created = [job(jobs, "RANGE_SUM", 12) for _ in range(12)]
    count = "SELECT deadlocks AS n FROM pg_stat_database WHERE datname=current_database()"
    before = db.run(lambda c: c.execute(count).fetchone())["n"]
    stop, first_cancelled = Event(), Event()
    allowed = {None, "JOB_CANCELLED", "STALE_ATTEMPT"}

    def work():
        worker = register(scheduler)
        # Otherwise fast workers could finish every job before any is cancelled.
        assert first_cancelled.wait(10)
        while assignment := claim(scheduler, worker):
            attempt = assignment["attemptId"]
            assert outcome(lambda: scheduler.start(attempt, worker)) in allowed
            scheduler.heartbeat(worker, Heartbeat(activeAttemptIds=[attempt]))
            assert outcome(lambda: complete(scheduler, worker, assignment)) in allowed

    def sweep():
        while not stop.is_set():
            Recovery(scheduler).sweep()

    def cancel():
        jobs.cancel(created[0]["id"])
        first_cancelled.set()
        for item in created[2::2]:
            time.sleep(0.01)
            assert outcome(lambda: jobs.cancel(item["id"])) in {None, "JOB_FINISHED"}

    # Two sweeps, six workers and the client. The default size depends on the CPUs: with four, the client
    # would not start until a worker had finished.
    with ThreadPoolExecutor(max_workers=9) as pool:
        sweeping = [pool.submit(sweep) for _ in range(2)]
        try:
            for future in [pool.submit(work) for _ in range(6)] + [pool.submit(cancel)]:
                future.result(timeout=30)
        finally:
            stop.set()
        for future in sweeping:
            future.result()

    Recovery(scheduler).sweep()
    time.sleep(0.2)
    assert db.run(lambda c: c.execute(count).fetchone())["n"] == before
    states = [jobs.job(item["id"])["status"] for item in created]
    assert set(states[1::2]) == {"COMPLETED"}
    assert states[0] == "CANCELLED"
    assert set(states[2::2]) <= {"CANCELLED", "COMPLETED"}


def test_http_endpoint(db, dsn):
    with TestClient(create_app("api", dsn)) as client:
        deadline = time.monotonic() + 5
        while client.get("/health/ready").status_code != 200:
            assert time.monotonic() < deadline
            time.sleep(0.02)

        payload = {"operation": "RANGE_SUM", "fromInclusive": 0, "toExclusive": 10}
        body = {"name": "cancel", "taskCount": 2, "payload": payload}
        created = client.post("/v1/jobs", json=body, headers={"Idempotency-Key": "cancel"}).json()
        path = f"/v1/jobs/{created['id']}/cancel"

        for _ in range(2):
            response = client.post(path)
            assert (response.status_code, response.json()["status"]) == (200, "CANCELLED")
        assert "cleanupPending" not in response.json()

        listed = client.get("/v1/jobs?status=CANCELLED").json()["items"]
        assert [item["id"] for item in listed] == [created["id"]]
        # Repeating the submission returns the cancelled job instead of silently starting another.
        replay = client.post("/v1/jobs", json=body, headers={"Idempotency-Key": "cancel"}).json()
        assert (replay["id"], replay["status"]) == (created["id"], "CANCELLED")
        assert client.post(f"/v1/jobs/{uuid4()}/cancel").status_code == 404
        assert "scheduler_jobs_cancelled_total 1.0" in client.get("/metrics").text


def test_upgrade_from_005_keeps_running_work(dsn, tmp_path, monkeypatch):
    schema = "migration_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    isolated = make_conninfo(dsn, options=f"-c search_path={schema}")

    current = database.MIGRATIONS
    for path in sorted(current.glob("*.sql"))[:5]:
        shutil.copy(path, tmp_path)
    monkeypatch.setattr(database, "MIGRATIONS", tmp_path)
    database.migrate(isolated)
    db = database.Database(isolated)

    try:
        jobs, scheduler = Jobs(db, Settings()), Scheduler(db, Settings())
        created = job(jobs, count=3)
        worker = register(scheduler)
        finish(scheduler, worker, claim(scheduler, worker))
        active = claim(scheduler, worker)
        before = jobs.job(created["id"]), jobs.list_tasks(created["id"], 10)

        monkeypatch.setattr(database, "MIGRATIONS", current)
        database.migrate(isolated)
        assert db.ready()
        assert (jobs.job(created["id"]), jobs.list_tasks(created["id"], 10)) == before

        jobs.cancel(created["id"])
        assert outcome(lambda: scheduler.start(active["attemptId"], worker)) == "JOB_CANCELLED"
        Recovery(scheduler).sweep()
        assert task_states(jobs, created["id"]) == ["COMPLETED", "CANCELLED", "CANCELLED"]
    finally:
        db.close()
        with psycopg.connect(dsn, autocommit=True) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
