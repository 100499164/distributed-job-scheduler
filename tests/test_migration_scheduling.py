"""Migration 004 must backfill what the application previously computed on every read."""

import shutil
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.types.json import Jsonb

from scheduler.config import Settings
from scheduler.control_plane.jobs import Jobs
from scheduler.persistence import database
from scheduler.workloads.catalog import workload

RESULTS = {
    "PRIME_COUNT": [{"primeCount": 4}, {"primeCount": 21}],
    "RANGE_SUM": [{"rangeSum": -7}, {"rangeSum": 2**53 - 1}],
    "MONTE_CARLO_PI": [{"samples": 7, "insideCircle": 5}, {"samples": 6, "insideCircle": 5}],
}


def insert_job(c, worker, operation, results, status):
    job = uuid4()
    done = len(results) if status == "COMPLETED" else 1
    c.execute(
        """
        INSERT INTO jobs(id,name,operation,status,payload,task_count,completed_tasks,idempotency_key,
            request_hash,created_at,started_at,finished_at)
        VALUES (%s,'legacy',%s,%s,'{}',%s,%s,%s,repeat('0',64),now(),now(),
            CASE WHEN %s='COMPLETED' THEN now() END)
        """,
        (job, operation, status, len(results), done, str(job), status),
    )
    for index, result in enumerate(results):
        task = uuid4()
        finished = index < done
        c.execute(
            """
            INSERT INTO tasks(id,job_id,partition_index,status,payload,attempt_count,max_retries,created_at,
                first_started_at,finished_at)
            VALUES (%s,%s,%s,%s,'{}',%s,0,now(),CASE WHEN %s THEN now() END,CASE WHEN %s THEN now() END)
            """,
            (task, job, index, "COMPLETED" if finished else "QUEUED", int(finished), finished, finished),
        )
        if finished:
            c.execute(
                """
                INSERT INTO task_attempts(id,task_id,worker_id,attempt_number,claim_request_id,status,
                    assigned_at,started_at,finished_at,lease_expires_at,execution_deadline_at,result,
                    completion_hash)
                VALUES (%s,%s,%s,1,%s,'SUCCEEDED',now()+%s*interval '1 second',now()+interval '9 seconds',
                    now()+interval '9 seconds',now()+interval '20 seconds',now()+interval '20 seconds',%s,
                    repeat('0',64))
                """,
                (uuid4(), task, worker, uuid4(), index, Jsonb(result)),
            )
    return job


@pytest.mark.integration
def test_upgrade_003_backfills_fair_order_and_results(dsn, tmp_path, monkeypatch):
    schema = "migration_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    isolated = make_conninfo(dsn, options=f"-c search_path={schema}")

    current = database.MIGRATIONS
    for path in sorted(current.glob("*.sql"))[:3]:
        shutil.copy(path, tmp_path)
    monkeypatch.setattr(database, "MIGRATIONS", tmp_path)
    database.migrate(isolated)
    db = database.Database(isolated)

    try:

        def seed(c):
            worker = uuid4()
            c.execute(
                "INSERT INTO workers(id,hostname,version,status,capacity) VALUES (%s,'old','1','ONLINE',1)",
                (worker,),
            )
            completed = {op: insert_job(c, worker, op, rows, "COMPLETED") for op, rows in RESULTS.items()}
            return completed, insert_job(c, worker, "RANGE_SUM", RESULTS["RANGE_SUM"], "RUNNING")

        completed, running = db.run(seed)

        monkeypatch.setattr(database, "MIGRATIONS", current)
        database.migrate(isolated)
        assert db.ready()

        jobs = Jobs(db, Settings())
        for operation, identity in completed.items():
            assert jobs.job(identity)["result"] == workload(operation).reduce(RESULTS[operation])
        assert jobs.job(running)["result"] is None

        mismatched = """
            SELECT j.id FROM jobs j
            WHERE j.last_assigned_at IS DISTINCT FROM (
                SELECT max(a.assigned_at) FROM tasks t JOIN task_attempts a ON a.task_id=t.id
                WHERE t.job_id=j.id
            )
        """
        assert db.run(lambda c: c.execute(mismatched).fetchall()) == []
    finally:
        db.close()
        with psycopg.connect(dsn, autocommit=True) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
