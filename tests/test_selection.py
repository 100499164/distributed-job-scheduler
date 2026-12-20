import psycopg
import pytest
from psycopg.rows import dict_row
from test_capabilities import claim, finish, job, register

from scheduler.config import Settings
from scheduler.control_plane.jobs import Jobs
from scheduler.control_plane.scheduling import Scheduler
from scheduler.control_plane.selection import SELECT_TASK, select_task

pytestmark = pytest.mark.integration

FREE = "SELECT id FROM tasks WHERE status='QUEUED' FOR UPDATE SKIP LOCKED"


@pytest.mark.parametrize("analyzed", [False, True])
def test_selection_locks_exactly_one_task(db, dsn, analyzed):
    """A plan that sorts after the lateral join would lock one task in every job."""
    jobs = Jobs(db, Settings())
    for _ in range(30):
        job(jobs, count=4)

    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as other:
        if analyzed:
            other.execute("ANALYZE jobs, tasks")
        with db.transaction() as c:
            selected = select_task(c, ["RANGE_SUM", "PRIME_COUNT", "MONTE_CARLO_PI"])
            free = {row["id"] for row in other.execute(FREE)}

    assert selected is not None
    assert len(free) == 30 * 4 - 1
    assert selected["id"] not in free


def test_one_statement_reaches_work_behind_locked_jobs(db):
    jobs = Jobs(db, Settings())
    created = [job(jobs, count=2) for _ in range(20)]

    with db.transaction() as blocker, db.transaction() as c:
        blocker.execute(
            "SELECT id FROM tasks WHERE job_id = ANY(%s) FOR UPDATE", ([j["id"] for j in created[:-1]],)
        )
        row = c.execute(SELECT_TASK, (["RANGE_SUM", "PRIME_COUNT", "MONTE_CARLO_PI"],)).fetchone()

    assert row["job_id"] == created[-1]["id"]


def test_result_is_stored_only_when_the_job_completes(db):
    jobs, scheduler = Jobs(db, Settings()), Scheduler(db, Settings())
    created = job(jobs, "RANGE_SUM", 2)
    worker = register(scheduler)

    finish(scheduler, worker, claim(scheduler, worker))
    assert jobs.job(created["id"])["result"] is None

    finish(scheduler, worker, claim(scheduler, worker))
    state = jobs.job(created["id"])
    tasks = jobs.list_tasks(created["id"], 10)["items"]
    assert state["status"] == "COMPLETED"
    assert state["result"] == {"totalSum": sum(task["result"]["rangeSum"] for task in tasks)}
    assert jobs.list_jobs(10)["items"][0]["result"] == state["result"]
