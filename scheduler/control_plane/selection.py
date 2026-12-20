"""Task selection with best-effort fairness between jobs."""

from psycopg import Connection

from scheduler.persistence.database import Row

# Walk jobs from least to most recently served and lock the first free task, in one round trip.
#
# The ordering lives in a materialized CTE so that LIMIT stops the lateral join at the first match.
# With ORDER BY in the outer query the planner could sort after joining, which would lock one task
# per job. Claims can still race and observe the same ordering, so fairness is approximate.
SELECT_TASK = """
WITH ranked AS MATERIALIZED (
    SELECT id
    FROM jobs
    WHERE status IN ('QUEUED', 'RUNNING')
        AND operation = ANY(%s)
    ORDER BY last_assigned_at NULLS FIRST, created_at, id
)
SELECT task.*
FROM ranked
CROSS JOIN LATERAL (
    SELECT *
    FROM tasks
    WHERE job_id = ranked.id
        AND status IN ('QUEUED', 'RETRY_WAIT')
        AND available_at <= statement_timestamp()
    ORDER BY available_at, created_at, id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
) task
LIMIT 1
"""


def select_task(connection: Connection[Row], supported_operations: list[str]) -> Row | None:
    return connection.execute(SELECT_TASK, (supported_operations,)).fetchone()
