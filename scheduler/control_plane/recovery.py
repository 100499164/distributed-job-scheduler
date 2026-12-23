import random
import time
from threading import Event
from uuid import UUID

from psycopg import Connection

from scheduler.control_plane.domain import retry_state, session_valid, transition
from scheduler.control_plane.scheduling import Scheduler, db_now
from scheduler.control_plane.wakeup import MAX_TOKENS
from scheduler.observability import event
from scheduler.persistence.database import Row
from scheduler.protocol.models import KNOWN_OPERATIONS

CLEANUP_BATCH = 1000


class Recovery:
    def __init__(self, scheduler: Scheduler, stop: Event | None = None) -> None:
        self.scheduler = scheduler
        self.stop = stop
        self.db = scheduler.db
        self.settings = scheduler.settings

    def offline(self, worker_id: UUID) -> bool:
        def transaction(c: Connection[Row]) -> bool:
            worker = self.scheduler._worker(c, worker_id)

            now = db_now(c)

            if worker["status"] == "ONLINE" and not session_valid(
                worker, now, self.settings.worker_timeout_ms
            ):
                transition("worker", "ONLINE", "OFFLINE")

                c.execute(
                    """
                    UPDATE workers
                    SET status='OFFLINE', offline_at=%s
                    WHERE id=%s
                    """,
                    (now, worker_id),
                )

                return True

            return False

        changed = self.db.run(transaction)

        if changed:
            event(
                "worker_lost",
                worker_id=worker_id,
                previous_state="ONLINE",
                new_state="OFFLINE",
                reason="WORKER_LOST",
            )

        return changed

    def expire(self, attempt_id: UUID) -> Row | None:
        jitter = random.uniform(0.8, 1.2)

        def transaction(c: Connection[Row]) -> Row | None:
            worker, task, attempt = self.scheduler._attempt(c, attempt_id)

            if attempt["status"] not in ("ASSIGNED", "RUNNING"):
                return None

            job = self.scheduler._job(c, task["job_id"])

            now = db_now(c)

            if not session_valid(worker, now, self.settings.worker_timeout_ms):
                reason = "WORKER_LOST"

            elif attempt["execution_deadline_at"] is not None and now >= attempt["execution_deadline_at"]:
                reason = "EXECUTION_TIMEOUT"

            elif now >= attempt["lease_expires_at"]:
                reason = "ASSIGNMENT_TIMEOUT" if attempt["status"] == "ASSIGNED" else "LEASE_EXPIRED"

            else:
                # The candidate may have been renewed while waiting for locks.
                return None

            if task["status"] != attempt["status"]:
                raise RuntimeError("Active task/attempt invariant violation")

            if job["status"] == "CANCELLED":
                state = "CANCELLED"

                self.scheduler._close_cancelled(c, task, attempt, now)

            else:
                state = retry_state(task["attempt_count"], task["max_retries"], reason)

                transition("attempt", attempt["status"], "EXPIRED")

                c.execute(
                    """
                    UPDATE task_attempts
                    SET status='EXPIRED',
                        finished_at=%s,
                        error_code=%s
                    WHERE id=%s
                    """,
                    (now, reason, attempt_id),
                )

                self.scheduler._finish_task(c, task, job, now, state, reason, jitter)

            self.scheduler.hook("recovery_before_commit", c)

            return {
                "worker_id": worker["id"],
                "task_id": task["id"],
                "job_id": task["job_id"],
                "attempt_id": attempt_id,
                "operation": task["payload"]["operation"],
                "reason": reason,
                "previous_state": task["status"],
                "new_state": state,
            }

        result = self.db.run(transaction)

        if result:
            self.scheduler.metrics.expirations.labels(result["reason"]).inc()

            if result["new_state"] == "RETRY_WAIT":
                self.scheduler.metrics.retries.inc()

            event("attempt_expired", **result)

        return result

    def _clean_cancelled(self) -> None:
        """Close the waiting tasks of cancelled jobs. Active ones are closed through their attempt."""
        while not (self.stop and self.stop.is_set()):
            closed = self.db.run(
                lambda c: c.execute(
                    """
                    UPDATE tasks
                    SET status='CANCELLED', finished_at=clock_timestamp()
                    WHERE id IN (
                        SELECT t.id
                        FROM tasks t
                        JOIN jobs j ON j.id = t.job_id
                        WHERE j.cleanup_pending AND t.status IN ('QUEUED', 'RETRY_WAIT')
                        LIMIT %s
                        FOR UPDATE OF t SKIP LOCKED
                    )
                    """,
                    (CLEANUP_BATCH,),
                ).rowcount
            )

            if closed < CLEANUP_BATCH:
                break

        # No task of a cancelled job can be opened again, so once none is left the job is settled.
        self.db.run(
            lambda c: c.execute(
                """
                UPDATE jobs j
                SET cleanup_pending=false
                WHERE cleanup_pending AND NOT EXISTS (
                    SELECT 1
                    FROM tasks t
                    WHERE t.job_id = j.id
                        AND t.status IN ('QUEUED', 'RETRY_WAIT', 'ASSIGNED', 'RUNNING')
                )
                """
            )
        )

    def _signal_ready(self) -> None:
        """Signal retries whose backoff has elapsed and repair hints lost by Redis or a crash."""
        if self.scheduler.wakeup is None:
            return

        # Counted per operation so that a backlog nobody can run does not hide ready work of another.
        rows = self.db.run(
            lambda c: c.execute(
                """
                SELECT operation, ready.n
                FROM unnest(%(operations)s::text[]) AS operation
                CROSS JOIN LATERAL (
                    SELECT count(*) AS n
                    FROM (
                        SELECT 1
                        FROM jobs j
                        CROSS JOIN LATERAL (
                            SELECT 1
                            FROM tasks
                            WHERE job_id = j.id
                                AND status IN ('QUEUED', 'RETRY_WAIT')
                                AND available_at <= statement_timestamp()
                            LIMIT %(limit)s
                        ) task
                        WHERE j.status IN ('QUEUED', 'RUNNING') AND j.operation = operation.operation
                        LIMIT %(limit)s
                    ) bounded
                ) ready
                WHERE ready.n > 0
                """,
                {"operations": list(KNOWN_OPERATIONS), "limit": MAX_TOKENS},
            ).fetchall()
        )

        for row in rows:
            self.scheduler.wakeup.signal(row["operation"], row["n"])

    def sweep(self) -> None:
        started = time.monotonic()

        try:
            workers = self.db.run(
                lambda c: c.execute(
                    """
                    SELECT id
                    FROM workers
                    WHERE status='ONLINE'
                        AND last_heartbeat_at <=
                            clock_timestamp() - (%s * interval '1 millisecond')
                    ORDER BY last_heartbeat_at, id
                    LIMIT 200
                    """,
                    (self.settings.worker_timeout_ms,),
                ).fetchall()
            )

            for worker in workers:
                if self.stop and self.stop.is_set():
                    return

                self.offline(worker["id"])

            # These are only candidate IDs. expire() revalidates everything
            # after taking the required locks.
            attempts = self.db.run(
                lambda c: c.execute(
                    """
                    SELECT a.id
                    FROM task_attempts a
                    JOIN workers w
                        ON w.id = a.worker_id
                    WHERE a.status IN ('ASSIGNED', 'RUNNING')
                        AND (
                            w.status = 'OFFLINE'
                            OR w.last_heartbeat_at <=
                                clock_timestamp() - (%s * interval '1 millisecond')
                            OR a.lease_expires_at <= clock_timestamp()
                            OR a.execution_deadline_at <= clock_timestamp()
                        )
                    ORDER BY a.lease_expires_at, a.id
                    LIMIT 200
                    """,
                    (self.settings.worker_timeout_ms,),
                ).fetchall()
            )

            for attempt in attempts:
                if self.stop and self.stop.is_set():
                    return

                self.expire(attempt["id"])

            self._clean_cancelled()

            # Detect active tasks that somehow lost their active attempt.
            corrupt = self.db.run(
                lambda c: c.execute(
                    """
                    SELECT t.id
                    FROM tasks t
                    WHERE t.status IN ('ASSIGNED', 'RUNNING')
                        AND NOT EXISTS (
                            SELECT 1
                            FROM task_attempts a
                            WHERE a.task_id = t.id
                                AND a.status IN ('ASSIGNED', 'RUNNING')
                        )
                    LIMIT 20
                    """
                ).fetchall()
            )

            for row in corrupt:
                event("invariant_violation", task_id=row["id"], reason="ACTIVE_TASK_WITHOUT_ACTIVE_ATTEMPT")

            self._signal_ready()

        finally:
            self.scheduler.metrics.sweep.observe(time.monotonic() - started)
