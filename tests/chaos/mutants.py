"""Schedulers broken on purpose. If the chaos test cannot tell them apart, its silence means nothing."""

from scheduler.control_plane import domain
from scheduler.control_plane.app import create_app
from scheduler.control_plane.recovery import Recovery
from scheduler.control_plane.scheduling import Scheduler


def accept_expired_results():
    """Accept the result of an attempt that expired, although its task may be running elsewhere."""
    domain.EDGES["attempt"].add(("EXPIRED", "SUCCEEDED"))
    domain.EDGES["task"] |= {("RETRY_WAIT", "COMPLETED"), ("ASSIGNED", "COMPLETED")}
    valid = Scheduler._valid

    def lenient(self, worker, task, attempt, now, allowed):
        if attempt["status"] != "EXPIRED" or allowed != {"RUNNING"}:
            valid(self, worker, task, attempt, now, allowed)

    Scheduler._valid = lenient
    return create_app()


def ignore_cancellation():
    """Record results that arrive after the cancellation, keeping the job CANCELLED.

    Returning the job to RUNNING would be simpler, but the constraint jobs_cleanup rejects it.
    """
    lock_job, finish_task = Scheduler._job, Scheduler._finish_task
    complete = Scheduler.complete

    def completing(self, attempt_id, request):
        # Only complete() sees the job as active; claims and recovery must keep working.
        blind = Scheduler(self.db, self.settings, self.metrics, self.hook, self.wakeup)
        blind._job = lambda c, job_id: {
            **(job := lock_job(self, c, job_id)),
            "status": "RUNNING",
            "real": job,
        }

        def finish(c, task, job, now, new_state, error=None, jitter=1):
            if job["real"]["status"] != "CANCELLED":
                return finish_task(self, c, task, job, now, new_state, error, jitter)
            c.execute("UPDATE tasks SET status=%s, finished_at=%s WHERE id=%s", (new_state, now, task["id"]))
            c.execute("UPDATE jobs SET completed_tasks=completed_tasks+1 WHERE id=%s", (job["id"],))

        blind._finish_task = finish
        return complete(blind, attempt_id, request)

    Scheduler.complete = completing
    return create_app()


def count_results_twice():
    """Count a completion again when it is replayed because its response was lost."""
    complete = Scheduler.complete

    def completing(self, attempt_id, request):
        def finished(c):
            query = "SELECT completion_hash FROM task_attempts WHERE id=%s"
            row = c.execute(query, (attempt_id,)).fetchone()
            return row is not None and row["completion_hash"] is not None

        replayed = self.db.run(finished)
        result = complete(self, attempt_id, request)
        if replayed:
            query = """
                UPDATE jobs SET completed_tasks=completed_tasks+1
                WHERE status='RUNNING' AND completed_tasks+failed_tasks+1 < task_count
                    AND id=(SELECT t.job_id FROM tasks t JOIN task_attempts a ON a.task_id=t.id WHERE a.id=%s)
            """
            self.db.run(lambda c: c.execute(query, (attempt_id,)))
        return result

    Scheduler.complete = completing
    return create_app()


def forget_lost_workers():
    """Never recover the attempts of workers that died."""
    Recovery.expire = lambda self, attempt_id: None
    return create_app()


MUTANTS = [accept_expired_results, ignore_cancellation, count_results_twice, forget_lost_workers]
