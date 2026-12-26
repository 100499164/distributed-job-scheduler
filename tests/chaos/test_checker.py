"""The checker decides if a chaos run passed, so each of its rules is tested with a violation."""

import pytest

from tests.chaos.checker import check

PLAN = {
    "submissions": [
        {
            "key": "k",
            "body": {
                "taskCount": 2,
                "maxRetries": 1,
                "payload": {"operation": "RANGE_SUM", "fromInclusive": 0, "toExclusive": 10},
            },
        }
    ]
}


def job(status="COMPLETED", completed=2, failed=0, result=None, **changes):
    if status == "COMPLETED" and result is None:
        result = {"totalSum": 45}
    finished = None if status in ("QUEUED", "RUNNING") else "t"
    counts = {"completedTasks": completed, "failedTasks": failed}
    return {"id": "j", "status": status, "result": result, "finishedAt": finished, **counts, **changes}


def event(op, start, end, body, status=200):
    return {"op": op, "job": 0, "start": start, "end": end, "status": status, "body": body}


def submitted(start=0, end=1, job_id="j"):
    created = {"id": job_id, "status": "QUEUED", "completedTasks": 0, "failedTasks": 0}
    return event("submit", start, end, created, 201)


def final(state, tasks=("COMPLETED", "COMPLETED"), attempts=None, slots=0, ready=True):
    return {
        "jobs": {state["id"]: state} if state else {},
        "tasks": {"j": [{"id": n, "partitionIndex": n, "status": s} for n, s in enumerate(tasks)]},
        "attempts": {n: [{"status": s} for s in states] for n, states in (attempts or {}).items()},
        "workers": [{"id": "w", "occupiedSlots": slots}],
        "schedulers_ready": [ready],
    }


CANCELLED = job("CANCELLED", 1)
FAILED = job("FAILED", 1, 1)
FINISHED = {"code": "JOB_FINISHED"}
HALF_CANCELLED = ("COMPLETED", "CANCELLED")
HALF_FAILED = ("COMPLETED", "FAILED")


@pytest.mark.parametrize(
    "history, state",
    [
        ([submitted(), event("read", 2, 3, job("RUNNING", 1)), event("read", 4, 5, job())], final(job())),
        # Overlapping reads may be answered in any order.
        ([submitted(), event("read", 2, 5, job()), event("read", 3, 6, job("RUNNING", 1))], final(job())),
        ([submitted(), event("cancel", 2, 3, CANCELLED)], final(CANCELLED, HALF_CANCELLED)),
        # The answer never arrived, so the cancellation may or may not have happened.
        ([submitted(), event("cancel", 2, 3, None, None)], final(CANCELLED, HALF_CANCELLED)),
        ([submitted(), event("cancel", 2, 3, None, None)], final(job())),
        ([submitted(), event("cancel", 2, 3, FINISHED, 409)], final(job())),
        ([submitted()], final(FAILED, HALF_FAILED, {1: ["EXPIRED", "EXPIRED"]})),
    ],
)
def test_accepts_correct_histories(history, state):
    assert check(PLAN, history, state) == []


@pytest.mark.parametrize(
    "history, state, problem",
    [
        ([submitted()], final(None), "disappeared"),
        ([submitted(), event("read", 2, 3, {"code": "NOT_FOUND"}, 404)], final(job()), "not found"),
        ([submitted(), event("read", 2, 3, {}, 500)], final(job()), "unexpected status 500"),
        ([submitted(), submitted(2, 3, "other")], final(job()), "several jobs"),
        ([], final(job()), "nobody submitted"),
        (
            [submitted(), event("read", 2, 3, job())],
            final(FAILED, HALF_FAILED, {1: ["EXPIRED", "EXPIRED"]}),
            "terminal state changed",
        ),
        (
            [submitted(), event("read", 2, 3, job("RUNNING", 1)), event("read", 4, 5, job("QUEUED", 0))],
            final(job()),
            "state went back",
        ),
        (
            [submitted(), event("read", 2, 3, job("RUNNING", 1)), event("read", 4, 5, job("RUNNING", 0))],
            final(job()),
            "finished tasks were lost",
        ),
        ([submitted(), event("read", 2, 3, job(result={"totalSum": 1}))], final(job()), "result changed"),
        ([submitted(), event("cancel", 2, 3, CANCELLED)], final(job()), "confirmed but it ended COMPLETED"),
        (
            [submitted(), event("cancel", 2, 3, FINISHED, 409)],
            final(CANCELLED, HALF_CANCELLED),
            "reported as finished",
        ),
        ([submitted()], final(CANCELLED, HALF_CANCELLED), "nobody asked"),
        ([submitted()], final(job("CANCELLED", 1, result={"totalSum": 1}), HALF_CANCELLED), "has a result"),
        ([submitted()], final(job(result={"totalSum": 44})), "wrong result"),
        ([submitted()], final(job(), ("COMPLETED",)), "not the ones requested"),
        ([submitted()], final(job(), ("COMPLETED", "RUNNING")), "unfinished tasks"),
        ([submitted()], final(FAILED, HALF_FAILED, {1: ["EXPIRED"]}), "given up"),
        ([submitted()], final(job("RUNNING", 1), ("COMPLETED", "QUEUED")), "never finished"),
        ([submitted()], final(FAILED, ("FAILED", "RUNNING"), {0: ["EXPIRED"] * 2}), "open tasks"),
        ([submitted()], final(job(), slots=1), "holds 1 slots"),
        ([submitted()], final(job(), ready=False), "ready again"),
    ],
)
def test_detects_each_violation(history, state, problem):
    assert any(problem in found for found in check(PLAN, history, state))
