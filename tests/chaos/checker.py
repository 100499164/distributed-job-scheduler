"""Decide whether what the clients saw is consistent with the promises of the scheduler.

Pure functions over recorded data. They share no code with the scheduler, so that a mistake there
cannot hide itself here.

history: one event per answered request, or per request abandoned without an answer
    {"op": "submit" | "cancel" | "read", "job": index in the plan, "start", "end": seconds,
     "status": HTTP status or None, "body": decoded response}
final: {"jobs": {id: job}, "tasks": {job id: [task]}, "attempts": {task id: [attempt]},
    "workers": [worker], "schedulers_ready": [bool]}
"""

from collections import defaultdict

from tools.client import sequential

TERMINAL = {"COMPLETED", "FAILED", "CANCELLED"}
RANK = {"QUEUED": 0, "RUNNING": 1, "COMPLETED": 2, "FAILED": 2, "CANCELLED": 2}


def check(plan, history, final):
    by_job = defaultdict(list)
    for event in history:
        by_job[event["job"]].append(event)

    problems, known = [], set()
    for index, submission in enumerate(plan["submissions"]):
        events = by_job[index]
        ids = {e["body"]["id"] for e in events if e["status"] in (200, 201)}
        known |= ids

        found = list(check_responses(events))
        if len(ids) > 1:
            found.append(f"one idempotency key produced several jobs: {sorted(ids)}")
        for job_id in ids:
            found += check_job(submission["body"], events, final["jobs"].get(job_id), final)
        problems += [f"job {index}: {problem}" for problem in found]

    problems += [
        f"job {job_id} was created but nobody submitted it" for job_id in final["jobs"].keys() - known
    ]
    return problems + list(check_progress(final))


def check_responses(events):
    for event in events:
        if event["status"] == 404:
            yield f"an acknowledged job was not found at {event['start']:.2f}s"
        elif event["status"] == 409 and event["body"]["code"] != "JOB_FINISHED":
            yield f"unexpected conflict {event['body']['code']}"
        elif event["status"] not in (None, 200, 201, 409):
            yield f"unexpected status {event['status']} for {event['op']}"


def check_job(body, events, final_job, final):
    if final_job is None:
        return ["an acknowledged job disappeared"]

    problems = list(check_order(events, final_job))
    problems += check_cancellation(events, final_job)

    tasks = final["tasks"][final_job["id"]]
    if [task["partitionIndex"] for task in tasks] != list(range(body["taskCount"])):
        problems.append("its tasks are not the ones requested")

    if final_job["status"] == "COMPLETED":
        problems += check_result(body, final_job, tasks)
    elif final_job["result"] is not None:
        problems.append(f"it is {final_job['status']} but has a result")

    if final_job["status"] == "FAILED":
        problems += check_failure(body, tasks, final["attempts"])
    return problems


def check_order(events, final_job):
    """A read that starts after another one ended must not see an older state."""
    seen = [e for e in events if e["status"] in (200, 201)]
    seen.append({"start": float("inf"), "end": float("inf"), "body": final_job})

    for earlier in seen:
        for later in seen:
            if earlier["end"] >= later["start"]:
                continue
            old, new = earlier["body"], later["body"]
            if old["status"] in TERMINAL and new["status"] != old["status"]:
                yield f"terminal state changed from {old['status']} to {new['status']}"
            elif RANK[new["status"]] < RANK[old["status"]]:
                yield f"state went back from {old['status']} to {new['status']}"
            if new["completedTasks"] < old["completedTasks"] or new["failedTasks"] < old["failedTasks"]:
                yield "finished tasks were lost"
            for name in ("result", "finishedAt"):
                if old["status"] in TERMINAL and name in old and name in new and old[name] != new[name]:
                    yield f"{name} changed after the job finished"


def check_cancellation(events, final_job):
    cancels = [e for e in events if e["op"] == "cancel"]
    if any(e["status"] == 200 for e in cancels) and final_job["status"] != "CANCELLED":
        yield f"its cancellation was confirmed but it ended {final_job['status']}"
    if any(e["status"] == 409 for e in cancels) and final_job["status"] == "CANCELLED":
        yield "it was reported as finished and later cancelled"
    if final_job["status"] == "CANCELLED" and not cancels:
        yield "it was cancelled but nobody asked for it"


def check_result(body, job, tasks):
    if job["completedTasks"] != len(tasks) or any(task["status"] != "COMPLETED" for task in tasks):
        yield "it completed with unfinished tasks"

    payload, result = body["payload"], job["result"]
    if payload["operation"] == "MONTE_CARLO_PI":
        # The estimate depends on how the work is partitioned; losing or repeating a task changes samples.
        correct = result["samples"] == payload["samples"] and abs(result["piEstimate"] - 3.14159) < 0.02
    elif payload["operation"] == "RANGE_SUM":
        first, end = payload["fromInclusive"], payload["toExclusive"]
        correct = result == {"totalSum": (end - first) * (first + end - 1) // 2}
    else:
        correct = result == {"totalPrimeCount": sequential(payload["toExclusive"])}
    if not correct:
        yield f"wrong result {result}"


def check_failure(body, tasks, attempts):
    failed = [task for task in tasks if task["status"] == "FAILED"]
    if not failed:
        yield "it failed without a failed task"
    for task in failed:
        states = [attempt["status"] for attempt in attempts[task["id"]]]
        # Workloads never fail by themselves here: only a lost worker or lease can use up an attempt.
        if states != ["EXPIRED"] * (body["maxRetries"] + 1):
            yield f"a task was given up after {states} with {body['maxRetries']} retries allowed"


def check_progress(final):
    """Checked once every fault has been repaired and the system had time to recover."""
    for job in final["jobs"].values():
        if job["status"] not in TERMINAL:
            yield f"job {job['id']} never finished ({job['status']})"
        else:
            still_open = [t for t in final["tasks"][job["id"]] if t["status"] not in TERMINAL]
            if still_open:
                yield f"job {job['id']} is {job['status']} but has {len(still_open)} open tasks"
    for worker in final["workers"]:
        if worker["occupiedSlots"]:
            yield f"worker {worker['id']} still holds {worker['occupiedSlots']} slots"
    if not all(final["schedulers_ready"]):
        yield "a scheduler did not become ready again"
