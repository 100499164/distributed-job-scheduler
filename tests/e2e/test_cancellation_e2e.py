"""Cancel jobs while real worker processes are computing them."""

from uuid import uuid4

import pytest
from conftest import eventually, free_port
from test_faults import FAST

from tools.client import call

pytestmark = [pytest.mark.integration, pytest.mark.e2e]

# Hours of trial division in a single task, so only cancellation can end it.
ENDLESS = {"operation": "PRIME_COUNT", "fromInclusive": 500_000_000, "toExclusive": 1_000_000_000}
SHORT = {"operation": "PRIME_COUNT", "fromInclusive": 2, "toExclusive": 1000}


def submit(cluster, payload):
    body = {"name": "cancel-e2e", "taskCount": 1, "payload": payload}
    return "/v1/jobs/" + call(cluster.api_url, "/v1/jobs", body, str(uuid4()))["id"]


def running(cluster, path):
    def check():
        task = call(cluster.api_url, path + "/tasks")["items"][0]
        return task["status"] == "RUNNING" and task

    return eventually(check)


def settled(cluster, path):
    eventually(lambda: call(cluster.api_url, path + "/tasks")["items"][0]["status"] == "CANCELLED")
    return call(cluster.api_url, path)


@pytest.mark.parametrize("cluster", [FAST], indirect=True)
def test_running_worker_stops_and_takes_other_work(cluster):
    port = free_port()
    cluster.spawn_scheduler(port)
    urls = f"http://127.0.0.1:{port},{cluster.scheduler_url}"
    worker = cluster.spawn("worker", ["-m", "scheduler.worker.runtime"], {"SCHEDULER_URL": urls})

    endless = submit(cluster, ENDLESS)
    running(cluster, endless)
    assert call(cluster.api_url, endless + "/cancel", {})["status"] == "CANCELLED"
    assert settled(cluster, endless)["result"] is None

    # The only worker can finish this job only if it abandoned the first computation.
    short = submit(cluster, SHORT)
    eventually(lambda: call(cluster.api_url, short)["status"] == "COMPLETED")
    assert call(cluster.api_url, short)["result"] == {"totalPrimeCount": 168}
    assert worker.poll() is None


@pytest.mark.fault
@pytest.mark.parametrize("cluster", [FAST], indirect=True)
def test_worker_killed_before_noticing_is_not_replaced(cluster):
    victim = cluster.worker("victim")
    endless = submit(cluster, ENDLESS)
    task = running(cluster, endless)

    victim.kill()
    call(cluster.api_url, endless + "/cancel", {})
    cluster.worker("other")

    assert settled(cluster, endless)["status"] == "CANCELLED"
    attempts = call(cluster.api_url, f"/v1/tasks/{task['id']}/attempts")["items"]
    assert [attempt["status"] for attempt in attempts] == ["CANCELLED"]
