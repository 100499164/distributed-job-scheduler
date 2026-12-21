"""Measure how fast idle workers receive a new job, and what waiting for work costs the scheduler."""

import argparse
import random
import re
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.client import call, page_all, percentile, require, wait_for, write_json


def claims(scheduler):
    """Total claim transactions, whatever their outcome."""
    with urlopen(scheduler + "/metrics", timeout=10) as response:
        text = response.read().decode()
    return sum(
        float(value)
        for value in re.findall(r'^scheduler_operations_total\{operation="claim".*\} (\S+)$', text, re.M)
    )


def dispatch_seconds(api):
    """Submit a one-task job; both timestamps come from the PostgreSQL clock."""
    payload = {"operation": "RANGE_SUM", "fromInclusive": 0, "toExclusive": 10}
    job = call(api, "/v1/jobs", {"name": "dispatch", "taskCount": 1, "payload": payload}, str(uuid4()))
    done = wait_for(
        lambda: (state := call(api, "/v1/jobs/" + job["id"]))["finishedAt"] and state, 30, "job", 0.02
    )
    require(done["status"] == "COMPLETED", "Benchmark job failed")
    task = page_all(api, f"/v1/jobs/{job['id']}/tasks")[0]
    attempt = call(api, f"/v1/tasks/{task['id']}/attempts")["items"][0]
    created, assigned = (datetime.fromisoformat(v) for v in (task["createdAt"], attempt["assignedAt"]))
    return (assigned - created).total_seconds()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8080")
    parser.add_argument("--scheduler", default="http://127.0.0.1:8081")
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--idle-seconds", type=float, default=10)
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/dispatch.json"))
    args = parser.parse_args()

    before, started = claims(args.scheduler), time.monotonic()
    time.sleep(args.idle_seconds)
    idle = (claims(args.scheduler) - before) / (time.monotonic() - started)

    # Counted after the idle period, once every worker has had time to register.
    online = sum(w["status"] == "ONLINE" for w in page_all(args.api, "/v1/workers"))
    require(online, "Start at least one worker")

    samples = []
    for _ in range(args.samples):
        # Random spacing avoids sampling the same phase of the workers' polling cycle.
        time.sleep(random.uniform(0.3, 1))
        samples.append(dispatch_seconds(args.api))

    result = {
        "workers": online,
        "idleClaimsPerSecond": idle,
        "dispatchMs": {
            "p50": statistics.median(samples) * 1000,
            "p95": percentile(samples, 0.95) * 1000,
            "max": max(samples) * 1000,
        },
    }
    write_json(args.output, {**result, "samplesSeconds": samples})
    print(result)


if __name__ == "__main__":
    main()
