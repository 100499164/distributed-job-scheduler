"""Measure observed recovery on a trusted local Compose deployment."""

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from demos.fault_tools import docker, kill_registered_worker, reject_stale_completion
from tools.client import call, page_all, sequential, write_json

STOPPED_SERVICES = {"redis": "redis", "scheduler-long": "scheduler"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8080")
    parser.add_argument(
        "--fault", choices=["worker", "scheduler-short", "scheduler-long", "redis"], default="worker"
    )
    parser.add_argument("--end", type=int, default=10_000_000)
    parser.add_argument("--tasks", type=int, default=32)
    parser.add_argument("--outage-seconds", type=float, default=35)
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/fault.json"))

    args = parser.parse_args()

    if not 3 <= args.end <= 50_000_000:
        parser.error("Independent sieve supports --end 3..50000000")

    print(f"Fault showcase: {args.fault}", flush=True)

    job = call(
        args.api,
        "/v1/jobs",
        {
            "name": "recovery-benchmark",
            "taskCount": args.tasks,
            "payload": {"operation": "PRIME_COUNT", "fromInclusive": 2, "toExclusive": args.end},
        },
        str(uuid4()),
    )

    original_tasks = page_all(args.api, f"/v1/jobs/{job['id']}/tasks")

    original_payloads = {task["id"]: task["payload"] for task in original_tasks}

    print(f"Job {job['id']}: {len(original_tasks)} persisted PRIME_COUNT tasks", flush=True)

    deadline = time.monotonic() + 600
    old = None

    while time.monotonic() < deadline and old is None:
        for task in page_all(args.api, f"/v1/jobs/{job['id']}/tasks"):
            if task["status"] != "RUNNING":
                continue

            history = call(args.api, f"/v1/tasks/{task['id']}/attempts")["items"]

            old = next((attempt for attempt in history if attempt["status"] == "RUNNING"), None)

            if old:
                break

        if not old:
            time.sleep(0.05)

    if old is None:
        raise RuntimeError("No running attempt found; calibrate workload")

    print("Original RUNNING attempt: " + json.dumps(old), flush=True)

    try:
        inject_and_verify(args, job, old, original_payloads, deadline)
    finally:
        # Also after a failure or Ctrl-C: Compose does not restart a service that was stopped by hand.
        if args.fault in STOPPED_SERVICES:
            docker("start", STOPPED_SERVICES[args.fault])


def inject_and_verify(args, job, old, original_payloads, deadline):
    started = time.monotonic()
    fault_wall = datetime.now(timezone.utc).isoformat()

    if args.fault == "worker":
        kill_registered_worker(old["workerId"])

    elif args.fault == "redis":
        print("Stopping Redis: workers must fall back to polling PostgreSQL.", flush=True)
        docker("stop", "redis")

    elif args.fault == "scheduler-short":
        print("Restarting scheduler: live leases survive if renewal resumes before expiry.", flush=True)
        docker("restart", "scheduler")

    else:
        docker("stop", "scheduler")

        # Intentional outage used to force leases past their validity window.
        time.sleep(args.outage_seconds)

        docker("start", "scheduler")

    observed_reassignment = None

    while time.monotonic() < deadline:
        history = call(args.api, f"/v1/tasks/{old['taskId']}/attempts")["items"]

        if observed_reassignment is None and any(
            attempt["attemptNumber"] > old["attemptNumber"] for attempt in history
        ):
            observed_reassignment = time.monotonic() - started

            print("Replacement attempt: " + json.dumps(history[-1]), flush=True)

        state = call(args.api, "/v1/jobs/" + job["id"])

        if state["status"] in ("COMPLETED", "FAILED"):
            output = {
                "fault": args.fault,
                "faultObservedAt": fault_wall,
                "originalAttempt": old,
                "observedReassignmentSeconds": observed_reassignment,
                "observedJobTerminalSeconds": time.monotonic() - started,
                "job": state,
                "attemptHistory": history,
                "pollIntervalSeconds": 0.1,
                "note": (
                    "Observation latency includes polling; not subtraction of unsynchronized host/DB clocks"
                ),
            }

            expected = {"totalPrimeCount": sequential(args.end)}

            if state["status"] != "COMPLETED" or state["result"] != expected:
                raise RuntimeError("Recovery result does not match independent sieve")

            tasks = page_all(args.api, f"/v1/jobs/{job['id']}/tasks")

            current_payloads = {task["id"]: task["payload"] for task in tasks}

            if current_payloads != original_payloads:
                raise RuntimeError("Task identities or payloads changed across recovery")

            if args.fault == "redis":
                if any(call(args.api, f"/v1/tasks/{t['id']}/attempts")["items"][1:] for t in tasks):
                    raise RuntimeError("Losing Redis must not cost any attempt")

            if args.fault == "worker":
                if history[0]["status"] != "EXPIRED" or history[-1]["workerId"] == old["workerId"]:
                    raise RuntimeError("Sample invalid: original attempt did not expire onto another worker")

                # Probe the private scheduler from the trusted Compose network.
                output["staleCompletionRejected"] = reject_stale_completion(old)

                if call(args.api, "/v1/jobs/" + job["id"])["result"] != state["result"]:
                    raise RuntimeError("Stale completion changed canonical result")

                print("Stale completion rejected; canonical result unchanged.", flush=True)

            output["verified"] = True

            print(
                f"VERIFIED {state['status']}: {state['result']}; task identities and payloads preserved",
                flush=True,
            )

            print("Attempt history: " + json.dumps(history), flush=True)

            write_json(args.output, output)

            return

        time.sleep(0.1)

    raise TimeoutError("Recovery benchmark exceeded deadline")


if __name__ == "__main__":
    main()
