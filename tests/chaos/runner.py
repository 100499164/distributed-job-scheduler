"""Run a chaos plan against real processes and check what happened.

python -m tests.chaos.runner --seed 42
python -m tests.chaos.runner --replay verification/chaos/42/plan.json
"""

import argparse
import json
import signal
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError

import psycopg
from psycopg_pool import PoolTimeout
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer

from scheduler.persistence.database import Database
from tests.chaos.checker import TERMINAL, check
from tests.chaos.plan import CLIENTS, SCHEDULERS, SETTINGS, WORKERS, generate
from tests.chaos.proxy import Link
from tests.cluster import Cluster, free_port
from tests.invariants import violations
from tools.client import call, page_all, write_json

# Longer than the longest backoff a task can reach plus running what is left.
SETTLE_SECONDS = 60


class Run:
    def __init__(self, plan, output, mutant=None):
        self.plan, self.output = plan, output
        self.app = f"tests.chaos.mutants:{mutant}" if mutant else None
        self.history, self.problems = [], []
        self.counts = Counter()
        self.ids = {}
        self.links, self.processes, self.frozen = {}, {}, set()
        self.db = None
        # Set to abandon the run: at the end, or at the first broken invariant.
        self.stop = threading.Event()

    # Setup

    def execute(self):
        self.output.mkdir(parents=True, exist_ok=True)
        write_json(self.output / "plan.json", self.plan)
        final = None
        try:
            final = self.run_cluster()
        except BaseException as exc:
            self.problems.append(f"the run crashed: {exc!r}")
            raise
        finally:
            # Written even after a crash, which is when they are needed most.
            with (self.output / "history.jsonl").open("w") as file:
                file.writelines(json.dumps(event) + "\n" for event in self.history)
            if final:
                write_json(self.output / "final.json", final)
                self.problems += check(self.plan, self.history, final)
            report = self.report(final)
            write_json(self.output / "report.json", report)
        return report

    def run_cluster(self):
        # A fixed port, because Docker may publish a different one when a container restarts.
        redis_port = free_port()
        with (
            PostgresContainer("postgres:17.6-alpine3.22") as postgres,
            RedisContainer("redis:8.4.0-alpine").with_bind_ports(6379, redis_port) as redis,
        ):
            self.containers = {
                "postgres": postgres.get_wrapped_container(),
                "redis": redis.get_wrapped_container(),
            }
            self.dsn = postgres.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")
            settings = {**SETTINGS, "REDIS_URL": f"redis://127.0.0.1:{redis_port}/0"}
            self.cluster = Cluster(self.dsn, self.output, settings)
            if self.app:
                self.cluster.app = self.app
            self.links.update(
                {f"link-{n}": Link(f"{self.plan['seed']}-{n}") for n in [*range(WORKERS), "client"]}
            )
            try:
                self.start_cluster()
                return self.run_plan()
            finally:
                self.stop.set()
                self.repair()
                self.cluster.close()
                for link in self.links.values():
                    link.close()
                if self.db:
                    self.db.close()

    def start_cluster(self):
        self.cluster.start_api()
        self.client_url = self.links["link-client"].serve(self.cluster.api_port)
        self.db = Database(self.dsn, max_size=2)

        self.ports = {f"scheduler-{n}": free_port() for n in range(SCHEDULERS)}
        for name in self.ports:
            self.spawn(name)
        for port in self.ports.values():
            self.cluster.ready(f"http://127.0.0.1:{port}")

        self.worker_urls = {}
        for n in range(WORKERS):
            urls = [self.links[f"link-{n}"].serve(port) for port in self.ports.values()]
            # Half of the workers prefer each scheduler.
            self.worker_urls[f"worker-{n}"] = ",".join(urls if n % 2 else reversed(urls))
            self.spawn(f"worker-{n}")

    def spawn(self, name):
        if name in self.ports:
            self.processes[name] = self.cluster.spawn_scheduler(self.ports[name], wait=False)
        else:
            extra = {"SCHEDULER_URL": self.worker_urls[name], "WORKER_CAPACITY": "2"}
            self.processes[name] = self.cluster.spawn(name, ["-m", "scheduler.worker.runtime"], extra)

    # Execution

    def run_plan(self):
        self.started = time.monotonic()
        background = [threading.Thread(target=target, daemon=True) for target in (self.supervise, self.watch)]
        for thread in background:
            thread.start()

        with ThreadPoolExecutor(CLIENTS + 1) as pool:
            clients = [pool.submit(self.client, n) for n in range(CLIENTS)]
            self.inject()
            self.repair()
            for future in clients:
                future.result()

            # A client that never got an answer would keep asking until it knows what happened.
            unknown = [n for n in range(len(self.plan["submissions"])) if n not in self.ids]
            list(pool.map(lambda job: self.request("submit", job, patience=30), unknown))

        if self.problems:
            return None
        final = self.settle()
        self.stop.set()
        for thread in background:
            thread.join()
        return final

    def now(self):
        return time.monotonic() - self.started

    def sleep_until(self, at):
        return not self.stop.wait(max(0, at - self.now()))

    def supervise(self):
        """Replace workers that exit, like a container runtime would."""
        while not self.stop.wait(0.1):
            for name in self.worker_urls:
                if self.processes[name].poll() is not None:
                    self.counts["workers_replaced"] += 1
                    self.spawn(name)

    def watch(self):
        """Check the stored state during the chaos: every invariant is one query, so one snapshot."""
        while not self.stop.wait(0.2):
            try:
                broken = violations(self.db)
            except (psycopg.Error, PoolTimeout):
                continue
            self.counts["invariant_checks"] += 1
            if broken:
                self.problems += [f"invariant violated at {self.now():.1f}s: {name}" for name in broken]
                self.stop.set()

    # Clients

    def client(self, number):
        for operation in self.plan["operations"]:
            if operation["client"] == number:
                if not self.sleep_until(operation["at"]):
                    return
                if operation["name"] == "submit" or operation["job"] in self.ids:
                    self.request(operation["name"], operation["job"])

    def request(self, name, job, patience=12):
        """Repeat a request until it is answered, as every operation is meant to be safe to repeat."""
        submission = self.plan["submissions"][job]
        if name == "submit":
            args = "/v1/jobs", submission["body"], submission["key"]
        else:
            path = "/v1/jobs/" + self.ids[job]
            args = (path + "/cancel", {}) if name == "cancel" else (path,)

        event = {"op": name, "job": job, "start": self.now(), "status": None, "body": None}
        deadline = time.monotonic() + patience
        while time.monotonic() < deadline and not self.stop.is_set():
            # Restarted for reads only: a write may have taken effect in any of its attempts.
            if name == "read":
                event["start"] = self.now()
            try:
                event["body"] = call(self.client_url, *args, timeout=3)
                event["status"] = 200
                break
            except HTTPError as exc:
                if exc.code != 503:
                    event["status"], event["body"] = exc.code, json.load(exc)
                    break
            except (OSError, ValueError):
                pass
            self.counts["client_retries"] += 1
            time.sleep(0.2)
        event["end"] = self.now()
        self.history.append(event)
        if name == "submit" and event["status"] == 200:
            self.ids.setdefault(job, event["body"]["id"])

    # Faults

    def inject(self):
        timeline = []
        for fault in self.plan["faults"]:
            timeline.append((fault["at"], self.begin, fault))
            timeline.append((fault["at"] + fault["seconds"], self.end, fault))
        for at, action, fault in sorted(timeline, key=lambda step: step[0]):
            if not self.sleep_until(at):
                return
            action(fault["kind"], fault["target"])

    def begin(self, kind, target):
        self.counts[kind] += 1
        if target in self.links:
            self.links[target].disturb(kind)
        elif kind.startswith("kill"):
            self.processes[target].kill()
            self.processes[target].wait()
        elif kind == "terminate_worker":
            self.processes[target].terminate()
        elif kind in ("freeze_worker", "freeze_scheduler"):
            process = self.processes[target]
            process.send_signal(signal.SIGSTOP)
            self.frozen.add(process)
        elif kind == "flush_redis":
            self.containers["redis"].exec_run("redis-cli FLUSHALL")
        elif kind == "stop_redis":
            self.containers["redis"].kill()
        elif kind == "disconnect_postgres":
            with psycopg.connect(self.dsn, autocommit=True) as connection:
                connection.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname=current_database() AND pid<>pg_backend_pid()"
                )
        else:
            self.containers[target].pause()

    def end(self, kind, target):
        if target in self.links:
            self.links[target].heal()
        elif kind == "kill_scheduler":
            self.spawn(target)
        elif kind in ("freeze_worker", "freeze_scheduler"):
            self.resume(self.processes[target])
        elif kind == "stop_redis":
            self.containers[target].start()
        elif kind in ("freeze_redis", "freeze_postgres"):
            self.containers[target].unpause()

    def resume(self, process):
        process.send_signal(signal.SIGCONT)
        self.frozen.discard(process)

    def repair(self):
        """End every fault, including those cut short by an early stop."""
        for process in list(self.frozen):
            self.resume(process)
        for link in self.links.values():
            link.heal()
        for container in self.containers.values():
            container.reload()
            if container.status == "paused":
                container.unpause()
            elif container.status != "running":
                container.start()

    # Outcome

    def settle(self):
        deadline = time.monotonic() + SETTLE_SECONDS
        while True:
            try:
                final = self.collect()
            except OSError as exc:
                # The API may still be discarding connections that a fault cut.
                if time.monotonic() > deadline or self.stop.wait(0.5):
                    self.problems.append(f"the final state could not be read: {exc!r}")
                    return None
                continue
            states = [job["status"] for job in final["jobs"].values()]
            tasks = [task["status"] for tasks in final["tasks"].values() for task in tasks]
            done = TERMINAL.issuperset(states + tasks) and all(final["schedulers_ready"])
            if done or time.monotonic() > deadline or self.stop.wait(0.5):
                final["settled_after"] = round(self.now() - self.plan["seconds"], 1)
                return final

    def collect(self):
        api = self.cluster.api_url
        jobs = {job["id"]: job for job in page_all(api, "/v1/jobs")}
        tasks = {job_id: page_all(api, f"/v1/jobs/{job_id}/tasks") for job_id in jobs}
        retried = [task["id"] for items in tasks.values() for task in items if task["attemptCount"]]
        return {
            "jobs": jobs,
            "tasks": tasks,
            "attempts": {task: call(api, f"/v1/tasks/{task}/attempts")["items"] for task in retried},
            "workers": page_all(api, "/v1/workers"),
            "schedulers_ready": [self.is_ready(port) for port in self.ports.values()],
        }

    @staticmethod
    def is_ready(port):
        try:
            return call(f"http://127.0.0.1:{port}", "/health/ready")["status"] == "UP"
        except OSError:
            return False

    def report(self, final):
        for link in self.links.values():
            self.counts.update(link.counts)
        if internal_errors := self.counts["http_500"]:
            self.problems.append(f"{internal_errors} requests ended in an internal error")

        if final:
            jobs = Counter(job["status"] for job in final["jobs"].values())
            attempts = Counter(a["status"] for items in final["attempts"].values() for a in items)
            self.counts.update({f"jobs_{status.lower()}": n for status, n in jobs.items()})
            self.counts.update({f"attempts_{status.lower()}": n for status, n in attempts.items()})
            # A run in which nothing went wrong proves nothing, so it must not count as a success.
            for name, minimum in REQUIRED_ACTIVITY.items():
                if self.counts[name] < minimum:
                    self.problems.append(f"too little activity: {name}={self.counts[name]}, need {minimum}")

        return {
            "seed": self.plan["seed"],
            "ok": not self.problems,
            "problems": self.problems,
            "settled_after": final and final["settled_after"],
            "activity": dict(sorted(self.counts.items())),
        }


REQUIRED_ACTIVITY = {
    "jobs_completed": 5,
    "jobs_cancelled": 1,
    "attempts_expired": 3,
    "lost_responses": 1,
    "duplicated": 1,
    "held": 1,
    "invariant_checks": 20,
}


def run(plan, output, mutant=None):
    return Run(plan, output, mutant).execute()


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--seed", type=int)
    source.add_argument("--replay", type=Path, help="plan.json of an earlier run")
    parser.add_argument("--seconds", type=int, default=30, help="duration of the faults")
    parser.add_argument("--output", type=Path, help="default: verification/chaos/<seed>")
    parser.add_argument("--mutant", help="run a scheduler broken on purpose, from tests/chaos/mutants.py")
    args = parser.parse_args()

    plan = json.loads(args.replay.read_text()) if args.replay else generate(args.seed, args.seconds)
    output = args.output or Path("verification/chaos") / f"{plan['seed']}{'-replay' if args.replay else ''}"
    report = run(plan, output, args.mutant)
    print(json.dumps(report, indent=2))
    if not report["ok"]:
        sys.exit(f"Failed. Repeat with: python -m tests.chaos.runner --replay {output / 'plan.json'}")


if __name__ == "__main__":
    main()
