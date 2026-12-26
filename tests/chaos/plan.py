"""Turn a seed into a reproducible schedule of client operations and faults."""

from random import Random

WORKERS = 4
SCHEDULERS = 2
CLIENTS = 4
JOBS = 40

# Worker sessions last 2.5 s and leases 3 s, so freezes and partitions above that make a worker return
# with attempts that are no longer its own.
SETTINGS = {
    "HEARTBEAT_INTERVAL_MS": "200",
    "WORKER_TIMEOUT_MS": "2500",
    "EXECUTION_LEASE_MS": "3000",
    "ASSIGNMENT_TIMEOUT_MS": "3000",
    "RECOVERY_INTERVAL_MS": "200",
    "MAX_EXECUTION_MS": "30000",
    "CLAIM_WAIT_MS": "1000",
}

WORKER_NAMES = [f"worker-{n}" for n in range(WORKERS)]
SCHEDULER_NAMES = [f"scheduler-{n}" for n in range(SCHEDULERS)]
WORKER_LINKS = [f"link-{n}" for n in range(WORKERS)]

# kind -> (possible targets, shortest and longest duration in seconds)
FAULTS = {
    "kill_worker": (WORKER_NAMES, 0, 0),
    "terminate_worker": (WORKER_NAMES, 0, 0),
    "freeze_worker": (WORKER_NAMES, 4, 6.5),
    "kill_scheduler": (SCHEDULER_NAMES, 0.5, 4),
    "freeze_scheduler": (SCHEDULER_NAMES, 1, 5),
    "delay_requests": (WORKER_LINKS + ["link-client"], 3, 6),
    "drop_responses": (WORKER_LINKS + ["link-client"], 3, 6),
    "duplicate_requests": (WORKER_LINKS + ["link-client"], 3, 6),
    "partition": (WORKER_LINKS, 4, 6.5),
    "flush_redis": (["redis"], 0, 0),
    "freeze_redis": (["redis"], 1, 3),
    "stop_redis": (["redis"], 1, 3),
    "disconnect_postgres": (["postgres"], 0, 0),
    "freeze_postgres": (["postgres"], 0.5, 2),
}


def payload(random):
    operation = random.choice(["PRIME_COUNT", "PRIME_COUNT", "MONTE_CARLO_PI", "RANGE_SUM"])
    if operation == "PRIME_COUNT":
        return {"operation": operation, "fromInclusive": 2, "toExclusive": random.randint(800_000, 2_500_000)}
    if operation == "MONTE_CARLO_PI":
        samples = random.randint(5_000_000, 25_000_000)
        return {"operation": operation, "samples": samples, "seed": random.randrange(2**32)}
    start = random.randint(-1_000_000, 1_000_000)
    return {"operation": operation, "fromInclusive": start, "toExclusive": start + random.randint(100, 10**6)}


def place_faults(random, seconds):
    """Every kind at least once, never two at a time on the same target."""
    # Partitions are what brings back results of attempts that were already given to someone else.
    kinds = [*FAULTS, *["partition"] * round(seconds / 6), "drop_responses", "duplicate_requests"]
    kinds += random.choices(list(FAULTS), k=round(seconds / 5))
    random.shuffle(kinds)
    placed = []
    for kind in kinds:
        targets, shortest, longest = FAULTS[kind]
        for _ in range(200):
            duration = round(random.uniform(shortest, longest), 2)
            at = round(random.uniform(1, max(1.5, seconds - duration)), 2)
            target = random.choice(targets)
            busy = (f for f in placed if f["target"] == target)
            # One second of margin lets the target come back before it is hit again.
            if all(at > f["at"] + f["seconds"] + 1 or at + duration + 1 < f["at"] for f in busy):
                placed.append({"at": at, "seconds": duration, "kind": kind, "target": target})
                break
    return sorted(placed, key=lambda fault: fault["at"])


def generate(seed, seconds=30):
    random = Random(seed)
    submissions, operations = [], []

    for job in range(JOBS):
        body = {
            "name": f"chaos-{job}",
            "taskCount": random.randint(1, 8),
            "payload": payload(random),
            "maxRetries": random.choice([0, 1, 3, 5, 10]),
        }
        submissions.append({"key": f"chaos-{seed}-{job}", "body": body})

        start = random.uniform(0, seconds * 0.85)
        steps = [("submit", start)]
        if random.random() < 0.4:
            # Close enough to overlap with the first request, or late enough to find it finished.
            steps.append(("submit", start + random.choice([0, random.uniform(0, 10)])))
        for _ in range(random.choice([0, 0, 1, 2])):
            steps.append(("cancel", start + random.uniform(0.05, 5)))
        steps += [("read", start + random.uniform(0.1, 12)) for _ in range(5)]
        for name, at in steps:
            operation = {"at": round(min(at, seconds), 2), "client": random.randrange(CLIENTS)}
            operations.append({**operation, "name": name, "job": job})

    operations.sort(key=lambda operation: operation["at"])
    return {
        "seed": seed,
        "seconds": seconds,
        "submissions": submissions,
        "operations": operations,
        "faults": place_faults(random, seconds),
    }
