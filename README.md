# Distributed Job Scheduler

A job scheduler that splits work into tasks and runs them on a pool of workers that may crash, stall
or lose their network at any moment. Built with Python, PostgreSQL and Redis.

Personal project by **Daniel Robles Ruiz** to explore scheduling, coordination and fault recovery.

```text
                    ┌──────────────┐  commit   ┌────────────┐
Client ───HTTP────> │     API      │ ────────> │ PostgreSQL │  source of truth
                    └──────┬───────┘           └─────▲──────┘
                           │ hint                    │ claim, lease, complete
                           v                         │
                    ┌──────────────┐  wake     ┌─────┴──────┐
                    │    Redis     │ ────────> │ Scheduler  │  one or more, stateless
                    └──────────────┘           └─────▲──────┘
                                                     │ HTTP long poll, heartbeats
                                               ┌─────┴──────┐
                                               │  Workers   │
                                               └────────────┘
```

**PostgreSQL decides, Redis only hints.** Every decision about who runs what is a PostgreSQL
transaction. Redis can be flushed or killed mid-job and the only effect is latency.

## Guarantees

- Execution is **at least once**: after a failure, a computation may run again.
- Each task has at most one active attempt and one accepted result, enforced by unique partial indexes.
- A worker that lost its lease cannot publish a result, even if it finishes the computation.
- Every worker request can be repeated safely after a lost response, on any scheduler.
- Retries are bounded, with exponential backoff and jitter.
- Cancelling and completing a job have exactly one winner; after a cancellation no result is accepted.
- Fairness between jobs is approximate: concurrent claims may observe the same order.

## What happens when something fails

| Failure                         | Effect                                                                                    |
| ------------------------------- | ----------------------------------------------------------------------------------------- |
| Worker dies                     | Its session or lease expires and the task is retried on another worker                    |
| Worker stalls, then finishes    | Its late result is rejected with `409`; the newer attempt wins                            |
| Response to a worker is lost    | The worker repeats the request with the same identity and gets the original answer        |
| Redis dies or loses its data    | Workers go back to polling every 500 ms; no attempt is lost                               |
| Redis hangs without closing     | Noticed within a second by a periodic probe; then the same as above                       |
| One of several schedulers dies  | Workers move to the next URL and keep their leases                                        |
| Worker dies in a cancelled job  | Its attempt is closed without a retry                                                     |
| A frozen scheduler resumes      | Claims abandoned meanwhile are ignored; any that slips through times out later            |
| Every scheduler is down         | Workers keep computing and retry; leases that expire meanwhile are recovered on restart   |
| PostgreSQL dies                 | **Everything stops** until it returns. It is a single point of failure in this deployment |

All of these except the PostgreSQL outage have automated tests that kill real processes, drop
responses or force leases to expire.

## Quick start

Requires Docker with Compose 2.24.4 or later.

```sh
docker compose up --build -d --wait
python demos/demo.py
```

This starts PostgreSQL, Redis, the API on port 8080, a scheduler on port 8081 and three workers. The
demo submits a job and checks the result against an independent sieve. Demos need only the standard
library.

```sh
docker compose up -d --scale worker=8        # more workers

export SCHEDULER_URL=http://scheduler:8080,http://scheduler-2:8080
docker compose --profile ha up -d --wait     # two schedulers with failover
```

See [the API](docs/api.md) and [configuration and operations](docs/operations.md).

## How it works

**Claiming.** Workers pull. A claim is one transaction that locks the worker row, checks capacity,
selects a task and creates an attempt with a lease. Selection walks jobs from least to most recently
served and takes the first free task with `FOR UPDATE SKIP LOCKED`, in
[one statement](scheduler/control_plane/selection.py).

**Waking up.** An idle worker's claim is held open for up to 5 s. The API leaves tokens in a Redis list
per operation, and `BLPOP` gives each token to a single waiter, so one small job does not wake the
whole pool. Waiting happens on the event loop without a transaction. Holding a server thread per idle
worker would starve heartbeats and expire healthy workers.

**Repairing hints.** Tokens can be lost or stale, so each recovery sweep tops them up from the state in
PostgreSQL. The same path wakes workers when a retry's backoff elapses.

**Leases.** Heartbeats renew the worker session and its active leases, never past an absolute deadline.
All time comparisons use the PostgreSQL clock, so clock skew between machines does not matter.

**Cancelling.** Cancellation locks and changes only the job row. Touching its tasks as well would take
locks in the opposite order to a completion and could deadlock. Whoever locks the job first wins; the
rest converges. Running workers learn from their next heartbeat, so they may keep computing for up to 5 s
by default, and recovery sweeps close the tasks that were still queued.

**Locking.** Transactions lock in the order worker, task, attempt, job. Recovery picks candidates
without locks and checks each one again after locking it, so several schedulers can sweep at once.

## Design decisions

| Decision                          | Why                                                                      | Cost                                                    |
| --------------------------------- | ------------------------------------------------------------------------ | ------------------------------------------------------- |
| State only in PostgreSQL          | Ownership, capacity and progress change in one transaction               | All coordination load falls on one database             |
| Redis as a hint, not as the queue | A queue in Redis needs a two-system commit, or can lose or repeat tasks  | A PostgreSQL transaction per claim                      |
| Redis instead of `LISTEN/NOTIFY`  | Each token wakes one waiter; `NOTIFY` wakes every listener               | One more service, though an optional one                |
| Fixed workload catalog            | Results can be validated; workers never run submitted code               | A new workload requires a release                       |
| One process per CPU-bound slot    | Python threads do not speed up CPU-bound work                            | More memory per slot                                    |

`LISTEN/NOTIFY` would have been a reasonable choice for a deployment this size.

## Performance

Measured on one 24-thread Linux host with Docker. "Before" is commit `b53152d`. Treat the numbers as
comparisons, not as guarantees.

**Selecting a task** (`benchmarks/selection_scaling.py`, 10 tasks per job, p50). The old version
aggregated the attempt history of every active job, then ran one query per job.

| Active jobs                      | Before   | After   | Statements  |
| -------------------------------- | -------: | ------: | ----------: |
| 1,000                            | 5.3 ms   | 0.8 ms  | 2 → 1       |
| 1,000 with history               | 76.1 ms  | 0.9 ms  | 2 → 1       |
| 5,000 with history               | 253.9 ms | 2.2 ms  | 2 → 1       |
| 5,000 with history, 4,999 locked | 759.4 ms | 57.8 ms | 5,001 → 1   |

The last row is still linear in the number of locked jobs; it just no longer pays a round trip for each.

**Reaching an idle worker** (`benchmarks/dispatch_latency.py`, 3 workers)

|                            | Before | After, no Redis | After, Redis |
| -------------------------- | -----: | --------------: | -----------: |
| Submit to assignment, p50  | 102 ms | 110 ms          | 12 ms        |
| Submit to assignment, p95  | 352 ms | 210 ms          | 17 ms        |
| Idle claims per second     | 6.0    | 5.9             | 0.5          |

**Control-plane throughput** (`benchmarks/control_plane.py`, 8 synthetic clients): about 110 → 129 tasks
per second. Redis makes no difference here, because busy workers never wait.

**CPU scaling** (`benchmarks/run.py`, 64 prime-counting tasks)

| Workers | Before | After  | Efficiency after |
| ------: | -----: | -----: | ---------------: |
| 1       | 4.44 s | 4.18 s | 100%             |
| 2       | 2.47 s | 2.28 s | 92%              |
| 4       | 1.41 s | 1.26 s | 83%              |
| 8       | 0.96 s | 0.83 s | 63%              |

`run.py` rescales the workers of the local Compose project. Stop the workers before running
`control_plane.py`. `explain_scheduling.py` prints the query plan of the selection.

## Development

```sh
pip install -r requirements-dev.lock && pip install --no-deps --no-build-isolation -e .
ruff check . && ruff format --check . && mypy
python -m pytest
```

Tests start PostgreSQL and Redis with Testcontainers. After each database test, a set of
[invariants](tests/invariants.py) is checked against the stored state.

A [chaos test](docs/testing.md) runs random requests and overlapping faults (killed and frozen processes,
partitions, lost and repeated messages) against real processes, and checks the guarantees above from what
the clients saw. It is itself tested with four schedulers broken on purpose:

```sh
python -m tests.chaos.runner --seed 7
```

To see failures on a running Compose deployment:

```sh
python benchmarks/faults.py --fault worker           # also: scheduler-short, scheduler-long, redis
python demos/fairness_showcase.py                    # a small job overtakes a large one
python demos/capability_showcase.py                  # specialized workers, in an isolated project
```

## Limitations

No priorities, authentication or history cleanup, and no PostgreSQL high availability.
Workers are assumed to run on a trusted network.
