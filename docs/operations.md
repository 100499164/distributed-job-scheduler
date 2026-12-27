# Operations

## Configuration

| Variable                       | Default                 | Purpose                                                     |
| ------------------------------ | ----------------------- | ----------------------------------------------------------- |
| `ROLE`                         | `api`                   | `api` or `scheduler`                                        |
| `DATABASE_URL`                 | required                | PostgreSQL connection for both roles                        |
| `DATABASE_PASSWORD_FILE`       |                         | Password file, used by Compose                              |
| `REDIS_URL`                    |                         | Enables wakeups; without it workers poll                    |
| `CLAIM_WAIT_MS`                | `5000`                  | How long an idle claim is held open (maximum 5000)          |
| `HEARTBEAT_INTERVAL_MS`        | `5000`                  | Must be below both timeouts that follow                     |
| `WORKER_TIMEOUT_MS`            | `30000`                 | Silence after which a worker is considered lost             |
| `EXECUTION_LEASE_MS`           | `30000`                 | Lease renewed by each heartbeat                             |
| `ASSIGNMENT_TIMEOUT_MS`        | `15000`                 | Time to start an assigned task                              |
| `MAX_EXECUTION_MS`             | `300000`                | Absolute limit of one attempt                               |
| `RECOVERY_INTERVAL_MS`         | `1000`                  | Pause between recovery sweeps                               |
| `DEFAULT_MAX_RETRIES`          | `3`                     | Used when a job does not set `maxRetries`                   |
| `BODY_LIMIT`                   | `65536`                 | Maximum request size in bytes                               |
| `MAX_TASKS`, `MAX_CAPACITY`    | `10000`, `64`           | Can only lower the protocol limits                          |
| `SCHEDULER_URL`                | `http://127.0.0.1:8081` | Worker: one URL, or several separated by commas             |
| `WORKER_CAPACITY`              | `1`                     | Worker: concurrent tasks                                    |
| `WORKER_OPERATIONS`            | all                     | Worker: comma-separated operations it accepts               |
| `WORKER_DRAIN_TIMEOUT_SECONDS` | `30`                    | Worker: time to finish active work after `SIGTERM`          |
| `POLL_INTERVAL_MS`             | `500`                   | Pause between claims when Redis is unavailable              |
| `WORKER_METRICS_FILE`          |                         | Worker: Prometheus textfile path                            |

The workloads are CPU-bound, so prefer more worker processes over a larger `WORKER_CAPACITY`.

## Health, metrics and logs

- `GET /health/live`: the process responds.
- `GET /health/ready`: PostgreSQL is reachable, migrations match their checksums and permissions are
  sufficient. Redis is deliberately not part of readiness.
- `GET /metrics`: Prometheus metrics for queue age, slots, assignments, retries, expirations, recovery
  time, database errors and `scheduler_wakeup_errors_total`. `scheduler_http_seconds` for
  `/internal/v1/claims` includes the time a claim was held open waiting for work.

Logs are JSON and carry request, job, task and attempt IDs. Those IDs are kept out of metric labels.

## Running without Docker

Python 3.12+ and a PostgreSQL database are required; Redis is optional.

```sh
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.lock && pip install --no-deps --no-build-isolation -e .

export DATABASE_URL='postgresql://user:password@127.0.0.1:5432/scheduler'
export REDIS_URL='redis://127.0.0.1:6379/0'
ROLE=api       uvicorn scheduler.control_plane.app:create_app --factory --port 8080
ROLE=scheduler uvicorn scheduler.control_plane.app:create_app --factory --port 8081
SCHEDULER_URL='http://127.0.0.1:8081' python -m scheduler.worker.runtime
```

The API applies migrations; schedulers wait for the expected schema.

## Stopping workers

`SIGTERM` and `SIGINT` make a worker drain. It immediately sends a heartbeat marked as draining, after
which no scheduler assigns it new work, not even through a claim that was already being held open. It
then finishes and reports its active tasks. An idle worker can take up to `CLAIM_WAIT_MS` to exit. If the
drain timeout passes first, the process exits and the unfinished task is recovered through its lease.

Each scheduler holds at most 2,000 claims open. Each one uses two file descriptors, so a lower process
limit reduces the maximum to `(limit - 256) / 2`: 384 claims with the usual 1,024. Compose sets 8,192.
Workers beyond the maximum poll every `POLL_INTERVAL_MS`.

## Migrations

`scheduler/persistence/migrations/` holds the only source of schema changes. Each applied file is
recorded with its SHA-256, and editing one afterwards is a fatal startup error. An advisory lock
serializes concurrent migrators. `schema.sql` is a readable snapshot, not something that is executed.
Rolling upgrades with mixed versions are not supported.
