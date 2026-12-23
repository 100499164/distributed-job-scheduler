# API

The public API listens on `http://127.0.0.1:8080`. Fields use camelCase and unknown fields are rejected.

## Submitting a job

`POST /v1/jobs` requires an `Idempotency-Key` header. Repeating a request with the same key and body
returns the original job; the same key with a different body returns `409 IDEMPOTENCY_CONFLICT`.

```json
{
  "name": "prime-example",
  "taskCount": 32,
  "payload": {"operation": "PRIME_COUNT", "fromInclusive": 2, "toExclusive": 1000000},
  "maxRetries": 3
}
```

| Operation        | Payload                         | Partitioning                      | Result                                  |
| ---------------- | ------------------------------- | --------------------------------- | --------------------------------------- |
| `PRIME_COUNT`    | `fromInclusive`, `toExclusive`  | Integer ranges                    | `totalPrimeCount`                       |
| `RANGE_SUM`      | `fromInclusive`, `toExclusive`  | Integer ranges                    | `totalSum`                              |
| `MONTE_CARLO_PI` | `samples`, `seed`               | Sample batches with derived seeds | `samples`, `insideCircle`, `piEstimate` |

Ranges are half-open and split evenly, without gaps, overlaps or empty partitions. Monte Carlo is
deterministic for a given seed and task count.

## Cancelling a job

`POST /v1/jobs/{id}/cancel` returns the cancelled job. Repeating it is harmless. A job that already
completed or failed returns `409 JOB_FINISHED`, and its result stands.

The job is `CANCELLED` as soon as the request returns: no more of its tasks are assigned and no later
result is accepted. Its open tasks change to `CANCELLED` shortly afterwards. Tasks that had already
completed keep their results, but the job itself has none.

Submitting again with the same `Idempotency-Key` returns the cancelled job. Use a new key to run it again.

## Reading state

```text
GET /v1/jobs?status=RUNNING&limit=50
GET /v1/jobs/{id}
GET /v1/jobs/{id}/tasks
GET /v1/tasks/{id}
GET /v1/tasks/{id}/attempts
GET /v1/workers
GET /v1/workers/{id}
```

Lists return `items` and an opaque `nextCursor`. The attempts of a task show its retries, expirations
and the worker behind each one.
