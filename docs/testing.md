# Chaos testing

The other tests check failures somebody thought of, mostly one at a time. The chaos test looks for the
combinations nobody wrote down: a frozen worker while a scheduler restarts and a response gets lost.

```text
seed ─> plan (requests + faults) ─> real processes ─> what the clients saw ─┐
                                          └────────> final state ───────────┴─> checker
```

A run starts an API, two schedulers, four workers, PostgreSQL and Redis. Four clients submit, resubmit,
cancel and read 40 jobs for 30 s while faults overlap. Then every fault is repaired and the system has
60 s to finish all the work.

Workers run the real code, but each task mostly waits (up to 3 s) before a small computation. Otherwise
the same seed would mean a different test on a slow machine.

```sh
python -m pytest tests/chaos                                          # one fixed seed
python -m tests.chaos.runner --seed 7                                 # any other
python -m tests.chaos.runner --replay verification/chaos/7/plan.json  # the same plan again
python -m pytest tests/chaos -m mutants                               # is the test any good?
```

Each run leaves its plan, client history, final state, process logs and report in `verification/chaos/`.

## Faults

| Where               | What happens                                                                     |
| ------------------- | -------------------------------------------------------------------------------- |
| Workers             | Killed, asked to stop, or frozen for longer than their lease                     |
| Schedulers          | Killed and restarted, or frozen                                                  |
| Network (by proxy)  | Delays, lost responses, repeated requests, partitions                            |
| Redis               | Emptied, frozen or stopped                                                       |
| PostgreSQL          | Every connection cut, or the server frozen                                       |

A partition holds requests instead of refusing them. When it heals they arrive long after their sender
gave up, which is how results of expired attempts reach a scheduler.

## What is checked

From the client history and the final state, by [code](../tests/chaos/checker.py) that shares nothing
with the scheduler:

- An acknowledged job never disappears, and an idempotency key always names the same job.
- A read never shows an older state than one that finished before it started. Terminal states never change.
- Results match an independent calculation. For Monte Carlo, only the sample count is exact.
- A confirmed cancellation holds, and a job reported as finished is never cancelled later.
- A job fails only after one of its tasks has used all its attempts.
- Once the faults are repaired, all jobs finish, all slots are free and both schedulers are ready.

The [stored invariants](../tests/invariants.py) are also checked about five times per second during the
chaos, and any internal error (500) fails the run. A run with too few expired attempts, lost responses or
finished jobs fails as well, because it would prove nothing.

## Testing the test

[Four schedulers are broken on purpose](../tests/chaos/mutants.py), and the test must notice each one:

| Bug                                              | Noticed because                                    |
| ------------------------------------------------ | -------------------------------------------------- |
| Results of expired attempts are accepted         | A finished task is still running on another worker |
| Results are recorded after a cancellation        | A success is dated after the cancellation          |
| A repeated completion counts twice               | Job counters disagree with its tasks               |
| Attempts of lost workers are never recovered     | Their jobs never finish                            |

The first one escaped at first: plans had a single partition, which rarely coincides with a task that is
running again elsewhere. Even now a single seed is not enough: of eight, six caught the first bug and three
the second. This check tries up to eight and stops at the first that notices.

PostgreSQL stops some variants of these bugs by itself. A second success for a task violates a unique
index, and a cancelled job cannot return to `RUNNING` while it has open tasks.

## Limits

- A seed repeats the requests and faults, not how the operating system interleaves the processes. A
  failure may need several replays to show again.
- Passing is evidence, not proof. Seeds explore a small part of what can happen.
- All processes share one machine and clock. Disk failures and PostgreSQL failover are not covered.
