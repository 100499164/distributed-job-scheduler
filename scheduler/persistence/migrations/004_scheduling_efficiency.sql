-- Fair ordering used to aggregate the attempt history of every active job on every claim.
ALTER TABLE jobs ADD COLUMN last_assigned_at TIMESTAMPTZ;
UPDATE jobs j SET last_assigned_at = history.assigned_at
FROM (
    SELECT t.job_id, max(a.assigned_at) AS assigned_at
    FROM tasks t JOIN task_attempts a ON a.task_id = t.id
    GROUP BY t.job_id
) history
WHERE history.job_id = j.id;

CREATE INDEX jobs_fair_order ON jobs(last_assigned_at NULLS FIRST, created_at, id)
    WHERE status IN ('QUEUED', 'RUNNING');

-- This index also satisfied the per-job ordering, so the planner could pick it and filter through
-- other jobs' tasks. tasks_eligible_per_job covers every remaining query.
DROP INDEX tasks_eligible;

-- The reduced result is written once, by the transaction that completes the job.
ALTER TABLE jobs ADD COLUMN result JSONB;
UPDATE jobs j SET result = CASE j.operation
    WHEN 'PRIME_COUNT' THEN jsonb_build_object('totalPrimeCount', reduced.primes)
    WHEN 'RANGE_SUM' THEN jsonb_build_object('totalSum', reduced.total)
    ELSE jsonb_build_object(
        'samples', reduced.samples,
        'insideCircle', reduced.inside,
        'piEstimate', 4 * reduced.inside::float8 / reduced.samples::float8
    )
END
FROM (
    SELECT t.job_id,
        sum((a.result->>'primeCount')::numeric) AS primes,
        sum((a.result->>'rangeSum')::numeric) AS total,
        sum((a.result->>'samples')::numeric) AS samples,
        sum((a.result->>'insideCircle')::numeric) AS inside
    FROM tasks t JOIN task_attempts a ON a.task_id = t.id AND a.status = 'SUCCEEDED'
    GROUP BY t.job_id
) reduced
WHERE reduced.job_id = j.id AND j.status = 'COMPLETED';

ALTER TABLE jobs ADD CONSTRAINT jobs_result CHECK ((status = 'COMPLETED') = (result IS NOT NULL));
