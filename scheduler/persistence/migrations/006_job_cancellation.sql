ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED'));
ALTER TABLE jobs DROP CONSTRAINT jobs_terminal_time;
ALTER TABLE jobs ADD CONSTRAINT jobs_terminal_time
    CHECK ((status IN ('COMPLETED', 'FAILED', 'CANCELLED')) = (finished_at IS NOT NULL));
-- A job may be cancelled before it starts.
ALTER TABLE jobs DROP CONSTRAINT jobs_start_time;
ALTER TABLE jobs ADD CONSTRAINT jobs_start_time
    CHECK (status = 'CANCELLED' OR (status = 'QUEUED') = (started_at IS NULL));

-- Cancelling only changes the job row. Its open tasks are closed later, and this marks who is left.
ALTER TABLE jobs ADD COLUMN cleanup_pending BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE jobs ADD CONSTRAINT jobs_cleanup CHECK (NOT cleanup_pending OR status = 'CANCELLED');
CREATE INDEX jobs_cleanup_pending ON jobs(id) WHERE cleanup_pending;

ALTER TABLE tasks DROP CONSTRAINT tasks_status_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_status_check
    CHECK (status IN ('QUEUED', 'ASSIGNED', 'RUNNING', 'RETRY_WAIT', 'COMPLETED', 'FAILED', 'CANCELLED'));
ALTER TABLE tasks DROP CONSTRAINT tasks_terminal_time;
ALTER TABLE tasks ADD CONSTRAINT tasks_terminal_time
    CHECK ((status IN ('COMPLETED', 'FAILED', 'CANCELLED')) = (finished_at IS NOT NULL));
ALTER TABLE tasks DROP CONSTRAINT tasks_reserved_before_execution;
ALTER TABLE tasks ADD CONSTRAINT tasks_reserved_before_execution
    CHECK (status = 'CANCELLED' OR (status = 'QUEUED') = (attempt_count = 0));

ALTER TABLE task_attempts DROP CONSTRAINT task_attempts_status_check;
ALTER TABLE task_attempts ADD CONSTRAINT task_attempts_status_check
    CHECK (status IN ('ASSIGNED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'EXPIRED', 'CANCELLED'));
ALTER TABLE task_attempts DROP CONSTRAINT attempts_terminal_time;
ALTER TABLE task_attempts ADD CONSTRAINT attempts_terminal_time
    CHECK ((status IN ('SUCCEEDED', 'FAILED', 'EXPIRED', 'CANCELLED')) = (finished_at IS NOT NULL));
