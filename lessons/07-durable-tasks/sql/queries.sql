-- name: CreateTask :one
INSERT INTO tasks (
    queue,
    task_name,
    display_name,
    input,
    retry_count,
    max_retries,
    timeout_nano,
    schedule_timeout_at,
    priority,
    is_durable
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
RETURNING *;


-- name: GetTask :one
SELECT * FROM tasks WHERE id = $1;

-- name: PollTasks :many
WITH tasks_to_dequeue AS (
    SELECT
        *
    FROM
        tasks t
    WHERE
        t.queue = $1
        AND t.status = 'QUEUED'
    ORDER BY t.priority DESC, t.id ASC
    LIMIT 
        COALESCE(sqlc.narg('limit')::integer, 100)
    FOR UPDATE SKIP LOCKED
)
UPDATE
    tasks t
SET
    status = 'RUNNING',
    worker_id = $2
FROM
    tasks_to_dequeue td
WHERE
    t.id = td.id
RETURNING t.*;

-- name: UpdateTaskCompleted :one
UPDATE
    tasks
SET
    status = 'COMPLETED',
    output = $2
WHERE
    id = $1
    AND status = 'RUNNING'
RETURNING *;

-- name: UpdateTaskFailed :one
UPDATE
    tasks
SET
    -- If we have not saturated retries, we want to put the task back in the queue so it can be retried
    status = CASE WHEN @isRetryable::boolean AND retry_count < max_retries THEN 'QUEUED'::task_status ELSE 'FAILED'::task_status END,
    retry_count = CASE WHEN @isRetryable::boolean AND retry_count < max_retries THEN retry_count + 1 ELSE retry_count END,
    output = @output::jsonb
WHERE
    id = @id
    AND status = 'RUNNING'
RETURNING *;

-- name: CreateWorker :one
INSERT INTO workers (
    display_name
) VALUES ($1)
RETURNING *;

-- name: UpdateWorkerHeartbeat :one
UPDATE
    workers
SET
    last_heartbeat_at = CURRENT_TIMESTAMP
WHERE
    id = $1
RETURNING *;

-- name: PollTasksOnInactiveWorkers :many
-- Cleans up tasks on workers which have not heartbeat within the given threshold, and returns tasks
-- which need to be retried as a result of the cleanup.
WITH stale_workers AS (
    SELECT
        *
    FROM
        workers
    WHERE
        last_heartbeat_at < (CURRENT_TIMESTAMP - (@inactivityThresholdSeconds::bigint || ' seconds')::interval)
    ORDER BY last_heartbeat_at, id ASC
    FOR UPDATE SKIP LOCKED
)
SELECT
    t.id, t.is_durable
FROM
    tasks t
JOIN
    stale_workers sw ON t.worker_id = sw.id
WHERE
    t.status = 'RUNNING'
ORDER BY t.priority DESC, t.id ASC
FOR UPDATE SKIP LOCKED;

-- name: ReassignTask :one
UPDATE
    tasks
SET
    status = 'QUEUED',
    worker_id = NULL
WHERE
    id = $1
RETURNING *;

-- name: PollTasksPastScheduleTimeout :many
SELECT
    id
FROM
    tasks
WHERE
    status = 'QUEUED'
    AND schedule_timeout_at < CURRENT_TIMESTAMP
ORDER BY priority DESC, id ASC
FOR UPDATE SKIP LOCKED;

-- name: AcquireDurableTaskEventLog :one
-- Returns 0 rows if a different process holds the lock or we're not on the latest instance of the task
SELECT
    *
FROM
    tasks
WHERE
    id = @taskId
    AND retry_count = @retryCount::bigint
    AND worker_id = @workerId::uuid
    AND status = 'RUNNING'
FOR UPDATE SKIP LOCKED;

-- name: GetDurableTaskEvent :one
SELECT
    *
FROM
    durable_events
WHERE
    task_id = $1
    AND event_id = $2;

-- name: CreateDurableTaskEvent :one
INSERT INTO durable_events (
    task_id,
    event_id,
    kind,
    key
) VALUES ($1, $2, $3, $4)
RETURNING *;

-- name: SetDurableEventChildTaskID :exec
UPDATE
    durable_events
SET
    child_task_id = @childTaskId::bigint
WHERE
    task_id = @taskId::bigint
    AND event_id = @eventId::bigint;