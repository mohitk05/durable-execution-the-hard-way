-- name: CreateTask :one
INSERT INTO tasks (
    queue,
    task_name,
    display_name,
    input
) VALUES ($1, $2, $3, $4)
RETURNING *;

-- name: PollTasks :many
WITH tasks_to_dequeue AS (
    SELECT
        *
    FROM
        tasks t
    WHERE
        t.queue = $1
        AND t.status = 'QUEUED'
    ORDER BY t.id ASC
    LIMIT 
        COALESCE(sqlc.narg('limit')::integer, 100)
    FOR UPDATE SKIP LOCKED
)
UPDATE
    tasks t
SET
    status = 'RUNNING'
FROM
    tasks_to_dequeue td
WHERE
    t.id = td.id
RETURNING t.*;

-- name: MarkTaskFinalized :one
UPDATE
    tasks
SET
    status = $2,
    output = $3
WHERE
    id = $1
    AND status = 'RUNNING'
RETURNING *;