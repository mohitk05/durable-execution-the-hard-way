# Task queue improvements: retries, timeouts, and priorities

In our previous lesson, we set up a simple Postgres-backed task queue. In this lesson, we'll extend this task queue further with a few critical features.

## Setup

Apply the schema for this lesson:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

## Challenge

Your job is to make the task queue from the previous lesson production-worthy. By the end, a worker in [`worker.go`](./worker.go) should:

- claim higher priority tasks first,
- retry failed tasks (unless the failure is marked non-retryable), and fail tasks that exceed their execution timeout,
- send heartbeats so that tasks running on a dead worker are put back in the queue,
- fail tasks which sat in the queue for too long without being picked up,
- run all of the above in the background for as long as it's started.

`worker.go` is a skeleton with seven `STEP`s to complete, in order. Check your progress with `go test -v .`, and finish by running `go run .`. The sections below explain how it all works, so open them if you get stuck. A full reference solution is in [`solutions/worker.go`](./solutions/worker.go).

<details>
<summary>Spoilers</summary>

## Retries

One of the most important features of a task queue is being able to retry a task which has failed, in the hope that the failure is transient and that restarting the task will make it succeed. For example, perhaps the task is responsible for making an API call to a third-party service, and that service is currently down. Retrying at some point in the future will likely make that task succeed.

We need to modify our `tasks` schema to support the concept of retries. For simplicity, we'll stick with simple retries, which will requeue the task immediately upon failure. To accomplish this, we'll track a `retry_count` parameter in the tasks table. In the case of an application error, we'll simply increment the `retry_count` if we're under `max_retries`, and place this task back into the `QUEUED` state:

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> RUNNING
    RUNNING --> COMPLETED
    RUNNING --> FAILED
    RUNNING --> QUEUED: retry_count < max_retries
```

We'll update our tasks table to include this parameter:

```diff
CREATE TABLE tasks (
+   retry_count BIGINT NOT NULL DEFAULT '0',
+   max_retries BIGINT NOT NULL DEFAULT '0',
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
)
```

We'll also update the `markAsFailed` method in our worker implementation to case on retries. We still want to preserve the behavior of not retrying, in case we want to expose the concept of a non-retryable exception to the user:

```go
func (w *Worker) markAsFailed(ctx context.Context, taskId int64, err error, isRetryable bool) (*sql.Task, error) {
	errJson, err := json.Marshal(TaskError{
		Err: err.Error(),
	})

	if err != nil {
		return nil, err
	}

	return w.queries.UpdateTaskFailed(ctx, w.pool, sql.UpdateTaskFailedParams{
		ID:          taskId,
		Isretryable: isRetryable,
		Output:      errJson,
	})
}
```

We can expose non-retryable errors to the user as follows:

```go
type NonRetryableError struct {
	Err error
}

func (e NonRetryableError) Error() string {
	return e.Err.Error()
}

func (e NonRetryableError) Unwrap() error {
	return e.Err
}
```

And case on it when we get an error from the function:

```diff
out, err := fn(ctx, task.Input)

// if the task errors, mark it as errored in the database
if err != nil {
+   var nre NonRetryableError
+   isNonRetryable := errors.As(err, &nre)

+   _, err = w.markAsFailed(ctx, task.ID, err, !isNonRetryable)

    if err != nil {
        slog.Error("failed to mark task as failed", "task_id", task.ID, "error", err)
    }

    return
}
```

## Timeouts

Most task queues and workflow engines support timeouts. Let's say that your worker gets abruptly terminated while processing a task. In this case, the task might get stuck in a `RUNNING` state, with no ability to make progress or indicate to the user why it failed. Similarly, let's say there's no way to schedule a task on a worker (perhaps it belongs to a queue that no worker is listening on). We would like to fail the task in this case as well.

These correspond to two types of timeouts supported on task queues:

- The _scheduling timeout_, or how long the task can wait in the queue before being automatically marked as failed
- The _execution timeout_, or how long the task can be in a `RUNNING` state on a worker before it's marked as failed

Let's implement both in our task queue. Note that we will treat the _scheduling timeout_ as a non-retryable error, while the _execution timeout_ should be treated as a retryable error.

Implementing timeouts can be tricky business. Ideally the execution timeout would be managed by the worker which is running the function. However, if the worker abruptly crashes, there is no mechanism to recover the task which is now stuck in a `RUNNING` state. To avoid this, there are two options:

1. Periodically poll for `RUNNING` tasks which should be timed out, and update these tasks to `FAILED`. Send a cancellation signal to the worker.
2. Allow workers to manage execution timeouts, and separately track the health of the worker in the database through a periodic poll, which we'll call a `heartbeat`. If a worker has not heartbeat in a set amount of time, fail the tasks which belong to that worker, as we can assume it is offline. Fail any tasks which belong to an inactive worker. In some engines, heartbeats can also be implemented on a _per-task_ basis.

The second option has an added benefit: it allows us to reassign a task _immediately_ when the worker becomes inactive. Since durable execution engines are designed to handle long-running workflows (minutes, hours and even days), this will become a critical feature. As a result, we'll be implementing the second option for execution timeouts.

Note that since the scheduling timeout implies that the worker has not picked up the task, we must implement the scheduling timeout via a polling mechanism which moves tasks from `QUEUED` to `FAILED`; there's no way to shift that responsibility to the `dispatch` method on the worker.

### Execution timeouts and worker heartbeats

We'll implement this in two parts: first, we'll add the execution timeout management to the worker process itself, and second, we'll add worker heartbeats to resolve the case of an abruptly terminated worker. Let's add a `timeout` field to the schema, represented as a `BIGINT` nanosecond count, which corresponds nicely to Go's int64 `time.Time` default:

```diff
CREATE TABLE tasks (
+   timeout_nano BIGINT,
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);
```

The execution timeout will simply be implemented using Go's `context.WithTimeout` class. We will rely on users to handle context cancellation, which is widely supported in Go's ecosystem. After a task times out, it will call our `markAsFailed` method from above with an error messaging indicating it timed out. Here are the changes to the `dispatch` method:

```go
// initialize a new context for the function with a timeout value
var (
    fnCtx  context.Context
    cancel context.CancelFunc
)

if task.TimeoutNano.Valid {
    fnCtx, cancel = context.WithTimeout(ctx, time.Duration(task.TimeoutNano.Int64))
} else {
    fnCtx, cancel = context.WithCancel(ctx)
}

defer cancel()

// we must track cancellations in a separate goroutine, since the function may not return immediately when the
// function is cancelled
go func() {
    <-fnCtx.Done()

    if errors.Is(fnCtx.Err(), context.DeadlineExceeded) {
        slog.Error("task timed out", "task_id", task.ID)

        _, err := w.markAsFailed(ctx, task.ID, fmt.Errorf("task timed out after %d nanoseconds", task.TimeoutNano.Int64), true)

        if err != nil {
            slog.Error("failed to mark task as failed after timeout", "task_id", task.ID, "error", err)
        }
    }
}()
```

To implement worker heartbeats, we're going to add a `workers` table to the database:

```sql
CREATE TABLE workers (
    id UUID DEFAULT gen_random_uuid(),
    display_name TEXT NOT NULL,
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT v1_worker_pkey PRIMARY KEY (id)
);

CREATE INDEX workers_heartbeat_idx ON workers (last_heartbeat_at);
```

We'll then create a new goroutine to periodically update the `last_heartbeat_at` field on our worker:

```go
func (w *Worker) runWorkerHeartbeat(ctx context.Context) error {
	heartbeatTicker := time.NewTicker(4 * time.Second)
	defer heartbeatTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-heartbeatTicker.C:
			_, err := w.queries.UpdateWorkerHeartbeat(ctx, w.pool, w.id)

			if err != nil {
				slog.Error("failed to update worker heartbeat", "worker_id", w.id, "error", err)
			}
		}
	}
}
```

Finally, we'll create a goroutine to periodically clean up inactive workers. Let's start by adding a `worker_id` field to the tasks table:

```diff
CREATE TABLE tasks (
+   worker_id UUID,
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);

+ CREATE INDEX tasks_worker_id_idx ON tasks (worker_id, status, id);
```

We're going to use our `FOR UPDATE SKIP LOCKED` trick here to avoid selecting workers which are either updating or being cleaned up by a different worker. Here's the query:

```sql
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
    t.id
FROM
    tasks t
JOIN
    stale_workers sw ON t.worker_id = sw.id
WHERE
    t.status = 'RUNNING'
ORDER BY t.id ASC
FOR UPDATE SKIP LOCKED;
```

And the corresponding Go method:

```go
func (w *Worker) runStaleWorkerReassignment(ctx context.Context) error {
	staleWorkerTicker := time.NewTicker(5 * time.Second)
	defer staleWorkerTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-staleWorkerTicker.C:
			tx, err := w.pool.Begin(ctx)

			if err != nil {
				slog.Error("failed to begin transaction for reassigning stale worker tasks", "error", err)
				continue
			}

			defer tx.Rollback(ctx)

			tasks, err := w.queries.PollTasksOnInactiveWorkers(ctx, tx, INACTIVITY_THRESHOLD_SECONDS)

			if err != nil {
				slog.Error("failed to poll for tasks on inactive workers", "error", err)
				continue
			}

			for _, task := range tasks {
				_, err := w.queries.ReassignTask(ctx, tx, task)

				if err != nil {
					slog.Error("failed to reassign task from inactive worker", "task_id", task, "error", err)
					continue
				}

				slog.Info("reassigned task from inactive worker", "task_id", task)
			}

			err = tx.Commit(ctx)

			if err != nil {
				slog.Error("failed to commit transaction for reassigning stale worker tasks", "error", err)
				continue
			}
		}
	}
}
```

### Scheduling timeouts

Next, let's implement scheduling timeouts. As I mentioned above, we must poll the `QUEUED` tasks to figure out which ones have been stuck in the queue for too long and have not been assigned to a worker. Let's start by adding a field to the `tasks` table:

```diff
CREATE TABLE tasks (
+   schedule_timeout_at TIMESTAMPTZ,
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);

+ CREATE INDEX tasks_schedule_timeout_at_idx ON tasks (status, schedule_timeout_at, id);
```

We also need a query to fail a task that is still `QUEUED`. `UpdateTaskFailed` only applies to `RUNNING` tasks, since it handles failures of tasks that a worker was executing:

```sql
-- name: UpdateQueuedTaskFailed :one
UPDATE
    tasks
SET
    status = 'FAILED',
    output = @output::jsonb
WHERE
    id = @id
    AND status = 'QUEUED'
RETURNING *;
```

Next, let's update the worker so that we periodically poll for tasks which hit their scheduling timeout:

```go
func (w *Worker) runSchedulingTimeout(ctx context.Context) error {
	scheduleTimeoutTicker := time.NewTicker(5 * time.Second)
	defer scheduleTimeoutTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-scheduleTimeoutTicker.C:
			tx, err := w.pool.Begin(ctx)

			if err != nil {
				slog.Error("failed to begin transaction for scheduling task timeouts", "error", err)
				continue
			}

			defer tx.Rollback(ctx)

			tasks, err := w.queries.PollTasksPastScheduleTimeout(ctx, tx)

			if err != nil {
				slog.Error("failed to poll for tasks past schedule timeout", "error", err)
				continue
			}

			errJson, err := json.Marshal(TaskError{
				Err: "task was not picked up by a worker within the scheduled time limit",
			})

			if err != nil {
				slog.Error("failed to marshal task error for tasks past schedule timeout", "error", err)
				continue
			}

			for _, task := range tasks {
				_, err := w.queries.UpdateQueuedTaskFailed(ctx, tx, sql.UpdateQueuedTaskFailedParams{
					ID:     task,
					Output: errJson,
				})

				if err != nil {
					slog.Error("failed to fail task past schedule timeout", "task_id", task, "error", err)
					continue
				}

				slog.Info("failed task past schedule timeout", "task_id", task)
			}

			err = tx.Commit(ctx)

			if err != nil {
				slog.Error("failed to commit transaction for scheduling task timeouts", "error", err)
				continue
			}
		}
	}
}
```

## Priorities

As an added bonus, many queues have the concept of priorities baked in: a task with a higher priority gets to "skip the queue" ahead of all tasks with a lower priority. This is arbitrary to implement in a Postgres-backed queue, as it simply involves a small change to the polling query which pulls tasks off the queue (and the corresponding index).

We'll add a `priority` column to the tasks table, and update the indexes which support our polling queries to include it:

```diff
CREATE TABLE tasks (
+   priority INT NOT NULL DEFAULT 0,
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);

- CREATE INDEX tasks_query_idx ON tasks (queue, status, id);
- CREATE INDEX tasks_worker_id_idx ON tasks (worker_id, status, id);
- CREATE INDEX tasks_schedule_timeout_at_idx ON tasks (status, schedule_timeout_at, id);
+ CREATE INDEX tasks_query_idx ON tasks (queue, status, priority DESC, id);
+ CREATE INDEX tasks_worker_id_idx ON tasks (worker_id, status, priority DESC, id);
+ CREATE INDEX tasks_schedule_timeout_at_idx ON tasks (status, schedule_timeout_at, priority DESC, id);
```

And we can simply update the polling query to use this priority in our `ORDER BY` statement:

```sql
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
```

We also need to apply the same `ORDER BY` change to the other locking queries which run alongside `PollTasks`:

```diff
-- name: PollTasksOnInactiveWorkers :many
...
JOIN
    stale_workers sw ON t.worker_id = sw.id
WHERE
    t.status = 'RUNNING'
- ORDER BY t.id ASC
+ ORDER BY t.priority DESC, t.id ASC
FOR UPDATE SKIP LOCKED;

-- name: PollTasksPastScheduleTimeout :many
SELECT id FROM tasks
WHERE status = 'QUEUED' AND schedule_timeout_at < CURRENT_TIMESTAMP
- ORDER BY id ASC
+ ORDER BY priority DESC, id ASC
FOR UPDATE SKIP LOCKED;
```

**Note:** it's critical that we update all queries which utilize locking to use the same `ORDER BY`, which avoids deadlocks.

That's it! We now have a task queue with a reasonable feature set: concurrency limits, retries, timeouts and priorities.

## Running the demo

The `main.go` file runs different scenarios to test priority, retries, scheduling timeouts and reassignments. After running it:

```bash
go run .
```

You'll see the output of tests for each of these scenarios (it can take a few minutes to run).

</details>
