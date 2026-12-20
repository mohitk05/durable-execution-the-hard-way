# The durable event log

We now have a simple task queue which supports worker concurrency limits, timeouts, retries, and priorities! We're now going to start putting together the components which allow us to write _durable tasks_.

## Setup

Apply the schema for this lesson:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

## Challenge

Your job is to build the **durable event log**: the record of every action a durable task has taken, so that a retried task can tell what it has already done. By the end, `CreateDurableEvent` should append an event to a task's log, but only when the caller is still the live instance of that task (the right retry count, on the right worker, with nobody else writing at the same time). Asking for an event that already exists must return the existing event instead of creating a duplicate.

`durable_event_log.go` is a skeleton with three `STEP`s to complete, in order. Check your progress with `go test -v .`, and finish by running `go run .`. The section below explains how it all works, so open it if you get stuck. A full reference solution is in [`solutions/durable_event_log.go`](./solutions/durable_event_log.go).

<details>
<summary>Spoilers</summary>

## What are durable tasks?

Durable tasks are tasks which automatically checkpoint their state as they make progress. This checkpointing mechanism is implemented by preserving a full history of every action that they've taken during their lifecycle. When a worker abruptly crashes, rather than replaying the task from the beginning, we can simply pick up where we left off.

<video autoplay muted loop playsinline>
    <source src="durable_execution.mp4" type="video/mp4">
    Your browser does not support the video tag.
</video>
   
As we build out the components of our durable execution engine, we're going to work towards rewriting this simple two-step function as a durable task:

```go
func ProcessOrder(ctx context.Context, orderID string) error {
    // Step 1: Charge payment
    if err := chargePayment(ctx, orderID); err != nil {
        return fmt.Errorf("failed to charge payment: %w", err)
    }

    // Step 2: Send confirmation email
    if err := sendConfirmationEmail(ctx, orderID); err != nil {
        return fmt.Errorf("failed to send email: %w", err)
    }

    return nil
}
```

## Introducing the durable event log

The simplest way to implement checkpointing is using an _event log_. This is a linear history of every action that has occurred within a function. Let's take the following function as an example:

```go
func exampleFunc() {
    println(0); // event A
    println(1); // event B
    println(2); // event C
}
```

Let's say that we magically stored the events `A`, `B`, and `C` when we ran this function. This would correspond to the event history:

```mermaid
flowchart LR
    A --> B --> C
```

Now, let's say that we ran this function and the worker was forcefully terminated after `println(1);`, on event B. We have a partial event history:

```mermaid
flowchart LR
    A --> B
```

Let's say that we can query this event log before we execute a given command, and skip the command if it has already executed. Then, if we retried this function with this event history, it would simply call `println(2);`, and we would have a complete event history.

This is what is means for a task or function to be _durable_: it is able to resume from exactly where it left off.

## Critical assumptions

In order for this event log to work properly, the log must be _append-only_ under normal execution. While resetting the event log is a possibility, it involves losing the history of all prior execution, thus losing any durability guarantees for that task (more on this later).

To ensure that this event log is append-only, we need to guarantee that the _event history is the same between retries of a given task_ (while it would be great if we could magically "jump" to a specific part of the code in a function, that isn't practical as it would involve deep modifications to the language's runtime).

For a concrete example, if I rewrote my function in between retries to look like this:

```diff
func exampleFunc() {
    println(0); // event A
+   println("new code"); // event ?
    println(1);
    println(2);
}
```

My event history would be useless! I would be able to preserve function execution up to event A, but I would lose all durability guarantees after event A. My options are either to throw an error or to clear the event history from where we detected the change in the event history.

Requiring that the event history is the same between retries is known as _determinism_, and we'll call the violation of determinism a `NonDeterminismErr` (the subject of the next lesson).

_Note that the event history can be different between different instances of a task or function, but must be the same between retries of the same instance of a task. Don't conflate the determinism of the task definition with the determinism of the event history._

## Making this work practically

So how do we ensure that we can track the events as a durable task makes progress? We need to wrap each piece of code that a durable task calls in a function. Workflow engines have different names for these pieces of code: steps, activities, etc. We will simply call them _tasks_, so that we can re-use our task queue that we previously built.

At a high level, we'll sketch this out as follows:

```go
func printNum(i int) func() {
    return func() {
        println(i)
    }
}

func exampleFunc() {
    RunTask(printNum(0))
    RunTask(printNum(1))
    RunTask(printNum(2))
}
```

Each time we call `RunTask`, we're simply going to check whether we have an entry in the event history, and if we do, we'll return the previous output of the task. If we don't, we'll actually invoke the closure returned by `printNum`.

Effectively, this means that each bit of code that gets called in a durable task needs to be wrapped in a separate function which queries the event history.

## Initial implementation

Let's recap the requirements:

1. We need to store an event log for every durable task which stores whether a task has been run, and also stores the output of the task
2. This event log cannot be different between retries of the same task; if it is modified, it is a user error and should be reported as such. We will call this type of error `NonDeterminismErr`
3. We need to implement a wrapper function `RunTask`, which performs the event history reads and writes when a task executes.

In this lesson, we'll focus on building out the underlying data structure and event log, and we'll implement the wrapper in the next section.

Let's create a new table to store events in the event log:

```sql
CREATE TYPE durable_event_kind AS ENUM ('TASK_STARTED');

CREATE TABLE durable_events (
    task_id BIGINT NOT NULL,
    event_id BIGINT NOT NULL,
    kind durable_event_kind NOT NULL,
    CONSTRAINT v1_durable_event_pkey PRIMARY KEY (task_id, event_id)
);
```

Let's also make some updates to our `tasks` table to track durable tasks:

```diff
CREATE TABLE tasks (
+   is_durable BOOLEAN NOT NULL DEFAULT 'false',
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);
```

Next, let's write a set of queries for creating and reading these events. Our insert query is going to be slightly more complicated than a typical `INSERT` query. We'd like to ensure that no other concurrent processes can insert or update events, and that we can only insert an event into a running task on a given worker. This protects us against edge cases where an inactive worker is still writing events to the table. We're going to identify an instance of a durable task on a worker by `(task_id, retry_count, worker_id)`. If our task instance does not correspond to the correct `retry_count` or `worker_id`, we cannot write the event. We'll acquire a lock on the given task using `FOR UPDATE`, and if we cannot acquire the lock, we'll abort the transaction.

```sql
-- name: AcquireDurableTaskEventLog :one
-- Returns 0 rows if a different process holds the lock or we're not on the latest instance of the task
SELECT
    *
FROM
    tasks
WHERE
    id = $1
    AND retry_count = $2
    AND worker_id = $3
    AND status = 'RUNNING'
FOR UPDATE SKIP LOCKED;
```

Let's also write a query which inserts into the durable events table:

```sql
-- name: CreateDurableTaskEvent :one
INSERT INTO durable_events (
    task_id,
    event_id,
    kind
) VALUES ($1, $2, $3)
RETURNING *;
```

Now we can write the method `CreateDurableEvent`. Note that the caller is responsible for providing the transaction (this will become relevant in later lessons).

```go
func (r *DurableEventLogImpl) CreateDurableEvent(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) (*sql.DurableEvent, error) {
	// acquire a lock on the durable task
	_, err := r.queries.AcquireDurableTaskEventLog(ctx, tx, sql.AcquireDurableTaskEventLogParams{
		Taskid:     options.TaskID,
		Retrycount: options.RetryCount,
		Workerid:   options.WorkerID,
	})

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			slog.Info("no durable task found to acquire lock for creating durable event", "task_id", options.TaskID, "retry_count", options.RetryCount)
			return nil, ErrDurableTaskNotAcquired
		}

		slog.Error("failed to acquire lock on durable task for creating durable event", "error", err)
		return nil, err
	}

	existingEvent, err := r.queries.GetDurableTaskEvent(ctx, tx, sql.GetDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
	})

	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		slog.Error("failed to get durable task event for creating durable event", "error", err)
		return nil, err
	} else if existingEvent != nil && !errors.Is(err, pgx.ErrNoRows) {
		slog.Info("durable event already exists for task, returning existing event", "task_id", options.TaskID, "event_id", options.EventID)
		return existingEvent, nil
	}

	createdEvent, err := r.queries.CreateDurableTaskEvent(ctx, tx, sql.CreateDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
		Kind:    options.Kind,
	})

	if err != nil {
		slog.Error("failed to create durable event for task", "error", err)
		return nil, err
	}

	return createdEvent, nil
}
```

## Running the demo

We'd like to illustrate that multiple calls to `CreateDurableEvent` will avoid recreating these events, and will simply return the existing event. The `main.go` file simulates creating a durable task and running it on a worker, and then calls `CreateDurableEvent`. Let's try to run it:

```sh
go run .
```

You should see an output resembling the following:

```
2026/05/08 15:57:34 INFO running first execution, durable events will be created
2026/05/08 15:57:34 INFO first execution completed, durable events created
2026/05/08 15:57:34 INFO running second execution, existing durable events will be used
2026/05/08 15:57:34 INFO durable event already exists for task, returning existing event task_id=10 event_id=0
2026/05/08 15:57:34 INFO durable event already exists for task, returning existing event task_id=10 event_id=1
2026/05/08 15:57:34 INFO second execution completed, existing durable events were used
```

</details>
