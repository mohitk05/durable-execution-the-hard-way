# Durable Tasks

Ok, now we're ready to put it all together in a single **durable task**. As a reminder, we're working towards implementing a simple two-step workflow which represents a `chargePayment` method followed by a `sendConfirmationEmail` method.

## Setup

Apply the schema for this lesson:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

## Challenge

Your job is to make `processOrder` a real **durable task**: a function which can call other tasks as steps, wait for their results, and, if the worker dies halfway through, resume without repeating the steps that already finished.

The durable event log from the previous lessons is given. Complete the `STEP`s in [`durable_context.go`](./durable_context.go) and [`worker.go`](./worker.go), in order, and check your progress with `go test -v .`. The last two tests run a whole worker, including one that crashes mid-task. Finish by running `go run .` and `go run . -panic`. The section below explains how it all works, so open it if you get stuck. A full reference solution is in [`solutions/`](./solutions/).

<details>
<summary>Spoilers</summary>

## Invoking other tasks

So far, we've simply created tasks by calling the `CreateTask` query, which inserts a task into the database. But in this case, we want to not only invoke the task, but we also want to wait for the result of the task and create the corresponding entry in the durable event log. To accomplish this, we're going to create a custom context for each task, which provides a new method to the user, `RunTask`:

```go
type DurableContext interface {
    context.Context

    RetryCount() int64

    RunTask(ctx context.Context, taskName string, in []byte) (out []byte, err error)
}
```

To wait for the output of the task, we're simply going to poll the database for the result of the task (there are lots of ways to speed this up, for example using Postgres LISTEN/NOTIFY, but that's out of scope for these lessons).

When we dispatch a task which has `isDurable = true` set, we're going to construct this `DurableContext` and pass it into the task, instead of the regular context.

Let's implement this durable context:

```go
type DurableContextImpl struct {
    context.Context

    pool         *pgxpool.Pool
    queries      *sql.Queries
    eventLogRepo *DurableEventLogImpl

    eventId    atomic.Int64
    taskId     int64
    retryCount int64
    workerId   uuid.UUID
    queue      string
}

func (c *DurableContextImpl) RunTask(ctx context.Context, taskName string, in []byte) (out []byte, err error) {
    // start a tx
    tx, err := c.pool.Begin(ctx)

    if err != nil {
        return nil, err
    }

    defer tx.Rollback(ctx)

    // create durable event log entry
    event, err := c.eventLogRepo.CreateDurableEvent(ctx, tx, CreateDurableEventOptions{
        TaskID:          c.taskId,
        EventID:         c.eventId.Add(1),
        WorkerID:        c.workerId,
        RetryCount:      c.retryCount,
        Kind:            sql.DurableEventKindTASKSTARTED,
        Data:            in,
    })

    slog.Info("created durable event log entry for task", "task_id", c.taskId, "event_id", event.EventID)

    if err != nil {
        c.eventId.Add(-1)
        return nil, err
    }

    // create the child task
    task, err := c.queries.CreateTask(ctx, tx, sql.CreateTaskParams{
        Queue:       c.queue,
        TaskName:    taskName,
        DisplayName: taskName,
        Input:       in,
        IsDurable:   false,
    })

    if err != nil {
        c.eventId.Add(-1)
        return nil, err
    }

    // commit the tx
    err = tx.Commit(ctx)

    if err != nil {
        c.eventId.Add(-1)
        return nil, err
    }

    // wait for the child task to complete or fail
    for {
        task, err = c.queries.GetTask(ctx, c.pool, task.ID)

        if err != nil {
            return nil, err
        }

        if task.Status == sql.TaskStatusCOMPLETED || task.Status == sql.TaskStatusFAILED {
            break
        }

        time.Sleep(1 * time.Second)
    }

    if task.Status == sql.TaskStatusFAILED {
        var taskErr TaskError

        if err := json.Unmarshal(task.Output, &taskErr); err != nil {
            return nil, fmt.Errorf("child task %d failed (unparseable error output): %w", task.ID, err)
        }

        return nil, fmt.Errorf("child task %d failed: %s", task.ID, taskErr.Err)
    }

    return task.Output, nil
}
```

Next, let's update the `dispatch` method so it can case on triggering durable functions:

```go
func (w *Worker) dispatch(ctx context.Context, task *sql.Task) {
    fn, durableFn, ok := w.getFunction(task.TaskName)

    if !ok {
        _, err := w.markAsFailed(ctx, task.ID, fmt.Errorf("no function registered for name: %s", task.TaskName), false)

        if err != nil {
            slog.Error("failed to mark task as failed", "task_id", task.ID, "error", err)
        }

        return
    }

    // ... (panic-recover, timeout setup, etc.)

    var out []byte
    var err error

    if fn != nil {
        out, err = fn(fnCtx, task.Input)
    }

    if durableFn != nil {
        durableCtx := NewDurableContext(fnCtx, w.pool, w.queries, w.durableEventLog, task)
        out, err = durableFn(durableCtx, task.Input)
    }

    // ... (error/completion handling)
}
```

## Trying it out!

Let's try this out! We now have the ability to create a durable task and register it with the worker, alongside our other regular tasks:

```bash
go run .
```

You should see something like:

```
2026/05/26 10:37:52 INFO durable task enqueued
2026/05/26 10:37:53 INFO created durable event log entry for task task_id=22 event_id=1
2026/05/26 10:37:54 INFO running chargePayment task
2026/05/26 10:37:54 INFO marking task as completed task_id=23
2026/05/26 10:37:54 INFO created durable event log entry for task task_id=22 event_id=2
2026/05/26 10:37:55 INFO running sendConfirmationEmail task
2026/05/26 10:37:55 INFO marking task as completed task_id=24
2026/05/26 10:37:55 INFO marking task as completed task_id=22
```

## Simulating a panic

Now, let's ensure that our durable task is able to recover from failure by simulating a worker going down mid-execution of a durable task. We'll add an artificial `panic` if we're on the first retry of the durable task. We can simulate this by running:

```bash
go run . -panic
```

We should see:

```
2026/05/26 15:29:55 INFO durable task enqueued
2026/05/26 15:29:56 INFO running processOrder durable task function retry_count=0
2026/05/26 15:29:56 INFO created durable event log entry for task task_id=41 event_id=1
2026/05/26 15:29:56 INFO running chargePayment task
2026/05/26 15:29:56 INFO marking task as completed task_id=42
2026/05/26 15:29:57 INFO panicking halfway through processOrder retry_count=0
2026/05/26 15:29:58 INFO running processOrder durable task function retry_count=1
2026/05/26 15:29:58 INFO durable event already exists for task, returning existing event task_id=41 event_id=1
2026/05/26 15:29:58 INFO created durable event log entry for task task_id=41 event_id=2
2026/05/26 15:29:59 INFO running sendConfirmationEmail task
2026/05/26 15:29:59 INFO marking task as completed task_id=43
2026/05/26 15:29:59 INFO marking task as completed task_id=41
```

## That's it for now

These files: [durable_context.go](./durable_context.go), [durable_event_log.go](./durable_event_log.go), [worker.go](./worker.go), and the [sql files](./sql) implement a minimal, working example of a durable execution engine.

More lessons will be announced on [Twitter](https://x.com/abelanger5)!

</details>
