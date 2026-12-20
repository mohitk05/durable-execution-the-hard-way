# A simple Postgres-backed task queue

## Setup

Apply the schema for this lesson:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

## Motivation

The motivation for durable execution is to orchestrate complex workflows which involve many steps, which we'll call _tasks_. As a result, a foundational layer for a durable execution engine is a robust _task queue_. We will be implementing this task queue in Postgres for durability and full transactional safety, though you could in theory use a separate queuing system to dispatch and run tasks through a queue.

## Challenge

Your job is to build the **worker** in [`worker.go`](./worker.go): the process that pulls tasks off a Postgres-backed queue, runs them, and records what happened. By the end, a task inserted into the `tasks` table should be picked up and executed by a worker, and its outcome stored in the database, even if the task fails or panics, and without one slow task holding up the rest.

`worker.go` is a skeleton with five `STEP`s to complete, in order. Check your progress with `go test -v .`, and finish by running `go run .`. The section below explains how it all works, so open it if you get stuck. A full reference solution is in [`solutions/worker.go`](./solutions/worker.go).

<details>
<summary>Spoilers</summary>

## Concepts

There are three primary concepts when designing a task queue:

1. **Task**: a function that you'd like to execute.
2. **Broker**: the system that enqueues and dequeues tasks in the queue. In this case, we are using Postgres as the broker.
3. **Worker**: the process where tasks execute.

Task queues are typically distributed, which means that tasks are sent to many different workers all listening to the same queue:

```mermaid
graph LR
    P[Producer] -->|enqueue| Q[(Postgres Queue)]
    Q -->|dequeue| W1[Worker 1]
    Q -->|dequeue| W2[Worker 2]
    Q -->|dequeue| W3[Worker 3]
```

## The tasks table

We're going to start by creating a new Postgres table to represent tasks that we'd like to run on workers. We'll start with a minimal schema definition (we will add several fields later, including priority, timeouts, and retries).

```sql
CREATE TYPE task_status AS ENUM ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED');

CREATE TABLE tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    queue TEXT NOT NULL,
    task_name TEXT NOT NULL,
    display_name TEXT NOT NULL,
    input JSONB NOT NULL,
    output JSONB,
    status task_status NOT NULL DEFAULT 'QUEUED',
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);

CREATE INDEX tasks_query_idx ON tasks (queue, status, id);
```

Some notable fields are:

- `id`: an auto-incremented primary key. We prefer this over UUID for performance reasons, though [the differences are small](https://www.cybertec-postgresql.com/en/uuid-serial-or-identity-columns-for-postgresql-auto-generated-primary-keys)
- `queue`: the name of the queue, used for separating different groups of tasks into different queues
- `task_name`: the name of the function you'd like to execute on the worker.
- `input`: the input to the task, stored as a Postgres `jsonb` column to support many types of inputs
- `output`: the eventual output of the task, or an error object if the task fails.

Let's apply this schema to our Postgres instance:

```
psql $DATABASE_URL -f sql/schema.sql
```

## Enqueuing tasks

To enqueue tasks, we will simply `INSERT` into this table, for example:

```sql
INSERT INTO tasks (
    queue,
    task_name,
    display_name,
    input
) VALUES (
    'default',
    'example_task',
    'example_task',
    '{}'
)
RETURNING *;
```

## Dequeueing tasks

To dequeue tasks, we'll use the handy Postgres syntax `FOR UPDATE SKIP LOCKED`. This allows us to skip selecting rows which are currently selected by a different transaction. This is particularly useful for querying items in a queue, so that you can horizontally scale workers which simultaneously query the database. Our dequeue query looks like:

```sql
WITH tasks_to_dequeue AS (
    SELECT
        *
    FROM
        tasks
    WHERE
        queue = 'default'
        AND status = 'QUEUED'
    ORDER BY id ASC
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
```

If you're not familiar, the clause `tasks_to_dequeue` is a [common table expression (CTE)](https://www.postgresql.org/docs/current/queries-with.html), and in this case is simply a convenient way to write the query.

## Finalizing tasks

Each task currently implements a simple state machine:

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> RUNNING
    RUNNING --> COMPLETED
    RUNNING --> FAILED
```

Our task queue does not currently support retrying a task, which will be covered in the next lesson. We can mark a task as completed by simply updating the row in the database. For example:

```sql
UPDATE
    tasks
SET
    status = 'COMPLETED'
WHERE
    id = 1;
```

Why not `DELETE` completed tasks from the database when they're finished? This will become apparent later, but it's crucial for durable execution that the _history of task executions is preserved_ even after completion.

## Putting it all together


To put it together in a sample application, we're going to create a new `Worker` type, which is responsible for dequeueing and executing registered tasks. The worker calls our `PollTasks` query from above, and for each task, dispatches a function. When the function completes or errors, we'll update the task status in the database.

For simplicity, we will have each worker listen on a single queue at a time, and we will route tasks to specific functions by maintaining a map of each function by name to its function definition. As a result, our [`worker.go`](./worker.go) file implements the following signature:

```go
// TaskFunction is called by the worker when it receives a task. Inputs and outputs are assumed
// to be JSON byte slices.
type TaskFunction func(ctx context.Context, input []byte) (output []byte, err error)

// RegisterFunction maps a given function by name to a function definition
func (w *Worker) RegisterFunction(name string, fn TaskFunction)

// Start begins a new polling ticker which periodically calls PollTasks to query for new
// tasks from the given queue
func (w *Worker) Start(ctx context.Context, queue string) error
```

We've also created [`main.go`](./main.go), which starts a new worker in a separate goroutine, and then adds a task to the queue using the `INSERT` query from above. Let's try to run it!

```sh
go run .
```

You should see:

```
2026/05/05 15:03:20 INFO enqueued task id=1
2026/05/05 15:03:21 INFO processing task input="{\"message\": \"Hello, world!\"}"
2026/05/05 15:03:25 INFO task output result="Task completed successfully!"
```

We've successfully created a Postgres-backed task queue! We'll reuse this `Worker` in subsequent lessons as we build out our workflow engine.

</details>
