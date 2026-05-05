# Task queue improvements: retries, timeouts, and priorities

In our previous lesson, we set up a simple Postgres-backed task queue. In this lesson, we'll extend this task queue further with a few critical features.

## Retries

One of the most important features of a task queue is being able to retry a task which has failed, in the hope that the failure is transient and that restarting the task will make it succeed. For example, perhaps the task is responsible for making an API call to a third-party service, and that service is currently down. Retrying at some point in the future will likely make that task succeed.

We need to modify our `tasks` schema to support the concept of retries. For simplicity, we'll stick with simple retries, which will requeue the task immediately upon failure. To accomplish this, we'll track a `retry_count` parameter in the tasks table. In the case of an application error, we'll simply increment the `retry_count` and place this task back into the `QUEUED` state:

```
// TODO: mermaid diagram
```

In terms of updating our tasks table:

```sql

```

## Timeouts

Most task queues and workflow engines support timeouts. Let's say that your worker gets abruptly terminated while processing a task. In this case, the task might get stuck in a `RUNNING` state, with no ability to make progress or indicate to the user why it failed. Similarly, let's say there's no way to schedule a task on a worker (perhaps it belongs to a queue that no worker is listening on). We would like to fail the task in this case as well.

To get around this, there are typically two types of timeouts supported task queues:

- The _scheduling timeout_, or how long the task can wait in the queue before being automatically marked as failed
- The _execution timeout_, or how long the task can be in a `RUNNING` state on a worker before it's marked as failed

## Priorities

As an added bonus, many queues have the concept of priorities baked in: a task with a higher priority gets to "skip the queue" ahead of all tasks with a lower priority. This is arbitrary to implement in a Postgres-backed queue, as it simply involves a small change to the polling query which pulls tasks off the queue (and the corresponding index).

-- IDEALLY A DIFF VIEW

```sql

```
