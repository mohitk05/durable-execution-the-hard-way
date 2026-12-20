# Limiting concurrent tasks

## Setup

Apply the schema for this lesson:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

## Motivation

In our previous task queue implementation, there's an issue: the worker can remove an unlimited number of tasks from the queue. In the case of very many enqueued tasks, this will almost certainly cause issues on the worker: high CPU and in the worst-case, an out-of-memory error followed by a crash. What we'd like to do is _limit the number of concurrent tasks on the worker_.

This is easiest to conceptualize as "slots" on the worker. Each worker has a finite number of slots, and when a slot is filled, it isn't released until the task is completed.

## Challenge

Your job is to give the worker from lesson 02 a fixed number of **slots**, so it never runs more than `concurrency` tasks at once, however many are waiting in the queue. By the end, a worker with 100 slots facing 1000 queued tasks should burn the queue down while never running more than 100 at a time. It should also be able to shut down cleanly, waiting for in-flight tasks to finish instead of abandoning them.

Everything else in [`worker.go`](./worker.go) is carried over from lesson 02. The new parts are marked with `STEP`s, to complete in order. Check your progress with `go test -v .`, and finish by running `go run .`. A full reference solution is in [`solutions/worker.go`](./solutions/worker.go).

<details>
<summary>Spoilers</summary>

## Implementing worker slots

We need to track the functions which are running on the worker, and dynamically modify the `LIMIT` clause on the `PollTasks` query to ensure that the worker can't accept more work than it can handle.

In Go, we can implement this slot limit using a [semaphore](<https://en.wikipedia.org/wiki/Semaphore_(programming)>). A common way to implement semaphores in Go is using buffered channels. Let's say I'd like to limit `slots` to `5`. I can initialize a new channel:

```go
w.sem = make(chan struct{}, 5)
```

When I want to acquire a semaphore, I can simply wait to write to the channel:

```go
w.sem <- struct{}{}
```

And when I want to release a semaphore, I can read from the semaphore channel, effectively releasing the previously acquired slot:

```go
<-w.sem
```

Since we only have one source of writes into the semaphore channel when we read tasks from the queue, we can safely call `len(w.sem)` to get the number of tasks (in the worst case, even if this value is stale it's an upper bound on running tasks), and then pass `slots - len(w.sem)` into the `Limit` parameter of the query. For example, if we have a slot limit of `5`, and we have `3` tasks running on the worker, we'll end up passing in `limit=2` for our limit parameter.

Have a look at [worker.go](./worker.go) to see semaphores in action!

## Bonus: graceful shutdown

Our previous implementation also didn't support graceful shutdown. When a worker gets a termination signal, it should gracefully drain the queue, rather than immediately exiting, and potentially leaving tasks in a half-completed state (we will see later how durable tasks are resilient to this type of failure mode). The semaphores provide us an easy way to implement draining: we can simply acquire every semaphore in the queue. Once we've acquired every semaphore, we know we're safe to exit, as we have no more running work in the process:

```go
for range cap(w.sem) {
    // acquire every semaphore!
    w.sem <- struct{}{}
}
```

## Queue burndown

To test this, we've modified `main.go` to enqueue 1000 tasks, and gradually burn down the queue. We've added some artificial latency to each task so we don't burn it down too quickly. We'll periodically poll the worker to see how many tasks are running: we should never see more than 100 tasks running at a time. Try it out:

```bash
psql $DATABASE_URL -f sql/schema.sql
go run .
```

You should see output like the following:

```txt
2026/05/05 16:35:32 INFO processed tasks count=900 semaphore_size=100
2026/05/05 16:35:33 INFO processed tasks count=900 semaphore_size=100
2026/05/05 16:35:33 INFO processed tasks count=936 semaphore_size=64
2026/05/05 16:35:33 INFO processed tasks count=980 semaphore_size=20
2026/05/05 16:35:33 INFO processed tasks count=1000 semaphore_size=0
2026/05/05 16:35:33 INFO processed all tasks, exiting
```

</details>
