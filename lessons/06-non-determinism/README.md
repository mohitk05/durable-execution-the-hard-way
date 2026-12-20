# Detecting non-determinism

## Setup

Apply the schema for this lesson:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

## Challenge

Your durable event log can already de-duplicate writes, but it can't tell when a retry has gone off the rails. Teach it to. Each event should be stored with a key that identifies what happened, and when a task is replayed, an event that doesn't match what's already in the log must be rejected with `NonDeterminismErr`, leaving the log untouched. Replaying exactly the same events must keep working as before.

[`durable_event_log.go`](./durable_event_log.go) is a skeleton with two `STEP`s to complete, in order: `createKey` and `checkDeterminism`. Check your progress with `go test -v .`, and finish by running `go run .`. The section below explains how it all works, so open it if you get stuck. A full reference solution is in [`solutions/durable_event_log.go`](./solutions/durable_event_log.go).

<details>
<summary>Spoilers</summary>

## Implementation

Our current implementation is able to de-duplicate writes to the durable event log, but it doesn't guard against non-determinism errors and return them to the user. There are several ways to implement non-determinism checks. Primarily, we'd like to know whether a subsequent attempt of a task matches the ordering from a previous attempt. For example, if we call a different method in a subsequent attempt, we'd throw a non-determinism error. Additionally, if we call the same method, but with different input arguments, that's a violation of determinism.

The simplest way to guard against non-determinism is using a unique key for each event in the log. An event can be uniquely identified by two factors:

- The _type_ of event; in our case, we have only implemented a single event type so far, which we've called `TASK_STARTED`
- The _input data_ for the event. In the case of `TASK_STARTED`, this will contain the task name and the input data to the task that we'd like to run from the durable task.

## Schema and query changes

We'll add this `key` to the `durable_events` table, so we can compare keys on subsequent executions:

```diff
CREATE TABLE durable_events (
    task_id BIGINT NOT NULL,
    event_id BIGINT NOT NULL,
    kind durable_event_kind NOT NULL,
+.  key TEXT NOT NULL,
    CONSTRAINT v1_durable_event_pkey PRIMARY KEY (task_id, event_id)
);
```

Let's write a simple function which creates a key based on these values:

```go
func createKey(kind sql.DurableEventKind, taskName string, data []byte) string {
	dataToHash := []byte(kind)
	dataToHash = append(dataToHash, 0x00)
	dataToHash = append(dataToHash, []byte(taskName)...)
	dataToHash = append(dataToHash, 0x00)

	if data != nil {
		dataToHash = append(dataToHash, data...)
	}

	h := sha256.New()
	h.Write(dataToHash)
	hashBytes := h.Sum(nil)
	key := make([]byte, hex.EncodedLen(len(hashBytes)))
	hex.Encode(key, hashBytes)

	return string(key)
}
```

Let's add this check (in the code, the comparison itself lives in a small `checkDeterminism` helper):

```go
key := createKey(options.Kind, options.TaskName, options.Data)

existingEvent, err := r.queries.GetDurableTaskEvent(ctx, tx, sql.GetDurableTaskEventParams{
    TaskID:  options.TaskID,
    EventID: options.EventID,
})

if err != nil && !errors.Is(err, pgx.ErrNoRows) {
    slog.Error("failed to get durable task event for creating durable event", "error", err)
    return nil, err
} else if existingEvent != nil && !errors.Is(err, pgx.ErrNoRows) {
    if existingEvent.Key != key {
        slog.Warn("non-determinism detected for durable event, existing event has different key", "task_id", options.TaskID, "event_id", options.EventID)
        return nil, NonDeterminismErr
    }

    slog.Info("durable event already exists for task, returning existing event", "task_id", options.TaskID, "event_id", options.EventID)
    return existingEvent, nil
}
```

When this code discovers that an existing event has already been found in the event log, it compares the key of the existing event to the new event. If they don't match, we know we've violated determinism.

## Running the demo

The `main.go` file simulates two executions of a durable task. In the first execution, we'll simulate executing two tasks and writing the results to the event log. In the second execution, we'll intentionally swap the ordering of the event log calls, which will throw our non-determinism error:

```sh
go run .
```

You should see an output resembling the following:

```
2026/05/26 20:20:34 INFO running first execution, durable events will be created
2026/05/26 20:20:34 INFO first execution completed, durable events created
2026/05/26 20:20:34 INFO running second execution, existing durable events will be used
2026/05/26 20:20:34 WARN non-determinism detected for durable event, existing event has different key task_id=3 event_id=0
2026/05/26 20:20:34 WARN non-determinism detected as expected task_id=3 event_id=0
2026/05/26 20:20:34 WARN non-determinism detected for durable event, existing event has different key task_id=3 event_id=1
2026/05/26 20:20:34 WARN non-determinism detected as expected task_id=3 event_id=1
2026/05/26 20:20:34 INFO second execution completed, existing durable events were used
```

</details>
