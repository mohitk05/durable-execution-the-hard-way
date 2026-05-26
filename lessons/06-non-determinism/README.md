# Detecting non-determinism

## Setup

Apply the schema for this lesson:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

## Implementation

Our current implementation is able to de-duplicate writes to the durable event log, but it doesn't guard against non-determinism errors and return them to the user. There are several ways to implement non-determinism checks. Primarily, we'd like to know whether a subsequent attempt of a task matches the ordering from a previous attempt. For example, if we call a different method in a subsequent attempt, we'd throw a non-determinism error. Additionally, if we call the same method, but with different input arguments, that's a violation of determinism.

The simplest way to guard against non-determinism is using a unique key for each event in the log. An event can be uniquely identified by two factors:

- The _type_ of event; in our case, we have only implemented a single event type so far, which we've called `TASK_STARTED`
- The _input data_ for the event. In the case of `TASK_STARTED`, this will contain the task name and the input data to the task which we'd like to run from the durable task.

Let's write a simple function which creates a digest based on these values:

```go
func createKey(kind sql.DurableEventKind, data []byte) string {
	dataToHash := []byte(kind)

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

Let's add this check:

```go
key := createKey(options.Kind, options.Data)

existingEvent, err := r.queries.GetDurableTaskEvent(ctx, tx, sql.GetDurableTaskEventParams{
    TaskID:  options.TaskID,
    EventID: options.EventID,
})

if err != nil && !errors.Is(err, pgx.ErrNoRows) {
    slog.Error("failed to get durable task event for creating durable event", "error", err)
    return nil, err
} else if existingEvent != nil {
    if existingEvent.Key != key {
        slog.Warn("non-determinism detected for durable event, existing event has different key", "task_id", options.TaskID, "event_id", options.EventID)
        return nil, NonDeterminismErr
    }

    slog.Info("durable event already exists for task, returning existing event", "task_id", options.TaskID, "event_id", options.EventID)
    return existingEvent, nil
}
```

When this code discovers that an existing event has already been found in the event log, it compares the key of the existing event to the new event. If they don't match, we know we've violated determinism.
