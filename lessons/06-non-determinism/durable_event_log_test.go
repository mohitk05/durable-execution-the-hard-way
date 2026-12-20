package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/06-non-determinism/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Steps 1 and 2 are pure functions and need no database. The remaining tests run against the
// Postgres from lesson 01, using the lesson_06 schema. Make sure you've applied sql/schema.sql
// and exported DATABASE_URL. Run everything with:
//
//	go test -v .
//
// Each database test creates its own task, so tests don't interfere with each other or with
// `go run .`.

// try runs fn and turns an unimplemented TODO (a panic) into a clean test failure.
func try(t *testing.T, fn func()) {
	t.Helper()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panicked: %v", r)
		}
	}()

	fn()
}

// Step 1: createKey
func TestCreateKey(t *testing.T) {
	kind := sql.DurableEventKindTASKSTARTED

	var base string
	try(t, func() { base = createKey(kind, "task_a", []byte("1")) })

	if base == "" {
		t.Fatal("key should not be empty")
	}

	if again := createKey(kind, "task_a", []byte("1")); again != base {
		t.Errorf("the same inputs should always produce the same key:\n%s\n%s", base, again)
	}

	if other := createKey(kind, "task_b", []byte("1")); other == base {
		t.Error("a different task name should produce a different key")
	}

	if other := createKey(kind, "task_a", []byte("2")); other == base {
		t.Error("different data should produce a different key")
	}

	if a, b := createKey(kind, "ab", []byte("c")), createKey(kind, "a", []byte("bc")); a == b {
		t.Error("moving bytes between the task name and the data should produce a different key")
	}

	if nilData, emptyData := createKey(kind, "task_a", nil), createKey(kind, "task_a", []byte{}); nilData != emptyData {
		t.Error("nil and empty data should produce the same key")
	}

	if len(base) != 64 || strings.ToLower(base) != base || strings.Trim(base, "0123456789abcdef") != "" {
		t.Errorf("expected a 64 character lowercase hex string, got %q", base)
	}
}

// Step 2: checkDeterminism
func TestCheckDeterminism(t *testing.T) {
	event := &sql.DurableEvent{TaskID: 1, EventID: 0, Kind: sql.DurableEventKindTASKSTARTED, Key: "abc"}

	try(t, func() {
		if err := checkDeterminism(event, "abc"); err != nil {
			t.Errorf("matching keys should not be an error, got %v", err)
		}
	})

	try(t, func() {
		if err := checkDeterminism(event, "xyz"); !errors.Is(err, NonDeterminismErr) {
			t.Errorf("mismatched keys should return NonDeterminismErr, got %v", err)
		}
	})
}

type env struct {
	pool    *pgxpool.Pool
	queries *sql.Queries
	repo    *DurableEventLogImpl
	task    *sql.Task
}

func setup(t *testing.T) *env {
	t.Helper()

	dbUrl := os.Getenv("DATABASE_URL")
	if dbUrl == "" {
		t.Skip("DATABASE_URL is not set")
	}

	conf, err := pgxpool.ParseConfig(dbUrl)
	if err != nil {
		t.Fatal(err)
	}
	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_06"

	ctx := context.Background()

	pool, err := pgxpool.NewWithConfig(ctx, conf)
	if err != nil {
		t.Fatal(err)
	}

	queue := fmt.Sprintf("test-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), time.Now().UnixNano())
	queries := sql.New()

	// create a durable task and put it in the RUNNING state on a worker, as main.go does
	task, err := queries.CreateTask(ctx, pool, sql.CreateTaskParams{
		Queue:       queue,
		TaskName:    "example_task",
		DisplayName: "example_task",
		Input:       []byte(`{}`),
		IsDurable:   true,
	})
	if err != nil {
		pool.Close()
		t.Fatal(err)
	}

	workerID := uuid.New()

	if _, err := queries.PollTasks(ctx, pool, sql.PollTasksParams{Queue: queue, WorkerID: &workerID}); err != nil {
		pool.Close()
		t.Fatal(err)
	}

	task, err = queries.GetTask(ctx, pool, task.ID)
	if err != nil {
		pool.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM durable_events WHERE task_id = $1", task.ID)
		_, _ = pool.Exec(context.Background(), "DELETE FROM tasks WHERE id = $1", task.ID)
		pool.Close()
	})

	return &env{pool: pool, queries: queries, repo: NewDurableEventLogRepository(pool, queries), task: task}
}

func (e *env) opts(eventID int64, taskName, data string) CreateDurableEventOptions {
	return CreateDurableEventOptions{
		TaskID:     e.task.ID,
		EventID:    eventID,
		WorkerID:   *e.task.WorkerID,
		RetryCount: e.task.RetryCount,
		Kind:       sql.DurableEventKindTASKSTARTED,
		TaskName:   taskName,
		Data:       []byte(data),
	}
}

// create calls CreateDurableEvent in its own transaction, as main.go does.
func (e *env) create(t *testing.T, opts CreateDurableEventOptions) (*sql.DurableEvent, error) {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	var event *sql.DurableEvent

	try(t, func() { event, err = e.repo.CreateDurableEvent(ctx, tx, opts) })

	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	return event, nil
}

func (e *env) stored(t *testing.T, eventID int64) *sql.DurableEvent {
	t.Helper()

	event, err := e.queries.GetDurableTaskEvent(context.Background(), e.pool, sql.GetDurableTaskEventParams{
		TaskID:  e.task.ID,
		EventID: eventID,
	})
	if err != nil {
		t.Fatal(err)
	}

	return event
}

// Steps 1 and 2 together: the event log stores keys
func TestCreateDurableEventStoresKey(t *testing.T) {
	e := setup(t)

	opts := e.opts(0, "task_a", "1")

	event, err := e.create(t, opts)
	if err != nil {
		t.Fatal(err)
	}

	want := createKey(opts.Kind, opts.TaskName, opts.Data)

	if event.Key != want {
		t.Errorf("created event should have key %s, got %s", want, event.Key)
	}

	if got := e.stored(t, 0).Key; got != want {
		t.Errorf("stored event should have key %s, got %s", want, got)
	}
}

func TestReplayWithSameInputReturnsExistingEvent(t *testing.T) {
	e := setup(t)

	first, err := e.create(t, e.opts(0, "task_a", "1"))
	if err != nil {
		t.Fatal(err)
	}

	second, err := e.create(t, e.opts(0, "task_a", "1"))
	if err != nil {
		t.Fatalf("replaying an identical event should not be an error, got %v", err)
	}

	if first.Key != second.Key || first.EventID != second.EventID {
		t.Errorf("expected the existing event back, got %+v and %+v", first, second)
	}
}

func TestReplayWithDifferentDataIsNonDeterministic(t *testing.T) {
	e := setup(t)

	if _, err := e.create(t, e.opts(0, "task_a", "1")); err != nil {
		t.Fatal(err)
	}

	if _, err := e.create(t, e.opts(0, "task_a", "2")); !errors.Is(err, NonDeterminismErr) {
		t.Errorf("same event with different data should return NonDeterminismErr, got %v", err)
	}
}

func TestReplayWithDifferentTaskNameIsNonDeterministic(t *testing.T) {
	e := setup(t)

	if _, err := e.create(t, e.opts(0, "chargePayment", "order-1")); err != nil {
		t.Fatal(err)
	}

	if _, err := e.create(t, e.opts(0, "refundPayment", "order-1")); !errors.Is(err, NonDeterminismErr) {
		t.Errorf("same event calling a different task should return NonDeterminismErr, got %v", err)
	}
}

func TestSwappedEventOrderIsNonDeterministic(t *testing.T) {
	e := setup(t)

	if _, err := e.create(t, e.opts(0, "task_a", "1")); err != nil {
		t.Fatal(err)
	}

	if _, err := e.create(t, e.opts(1, "task_a", "2")); err != nil {
		t.Fatal(err)
	}

	// the second execution calls the same things in the opposite order
	if _, err := e.create(t, e.opts(0, "task_a", "2")); !errors.Is(err, NonDeterminismErr) {
		t.Errorf("event 0: expected NonDeterminismErr, got %v", err)
	}

	if _, err := e.create(t, e.opts(1, "task_a", "1")); !errors.Is(err, NonDeterminismErr) {
		t.Errorf("event 1: expected NonDeterminismErr, got %v", err)
	}
}

func TestNonDeterminismDoesNotOverwriteLog(t *testing.T) {
	e := setup(t)

	opts := e.opts(0, "task_a", "1")

	if _, err := e.create(t, opts); err != nil {
		t.Fatal(err)
	}

	want := e.stored(t, 0).Key

	_, _ = e.create(t, e.opts(0, "task_a", "2"))

	if got := e.stored(t, 0).Key; got != want {
		t.Errorf("the original event should be left untouched, key is now %s", got)
	}
}

func TestDifferentEventsMayHaveDifferentKeys(t *testing.T) {
	e := setup(t)

	a, err := e.create(t, e.opts(0, "task_a", "1"))
	if err != nil {
		t.Fatal(err)
	}

	b, err := e.create(t, e.opts(1, "task_b", "2"))
	if err != nil {
		t.Fatalf("a new event with different content is not non-determinism, got %v", err)
	}

	if a.Key == b.Key {
		t.Error("events with different content should have different keys")
	}
}
