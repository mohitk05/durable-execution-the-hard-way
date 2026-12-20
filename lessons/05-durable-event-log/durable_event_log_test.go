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
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/05-durable-event-log/sql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests run against the Postgres from lesson 01, using the lesson_05 schema.
// Make sure you've applied sql/schema.sql and exported DATABASE_URL. Run them with:
//
//	go test -v .
//
// Each test creates its own task on its own queue, so tests don't interfere with each
// other or with `go run .`.

type env struct {
	pool    *pgxpool.Pool
	queries *sql.Queries
	repo    *DurableEventLogImpl
	task    *sql.Task
	opts    CreateDurableEventOptions
}

// setup creates a durable task that is RUNNING on a fresh worker, like main.go does.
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
	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_05"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)
	if err != nil {
		t.Fatal(err)
	}

	queue := fmt.Sprintf("test-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), time.Now().UnixNano())
	queries := sql.New()
	ctx := context.Background()

	task, err := queries.CreateTask(ctx, pool, sql.CreateTaskParams{
		Queue:       queue,
		TaskName:    "example_task",
		DisplayName: "example_task",
		Input:       []byte(`{}`),
		IsDurable:   true,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM durable_events WHERE task_id = $1", task.ID)
		_, _ = pool.Exec(context.Background(), "DELETE FROM tasks WHERE id = $1", task.ID)
		pool.Close()
	})

	workerID := uuid.New()

	if _, err := queries.PollTasks(ctx, pool, sql.PollTasksParams{Queue: queue, WorkerID: &workerID}); err != nil {
		t.Fatal(err)
	}

	return &env{
		pool:    pool,
		queries: queries,
		repo:    NewDurableEventLogRepository(pool, queries),
		task:    task,
		opts: CreateDurableEventOptions{
			TaskID:     task.ID,
			EventID:    0,
			WorkerID:   workerID,
			RetryCount: 0,
			Kind:       sql.DurableEventKindTASKSTARTED,
		},
	}
}

// try runs fn and turns an unimplemented STEP (a panic) into a clean test failure.
func try(t *testing.T, fn func()) {
	t.Helper()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panicked: %v", r)
		}
	}()

	fn()
}

// requireSteps skips the test if an earlier step isn't implemented yet, so you only see
// failures for the step you're working on.
func (e *env) requireSteps(t *testing.T, steps ...int) {
	t.Helper()

	for _, step := range steps {
		func() {
			tx, err := e.pool.Begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background())

			defer func() {
				if r := recover(); r != nil {
					t.Skipf("step %d is not implemented yet", step)
				}
			}()

			switch step {
			case 1:
				_ = e.repo.acquireEventLog(context.Background(), tx, e.opts)
			case 2:
				_, _ = e.repo.getExistingEvent(context.Background(), tx, e.opts)
			}
		}()
	}
}

func (e *env) begin(t *testing.T) pgx.Tx {
	t.Helper()

	tx, err := e.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })

	return tx
}

func (e *env) eventCount(t *testing.T) int {
	t.Helper()

	var n int
	err := e.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM durable_events WHERE task_id = $1", e.task.ID).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}

	return n
}

// Step 1: acquireEventLog
func TestAcquireEventLogSucceedsForLiveTaskInstance(t *testing.T) {
	e := setup(t)
	tx := e.begin(t)

	try(t, func() {
		if err := e.repo.acquireEventLog(context.Background(), tx, e.opts); err != nil {
			t.Fatalf("expected the lock to be acquired, got: %v", err)
		}
	})
}

func TestAcquireEventLogRejectsWrongWorker(t *testing.T) {
	e := setup(t)
	tx := e.begin(t)

	opts := e.opts
	opts.WorkerID = uuid.New()

	try(t, func() {
		if err := e.repo.acquireEventLog(context.Background(), tx, opts); !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Fatalf("a different worker should get ErrDurableTaskNotAcquired, got: %v", err)
		}
	})
}

func TestAcquireEventLogRejectsWrongRetryCount(t *testing.T) {
	e := setup(t)
	tx := e.begin(t)

	opts := e.opts
	opts.RetryCount = 1

	try(t, func() {
		if err := e.repo.acquireEventLog(context.Background(), tx, opts); !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Fatalf("a stale retry count should get ErrDurableTaskNotAcquired, got: %v", err)
		}
	})
}

func TestAcquireEventLogRejectsTaskThatIsNotRunning(t *testing.T) {
	e := setup(t)

	if _, err := e.queries.UpdateTaskCompleted(context.Background(), e.pool, sql.UpdateTaskCompletedParams{
		ID:     e.task.ID,
		Output: []byte(`{}`),
	}); err != nil {
		t.Fatal(err)
	}

	tx := e.begin(t)

	try(t, func() {
		if err := e.repo.acquireEventLog(context.Background(), tx, e.opts); !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Fatalf("a finished task should get ErrDurableTaskNotAcquired, got: %v", err)
		}
	})
}

func TestAcquireEventLogRejectsWhenLockIsHeldElsewhere(t *testing.T) {
	e := setup(t)
	holder := e.begin(t)
	other := e.begin(t)

	try(t, func() {
		if err := e.repo.acquireEventLog(context.Background(), holder, e.opts); err != nil {
			t.Fatalf("first transaction should get the lock, got: %v", err)
		}

		// this must not block waiting for the lock: it should give up right away
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		if err := e.repo.acquireEventLog(ctx, other, e.opts); !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Fatalf("second transaction should get ErrDurableTaskNotAcquired, got: %v", err)
		}
	})
}

// Step 2: getExistingEvent
func TestGetExistingEventReturnsNilWhenMissing(t *testing.T) {
	e := setup(t)
	tx := e.begin(t)

	try(t, func() {
		event, err := e.repo.getExistingEvent(context.Background(), tx, e.opts)
		if err != nil {
			t.Fatalf("a missing event is not an error, got: %v", err)
		}
		if event != nil {
			t.Fatalf("expected nil, got %+v", event)
		}
	})
}

func TestGetExistingEventReturnsStoredEvent(t *testing.T) {
	e := setup(t)

	if _, err := e.queries.CreateDurableTaskEvent(context.Background(), e.pool, sql.CreateDurableTaskEventParams{
		TaskID:  e.task.ID,
		EventID: 0,
		Kind:    sql.DurableEventKindTASKSTARTED,
	}); err != nil {
		t.Fatal(err)
	}

	tx := e.begin(t)

	try(t, func() {
		event, err := e.repo.getExistingEvent(context.Background(), tx, e.opts)
		if err != nil {
			t.Fatal(err)
		}
		if event == nil || event.TaskID != e.task.ID || event.EventID != 0 {
			t.Fatalf("expected the stored event, got %+v", event)
		}
	})
}

// Step 3: CreateDurableEvent
func TestCreateDurableEventAppendsEvents(t *testing.T) {
	e := setup(t)
	e.requireSteps(t, 1, 2)

	try(t, func() {
		for id := int64(0); id < 2; id++ {
			opts := e.opts
			opts.EventID = id

			tx := e.begin(t)
			event, err := e.repo.CreateDurableEvent(context.Background(), tx, opts)
			if err != nil {
				t.Fatal(err)
			}
			if event.TaskID != e.task.ID || event.EventID != id || event.Kind != sql.DurableEventKindTASKSTARTED {
				t.Fatalf("unexpected event returned: %+v", event)
			}
			if err := tx.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
	})

	if n := e.eventCount(t); n != 2 {
		t.Fatalf("expected 2 events in the log, found %d", n)
	}
}

func TestCreateDurableEventIsIdempotent(t *testing.T) {
	e := setup(t)
	e.requireSteps(t, 1, 2)

	var first, second *sql.DurableEvent

	try(t, func() {
		for i := range 2 {
			tx := e.begin(t)
			event, err := e.repo.CreateDurableEvent(context.Background(), tx, e.opts)
			if err != nil {
				t.Fatalf("call %d: calling twice for the same event should not fail: %v", i+1, err)
			}
			if err := tx.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}

			if i == 0 {
				first = event
			} else {
				second = event
			}
		}
	})

	if *first != *second {
		t.Errorf("second call should return the existing event %+v, got %+v", first, second)
	}
	if n := e.eventCount(t); n != 1 {
		t.Fatalf("expected a single event in the log, found %d", n)
	}
}

func TestCreateDurableEventRefusesWrongWorkerAndWritesNothing(t *testing.T) {
	e := setup(t)
	e.requireSteps(t, 1, 2)

	opts := e.opts
	opts.WorkerID = uuid.New()

	try(t, func() {
		tx := e.begin(t)
		if _, err := e.repo.CreateDurableEvent(context.Background(), tx, opts); !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Fatalf("expected ErrDurableTaskNotAcquired, got: %v", err)
		}
		_ = tx.Commit(context.Background())
	})

	if n := e.eventCount(t); n != 0 {
		t.Fatalf("an evicted worker must not write events, found %d", n)
	}
}

func TestCreateDurableEventRefusesStaleRetryAndWritesNothing(t *testing.T) {
	e := setup(t)
	e.requireSteps(t, 1, 2)

	opts := e.opts
	opts.RetryCount = 1

	try(t, func() {
		tx := e.begin(t)
		if _, err := e.repo.CreateDurableEvent(context.Background(), tx, opts); !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Fatalf("expected ErrDurableTaskNotAcquired, got: %v", err)
		}
		_ = tx.Commit(context.Background())
	})

	if n := e.eventCount(t); n != 0 {
		t.Fatalf("a stale retry must not write events, found %d", n)
	}
}

func TestCreateDurableEventAllowsOnlyOneWriterAtATime(t *testing.T) {
	e := setup(t)
	e.requireSteps(t, 1, 2)

	try(t, func() {
		writer := e.begin(t)
		if _, err := e.repo.CreateDurableEvent(context.Background(), writer, e.opts); err != nil {
			t.Fatal(err)
		}

		// the first transaction is still open and holds the lock, so a concurrent writer
		// must be turned away immediately rather than wait or write
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		other := e.begin(t)
		opts := e.opts
		opts.EventID = 1

		if _, err := e.repo.CreateDurableEvent(ctx, other, opts); !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Fatalf("a concurrent writer should get ErrDurableTaskNotAcquired, got: %v", err)
		}

		if err := writer.Commit(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	if n := e.eventCount(t); n != 1 {
		t.Fatalf("expected only the first writer's event, found %d", n)
	}
}
