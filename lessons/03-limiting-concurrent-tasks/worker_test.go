package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/03-limiting-concurrent-tasks/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests run against the Postgres from lesson 01, using the lesson_03 schema.
// Make sure you've applied sql/schema.sql and exported DATABASE_URL. Run them with:
//
//	go test -v .
//
// Each test uses its own queue name, so tests don't interfere with each other or
// with `go run .`.

type env struct {
	pool    *pgxpool.Pool
	queries *sql.Queries
	queue   string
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
	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_03"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)
	if err != nil {
		t.Fatal(err)
	}

	queue := fmt.Sprintf("test-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), time.Now().UnixNano())

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM tasks WHERE queue = $1", queue)
		pool.Close()
	})

	return &env{pool: pool, queries: sql.New(), queue: queue}
}

// newWorker uses NewWorker as test setup. If it isn't implemented yet, the test is
// skipped so you only see failures for the step you're working on.
func (e *env) newWorker(t *testing.T, concurrency int32) (w *Worker) {
	t.Helper()

	defer func() {
		if r := recover(); r != nil {
			t.Skip("NewWorker is not implemented yet (step 1)")
		}
	}()

	w = NewWorker(e.pool, e.queries, concurrency)
	if w == nil {
		t.Skip("NewWorker is not implemented yet (step 1)")
	}

	return w
}

func (e *env) createTask(t *testing.T, name string) *sql.Task {
	t.Helper()

	task, err := e.queries.CreateTask(context.Background(), e.pool, sql.CreateTaskParams{
		Queue:       e.queue,
		TaskName:    name,
		DisplayName: name,
		Input:       []byte(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	return task
}

func (e *env) count(t *testing.T, status string) int {
	t.Helper()

	var n int
	err := e.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM tasks WHERE queue = $1 AND status::text = $2", e.queue, status,
	).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}

	return n
}

func (e *env) status(t *testing.T, id int64) string {
	t.Helper()

	var s string
	if err := e.pool.QueryRow(context.Background(), "SELECT status::text FROM tasks WHERE id = $1", id).Scan(&s); err != nil {
		t.Fatal(err)
	}

	return s
}

// eventually polls cond until it's true, or fails the test after 5 seconds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for: %s", what)
}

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

// gate is a task function which blocks until released, and tracks how many copies of
// it are running at once.
type gate struct {
	release  chan struct{}
	once     sync.Once
	inFlight atomic.Int32
	maxSeen  atomic.Int32
}

func newGate(t *testing.T) *gate {
	g := &gate{release: make(chan struct{})}
	t.Cleanup(g.open)
	return g
}

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

func (g *gate) fn(ctx context.Context, input []byte) ([]byte, error) {
	n := g.inFlight.Add(1)
	for {
		m := g.maxSeen.Load()
		if n <= m || g.maxSeen.CompareAndSwap(m, n) {
			break
		}
	}

	defer g.inFlight.Add(-1)

	select {
	case <-g.release:
	case <-ctx.Done():
	}

	return []byte(`{}`), nil
}

// Step 1: NewWorker
func TestNewWorkerCreatesSlots(t *testing.T) {
	e := setup(t)

	var w *Worker
	try(t, func() { w = NewWorker(e.pool, e.queries, 5) })

	if w == nil {
		t.Fatal("NewWorker returned nil")
	}
	if cap(w.sem) != 5 {
		t.Errorf("expected 5 slots, got %d", cap(w.sem))
	}
	if len(w.sem) != 0 {
		t.Errorf("a new worker should have no slots in use, got %d", len(w.sem))
	}
	if w.concurrency != 5 {
		t.Errorf("expected concurrency 5, got %d", w.concurrency)
	}
}

// Step 2: Start only polls for as many tasks as there are free slots
func TestStartNeverRunsMoreThanConcurrencyTasks(t *testing.T) {
	e := setup(t)
	w := e.newWorker(t, 3)

	g := newGate(t)
	w.RegisterFunction("block", g.fn)

	for range 8 {
		e.createTask(t, "block")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				result <- fmt.Errorf("panicked: %v", r)
			}
		}()
		result <- w.Start(ctx, e.queue)
	}()

	eventually(t, "the worker to pick up tasks", func() bool { return e.count(t, "RUNNING") >= 3 })

	// give the worker a couple more polling ticks to (wrongly) take on more work
	time.Sleep(2200 * time.Millisecond)

	if running := e.count(t, "RUNNING"); running != 3 {
		t.Errorf("a worker with 3 slots should have exactly 3 tasks RUNNING while they're busy, got %d", running)
	}
	if queued := e.count(t, "QUEUED"); queued != 5 {
		t.Errorf("the other 5 tasks should still be QUEUED, got %d", queued)
	}

	// once slots free up, the rest of the queue should drain
	g.open()
	eventually(t, "all tasks to complete", func() bool { return e.count(t, "COMPLETED") == 8 })

	if max := g.maxSeen.Load(); max > 3 {
		t.Errorf("saw %d tasks running at once on a worker with 3 slots", max)
	}

	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Start should return the context's error after cancellation, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start did not return after the context was cancelled")
	}
}

// Step 3: dispatch holds a slot while a task runs
func TestDispatchHoldsASlotWhileTheTaskRuns(t *testing.T) {
	e := setup(t)
	w := e.newWorker(t, 2)

	g := newGate(t)
	w.RegisterFunction("block", g.fn)

	task := e.createTask(t, "block")
	tasks, err := w.poll(context.Background(), e.queue, 1)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("setup: failed to poll: %v", err)
	}

	try(t, func() { w.dispatch(context.Background(), tasks[0]) })

	eventually(t, "the task to start", func() bool { return g.inFlight.Load() == 1 })

	if used := len(w.sem); used != 1 {
		t.Errorf("a running task should hold exactly 1 slot, %d in use", used)
	}

	g.open()

	eventually(t, "the task to complete", func() bool { return e.status(t, task.ID) == "COMPLETED" })
	eventually(t, "the slot to be released", func() bool { return len(w.sem) == 0 })
}

// Step 3: the slot has to be released however the task ends
func TestDispatchReleasesSlotWhenTaskFinishes(t *testing.T) {
	cases := map[string]TaskFunction{
		"success": func(ctx context.Context, input []byte) ([]byte, error) {
			time.Sleep(100 * time.Millisecond)
			return []byte(`{}`), nil
		},
		"error": func(ctx context.Context, input []byte) ([]byte, error) {
			time.Sleep(100 * time.Millisecond)
			return nil, errors.New("boom")
		},
		"panic": func(ctx context.Context, input []byte) ([]byte, error) {
			time.Sleep(100 * time.Millisecond)
			panic("kaboom")
		},
	}

	for name, fn := range cases {
		t.Run(name, func(t *testing.T) {
			e := setup(t)
			w := e.newWorker(t, 2)
			w.RegisterFunction("task", fn)

			e.createTask(t, "task")
			tasks, err := w.poll(context.Background(), e.queue, 1)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("setup: failed to poll: %v", err)
			}

			try(t, func() { w.dispatch(context.Background(), tasks[0]) })

			if used := len(w.sem); used != 1 {
				t.Fatalf("expected the slot to be taken as soon as dispatch returns, %d in use", used)
			}

			eventually(t, "the slot to be released", func() bool { return len(w.sem) == 0 })
		})
	}
}

// Step 4: Drain
func TestDrainWaitsForRunningTasks(t *testing.T) {
	e := setup(t)
	w := e.newWorker(t, 3)

	g := newGate(t)
	w.RegisterFunction("block", g.fn)

	for range 2 {
		e.createTask(t, "block")
	}

	tasks, err := w.poll(context.Background(), e.queue, 2)
	if err != nil || len(tasks) != 2 {
		t.Fatalf("setup: failed to poll: %v", err)
	}

	for _, task := range tasks {
		w.dispatch(context.Background(), task)
	}

	eventually(t, "both tasks to start", func() bool { return g.inFlight.Load() == 2 })

	drained := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				drained <- fmt.Errorf("panicked: %v", r)
			}
		}()
		drained <- w.Drain()
	}()

	select {
	case err := <-drained:
		t.Fatalf("Drain returned while tasks were still running (err: %v)", err)
	case <-time.After(300 * time.Millisecond):
	}

	g.open()

	select {
	case err := <-drained:
		if err != nil {
			t.Fatalf("Drain failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Drain did not return after the running tasks finished")
	}

	if got := e.count(t, "COMPLETED"); got != 2 {
		t.Errorf("expected both running tasks to have completed before Drain returned, got %d", got)
	}
	if len(w.sem) != cap(w.sem) {
		t.Errorf("after Drain, the worker should have no free slots left to accept new work (%d of %d in use)", len(w.sem), cap(w.sem))
	}
}

func TestDrainReturnsImmediatelyWhenIdle(t *testing.T) {
	e := setup(t)
	w := e.newWorker(t, 3)

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		_ = w.Drain()
	}()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("Drain should return right away on a worker with nothing running")
	}

	// make sure that it actually drained, rather than panicking
	if len(w.sem) != cap(w.sem) {
		t.Errorf("after Drain, all slots should be taken (%d of %d in use)", len(w.sem), cap(w.sem))
	}
}
