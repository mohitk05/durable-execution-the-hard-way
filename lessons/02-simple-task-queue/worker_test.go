package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/02-simple-task-queue/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests run against the Postgres from lesson 01, using the lesson_02 schema.
// Make sure you've applied sql/schema.sql and exported DATABASE_URL. Run them with:
//
//	go test -v .
//
// Each test uses its own queue name, so tests don't interfere with each other or
// with `go run .`.

func setup(t *testing.T) (*pgxpool.Pool, *sql.Queries, *Worker, string) {
	t.Helper()

	dbUrl := os.Getenv("DATABASE_URL")
	if dbUrl == "" {
		t.Skip("DATABASE_URL is not set")
	}

	conf, err := pgxpool.ParseConfig(dbUrl)
	if err != nil {
		t.Fatal(err)
	}
	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_02"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)
	if err != nil {
		t.Fatal(err)
	}

	queue := fmt.Sprintf("test-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), time.Now().UnixNano())

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM tasks WHERE queue = $1", queue)
		pool.Close()
	})

	queries := sql.New()

	return pool, queries, NewWorker(pool, queries), queue
}

func createTask(t *testing.T, pool *pgxpool.Pool, queries *sql.Queries, queue, name string) *sql.Task {
	t.Helper()

	task, err := queries.CreateTask(context.Background(), pool, sql.CreateTaskParams{
		Queue:       queue,
		TaskName:    name,
		DisplayName: name,
		Input:       []byte(`{"hello":"world"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	return task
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

// pollOrSkip uses poll as test setup. If poll isn't implemented yet, the test is skipped
// so you only see failures for the task you're working on.
func pollOrSkip(t *testing.T, w *Worker, queue string, limit int32) (tasks []*sql.Task) {
	t.Helper()

	defer func() {
		if r := recover(); r != nil {
			t.Skip("poll is not implemented yet (step 1)")
		}
	}()

	tasks, err := w.poll(context.Background(), queue, limit)
	if err != nil || len(tasks) == 0 {
		t.Skipf("poll is not working yet (step 1): %v", err)
	}

	return tasks
}

type row struct {
	status string
	output []byte
}

func getRow(t *testing.T, pool *pgxpool.Pool, id int64) row {
	t.Helper()

	var r row
	err := pool.QueryRow(context.Background(),
		"SELECT status::text, COALESCE(output::text, '') FROM tasks WHERE id = $1", id,
	).Scan(&r.status, &r.output)
	if err != nil {
		t.Fatal(err)
	}

	return r
}

// waitForStatus polls the database until the task reaches the given status.
func waitForStatus(t *testing.T, pool *pgxpool.Pool, id int64, status string) row {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	var r row

	for time.Now().Before(deadline) {
		r = getRow(t, pool, id)
		if r.status == status {
			return r
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("task %d: expected status %s, still %s after 5s", id, status, r.status)
	return r
}

// Step 1: poll
func TestPollDequeuesTasksInOrderAndMarksRunning(t *testing.T) {
	pool, queries, w, queue := setup(t)

	first := createTask(t, pool, queries, queue, "a")
	second := createTask(t, pool, queries, queue, "a")
	third := createTask(t, pool, queries, queue, "a")
	other := createTask(t, pool, queries, queue+"-other", "a")
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM tasks WHERE id = $1", other.ID)
	})

	var tasks []*sql.Task
	try(t, func() {
		var err error
		tasks, err = w.poll(context.Background(), queue, 2)
		if err != nil {
			t.Fatal(err)
		}
	})

	if len(tasks) != 2 {
		t.Fatalf("expected the limit of 2 tasks, got %d", len(tasks))
	}
	if tasks[0].ID != first.ID || tasks[1].ID != second.ID {
		t.Errorf("expected tasks %d, %d (oldest first), got %d, %d", first.ID, second.ID, tasks[0].ID, tasks[1].ID)
	}
	if got := getRow(t, pool, first.ID).status; got != "RUNNING" {
		t.Errorf("polled task should be RUNNING, got %s", got)
	}
	if got := getRow(t, pool, third.ID).status; got != "QUEUED" {
		t.Errorf("task beyond the limit should still be QUEUED, got %s", got)
	}
	if got := getRow(t, pool, other.ID).status; got != "QUEUED" {
		t.Errorf("task on another queue should not be touched, got %s", got)
	}

	try(t, func() {
		tasks, _ = w.poll(context.Background(), queue, 100)
	})
	if len(tasks) != 1 || tasks[0].ID != third.ID {
		t.Errorf("second poll should return only the remaining task %d, got %d tasks", third.ID, len(tasks))
	}
}

// Step 2: markAsCompleted
func TestMarkAsCompleted(t *testing.T) {
	pool, queries, w, queue := setup(t)

	task := createTask(t, pool, queries, queue, "a")
	pollOrSkip(t, w, queue, 1)

	try(t, func() {
		if _, err := w.markAsCompleted(context.Background(), task.ID, []byte(`{"result":"ok"}`)); err != nil {
			t.Fatal(err)
		}
	})

	r := getRow(t, pool, task.ID)
	if r.status != "COMPLETED" {
		t.Errorf("expected COMPLETED, got %s", r.status)
	}
	if !jsonEqual(r.output, `{"result":"ok"}`) {
		t.Errorf("unexpected output: %s", r.output)
	}
}

// Step 3: markAsFailed
func TestMarkAsFailed(t *testing.T) {
	pool, queries, w, queue := setup(t)

	task := createTask(t, pool, queries, queue, "a")
	pollOrSkip(t, w, queue, 1)

	try(t, func() {
		if _, err := w.markAsFailed(context.Background(), task.ID, errors.New("boom")); err != nil {
			t.Fatal(err)
		}
	})

	r := getRow(t, pool, task.ID)
	if r.status != "FAILED" {
		t.Errorf("expected FAILED, got %s", r.status)
	}
	if !jsonEqual(r.output, `{"err":"boom"}`) {
		t.Errorf(`expected output {"err":"boom"}, got: %s`, r.output)
	}
}

// Step 4: dispatch
func TestDispatchRunsFunctionAndCompletesTask(t *testing.T) {
	pool, queries, w, queue := setup(t)

	var gotInput []byte
	w.RegisterFunction("ok", func(ctx context.Context, input []byte) ([]byte, error) {
		gotInput = input
		return []byte(`{"result":"done"}`), nil
	})

	task := createTask(t, pool, queries, queue, "ok")
	tasks := pollOrSkip(t, w, queue, 1)

	try(t, func() { w.dispatch(context.Background(), tasks[0]) })

	r := waitForStatus(t, pool, task.ID, "COMPLETED")
	if !jsonEqual(r.output, `{"result":"done"}`) {
		t.Errorf("unexpected output: %s", r.output)
	}
	if !jsonEqual(gotInput, `{"hello":"world"}`) {
		t.Errorf("function received wrong input: %s", gotInput)
	}
}

func TestDispatchDoesNotBlockOnSlowTasks(t *testing.T) {
	pool, queries, w, queue := setup(t)

	w.RegisterFunction("slow", func(ctx context.Context, input []byte) ([]byte, error) {
		time.Sleep(1 * time.Second)
		return []byte(`{}`), nil
	})

	createTask(t, pool, queries, queue, "slow")
	tasks := pollOrSkip(t, w, queue, 1)

	start := time.Now()
	try(t, func() { w.dispatch(context.Background(), tasks[0]) })

	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Errorf("dispatch took %s: it should run the function in a goroutine and return right away", elapsed)
	}
}

func TestDispatchMarksTaskFailedOnError(t *testing.T) {
	pool, queries, w, queue := setup(t)

	w.RegisterFunction("fail", func(ctx context.Context, input []byte) ([]byte, error) {
		return nil, errors.New("something broke")
	})

	task := createTask(t, pool, queries, queue, "fail")
	tasks := pollOrSkip(t, w, queue, 1)

	try(t, func() { w.dispatch(context.Background(), tasks[0]) })

	r := waitForStatus(t, pool, task.ID, "FAILED")
	if !jsonEqual(r.output, `{"err":"something broke"}`) {
		t.Errorf("unexpected output: %s", r.output)
	}
}

func TestDispatchMarksTaskFailedOnPanic(t *testing.T) {
	pool, queries, w, queue := setup(t)

	w.RegisterFunction("panic", func(ctx context.Context, input []byte) ([]byte, error) {
		panic("kaboom")
	})

	task := createTask(t, pool, queries, queue, "panic")
	tasks := pollOrSkip(t, w, queue, 1)

	try(t, func() { w.dispatch(context.Background(), tasks[0]) })

	r := waitForStatus(t, pool, task.ID, "FAILED")
	if !strings.Contains(string(r.output), "kaboom") {
		t.Errorf("failure output should mention the panic message, got: %s", r.output)
	}
}

func TestDispatchFailsTaskWithNoRegisteredFunction(t *testing.T) {
	pool, queries, w, queue := setup(t)

	task := createTask(t, pool, queries, queue, "does_not_exist")
	tasks := pollOrSkip(t, w, queue, 1)

	try(t, func() { w.dispatch(context.Background(), tasks[0]) })

	r := waitForStatus(t, pool, task.ID, "FAILED")
	if !strings.Contains(string(r.output), "does_not_exist") {
		t.Errorf("failure output should name the missing function, got: %s", r.output)
	}
}

// Step 5: Start
func TestStartProcessesTasksUntilCancelled(t *testing.T) {
	pool, queries, w, queue := setup(t)

	w.RegisterFunction("ok", func(ctx context.Context, input []byte) ([]byte, error) {
		return []byte(`{"result":"done"}`), nil
	})

	task := createTask(t, pool, queries, queue, "ok")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				result <- fmt.Errorf("panicked: %v", r)
			}
		}()
		result <- w.Start(ctx, queue)
	}()

	waitForStatus(t, pool, task.ID, "COMPLETED")

	// tasks enqueued after the worker has started should be picked up too
	later := createTask(t, pool, queries, queue, "ok")
	waitForStatus(t, pool, later.ID, "COMPLETED")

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

func jsonEqual(got []byte, want string) bool {
	var a, b any
	if json.Unmarshal(got, &a) != nil || json.Unmarshal([]byte(want), &b) != nil {
		return false
	}

	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)

	return string(ab) == string(bb)
}
