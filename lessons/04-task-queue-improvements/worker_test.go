package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/04-task-queue-improvements/sql"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests run against the Postgres from lesson 01, using the lesson_04 schema.
// Make sure you've applied sql/schema.sql and exported DATABASE_URL. Run them with:
//
//	go test -v .
//
// Each test uses its own queue name, so tests don't interfere with each other or
// with `go run .`.

type env struct {
	pool    *pgxpool.Pool
	queries *sql.Queries
	worker  *Worker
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
	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_04"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)
	if err != nil {
		t.Fatal(err)
	}

	queue := fmt.Sprintf("test-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), time.Now().UnixNano())
	queries := sql.New()

	e := &env{pool: pool, queries: queries, queue: queue}
	e.worker = e.newWorker(t, 5)

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM tasks WHERE queue = $1", queue)
		pool.Close()
	})

	return e
}

func (e *env) newWorker(t *testing.T, concurrency int32) *Worker {
	t.Helper()

	w, err := NewWorker(e.pool, e.queries, concurrency)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_, _ = e.pool.Exec(context.Background(), "DELETE FROM tasks WHERE worker_id = $1", w.id)
		_, _ = e.pool.Exec(context.Background(), "DELETE FROM workers WHERE id = $1", w.id)
	})

	return w
}

func (e *env) createTask(t *testing.T, p sql.CreateTaskParams) *sql.Task {
	t.Helper()

	if p.Queue == "" {
		p.Queue = e.queue
	}
	if p.TaskName == "" {
		p.TaskName = "example_task"
	}
	p.DisplayName = p.TaskName
	if p.Input == nil {
		p.Input = []byte(`{"hello":"world"}`)
	}

	task, err := e.queries.CreateTask(context.Background(), e.pool, p)
	if err != nil {
		t.Fatal(err)
	}

	return task
}

// forceRunning puts a task in the RUNNING state for a worker, without using any of the code
// you're writing, so that tests don't depend on earlier steps.
func (e *env) forceRunning(t *testing.T, task *sql.Task, workerId uuid.UUID) *sql.Task {
	t.Helper()

	_, err := e.pool.Exec(context.Background(),
		"UPDATE tasks SET status = 'RUNNING', worker_id = $2 WHERE id = $1", task.ID, workerId)
	if err != nil {
		t.Fatal(err)
	}

	return e.getTask(t, task.ID)
}

func (e *env) getTask(t *testing.T, id int64) *sql.Task {
	t.Helper()

	task, err := e.queries.GetTask(context.Background(), e.pool, id)
	if err != nil {
		t.Fatal(err)
	}

	return task
}

func (e *env) waitForStatus(t *testing.T, id int64, status sql.TaskStatus) *sql.Task {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	var task *sql.Task

	for time.Now().Before(deadline) {
		task = e.getTask(t, id)
		if task.Status == status {
			return task
		}
		time.Sleep(25 * time.Millisecond)
	}

	t.Fatalf("task %d: expected status %s, still %s after 5s", id, status, task.Status)
	return task
}

func (e *env) heartbeatAt(t *testing.T, workerId uuid.UUID) time.Time {
	t.Helper()

	var at time.Time
	err := e.pool.QueryRow(context.Background(),
		"SELECT last_heartbeat_at FROM workers WHERE id = $1", workerId).Scan(&at)
	if err != nil {
		t.Fatal(err)
	}

	return at
}

func (e *env) setHeartbeat(t *testing.T, workerId uuid.UUID, ago time.Duration) {
	t.Helper()

	_, err := e.pool.Exec(context.Background(),
		"UPDATE workers SET last_heartbeat_at = CURRENT_TIMESTAMP - ($2::bigint * interval '1 second') WHERE id = $1",
		workerId, int64(ago.Seconds()))
	if err != nil {
		t.Fatal(err)
	}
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

// requireStep skips the calling test if an earlier step (which the test relies on) is not
// implemented yet, so you only see failures for the step you're working on.
func requireStep(t *testing.T, step int, probe func()) {
	t.Helper()

	defer func() {
		if r := recover(); r != nil {
			t.Skipf("step %d is not implemented yet", step)
		}
	}()

	probe()
}

func (e *env) requirePoll(t *testing.T) {
	requireStep(t, 1, func() { _, _ = e.worker.poll(context.Background(), e.queue, 0) })
}
func (e *env) requireMarkAsFailed(t *testing.T) {
	requireStep(t, 2, func() { _, _ = e.worker.markAsFailed(context.Background(), 0, errors.New("probe"), false) })
}
func (e *env) requireRunTask(t *testing.T) {
	requireStep(t, 3, func() {
		e.worker.runTask(context.Background(), &sql.Task{ID: 0, Input: []byte("{}")},
			func(ctx context.Context, input []byte) ([]byte, error) { return nil, nil })
	})
}
func (e *env) requireHeartbeat(t *testing.T) {
	requireStep(t, 4, func() { _ = e.worker.sendHeartbeat(context.Background()) })
}
func (e *env) requireReassign(t *testing.T) {
	requireStep(t, 5, func() { _ = e.worker.reassignStaleWorkers(context.Background()) })
}
func (e *env) requireScheduleTimeouts(t *testing.T) {
	requireStep(t, 6, func() { _ = e.worker.processSchedulingTimeouts(context.Background()) })
}

func errText(t *testing.T, task *sql.Task) string {
	t.Helper()

	var te TaskError
	if err := json.Unmarshal(task.Output, &te); err != nil {
		t.Fatalf("task output is not a TaskError: %s", task.Output)
	}

	return te.Err
}

// Step 1: poll
func TestPollClaimsHighestPriorityFirstForThisWorker(t *testing.T) {
	e := setup(t)

	low := e.createTask(t, sql.CreateTaskParams{Priority: 1})
	high := e.createTask(t, sql.CreateTaskParams{Priority: 5})
	mid := e.createTask(t, sql.CreateTaskParams{Priority: 3})
	rest := e.createTask(t, sql.CreateTaskParams{Priority: 0})

	// claim one task at a time: each poll should return the highest priority task that is left
	var tasks []*sql.Task
	for i := 0; i < 3; i++ {
		try(t, func() {
			polled, err := e.worker.poll(context.Background(), e.queue, 1)
			if err != nil {
				t.Fatal(err)
			}
			if len(polled) != 1 {
				t.Fatalf("poll %d: expected 1 task (the limit), got %d", i+1, len(polled))
			}
			tasks = append(tasks, polled[0])
		})
	}

	if tasks[0].ID != high.ID || tasks[1].ID != mid.ID || tasks[2].ID != low.ID {
		t.Errorf("expected tasks by descending priority (%d, %d, %d), got (%d, %d, %d)",
			high.ID, mid.ID, low.ID, tasks[0].ID, tasks[1].ID, tasks[2].ID)
	}

	for _, task := range tasks {
		got := e.getTask(t, task.ID)
		if got.Status != sql.TaskStatusRUNNING {
			t.Errorf("polled task %d should be RUNNING, got %s", task.ID, got.Status)
		}
		if got.WorkerID == nil || *got.WorkerID != e.worker.id {
			t.Errorf("polled task %d should be assigned to this worker (%s), got %v", task.ID, e.worker.id, got.WorkerID)
		}
	}

	// the lowest priority task was not claimed by the three polls above
	if got := e.getTask(t, rest.ID); got.Status != sql.TaskStatusQUEUED {
		t.Errorf("task beyond the polled tasks should still be QUEUED, got %s", got.Status)
	}
}

// Step 2: markAsFailed
func TestMarkAsFailedRequeuesRetryableTaskWithRetriesLeft(t *testing.T) {
	e := setup(t)

	task := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{MaxRetries: 2}), e.worker.id)

	try(t, func() {
		if _, err := e.worker.markAsFailed(context.Background(), task.ID, errors.New("boom"), true); err != nil {
			t.Fatal(err)
		}
	})

	got := e.getTask(t, task.ID)
	if got.Status != sql.TaskStatusQUEUED {
		t.Errorf("expected the task to be requeued (QUEUED), got %s", got.Status)
	}
	if got.RetryCount != 1 {
		t.Errorf("expected retry_count 1, got %d", got.RetryCount)
	}
}

func TestMarkAsFailedFailsTaskWhenRetriesAreExhausted(t *testing.T) {
	e := setup(t)

	task := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{MaxRetries: 1, RetryCount: 1}), e.worker.id)

	try(t, func() {
		if _, err := e.worker.markAsFailed(context.Background(), task.ID, errors.New("boom"), true); err != nil {
			t.Fatal(err)
		}
	})

	got := e.getTask(t, task.ID)
	if got.Status != sql.TaskStatusFAILED {
		t.Errorf("expected FAILED, got %s", got.Status)
	}
	if errText(t, got) != "boom" {
		t.Errorf(`expected output {"err":"boom"}, got: %s`, got.Output)
	}
}

func TestMarkAsFailedDoesNotRetryNonRetryableFailures(t *testing.T) {
	e := setup(t)

	task := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{MaxRetries: 5}), e.worker.id)

	try(t, func() {
		if _, err := e.worker.markAsFailed(context.Background(), task.ID, errors.New("boom"), false); err != nil {
			t.Fatal(err)
		}
	})

	got := e.getTask(t, task.ID)
	if got.Status != sql.TaskStatusFAILED || got.RetryCount != 0 {
		t.Errorf("expected FAILED with retry_count 0, got %s with retry_count %d", got.Status, got.RetryCount)
	}
}

// Step 3: runTask
func TestRunTaskCompletesTaskWithOutput(t *testing.T) {
	e := setup(t)
	e.requireMarkAsFailed(t)

	task := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{}), e.worker.id)

	var gotInput []byte
	try(t, func() {
		e.worker.runTask(context.Background(), task, func(ctx context.Context, input []byte) ([]byte, error) {
			gotInput = input
			return []byte(`{"result":"done"}`), nil
		})
	})

	got := e.getTask(t, task.ID)
	if got.Status != sql.TaskStatusCOMPLETED || string(got.Output) != `{"result": "done"}` {
		t.Errorf("expected COMPLETED with the function's output, got %s: %s", got.Status, got.Output)
	}
	if string(gotInput) != `{"hello":"world"}` && string(gotInput) != `{"hello": "world"}` {
		t.Errorf("function received wrong input: %s", gotInput)
	}
}

func TestRunTaskRetriesFailingTask(t *testing.T) {
	e := setup(t)
	e.requireMarkAsFailed(t)

	task := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{MaxRetries: 1}), e.worker.id)

	try(t, func() {
		e.worker.runTask(context.Background(), task, func(ctx context.Context, input []byte) ([]byte, error) {
			return nil, errors.New("transient")
		})
	})

	got := e.getTask(t, task.ID)
	if got.Status != sql.TaskStatusQUEUED || got.RetryCount != 1 {
		t.Errorf("expected the task to be requeued with retry_count 1, got %s with retry_count %d", got.Status, got.RetryCount)
	}
}

func TestRunTaskDoesNotRetryNonRetryableError(t *testing.T) {
	e := setup(t)
	e.requireMarkAsFailed(t)

	task := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{MaxRetries: 3}), e.worker.id)

	try(t, func() {
		e.worker.runTask(context.Background(), task, func(ctx context.Context, input []byte) ([]byte, error) {
			return nil, NonRetryableError{Err: errors.New("bad input")}
		})
	})

	got := e.getTask(t, task.ID)
	if got.Status != sql.TaskStatusFAILED || got.RetryCount != 0 {
		t.Errorf("expected FAILED with retry_count 0, got %s with retry_count %d", got.Status, got.RetryCount)
	}
	if errText(t, got) != "bad input" {
		t.Errorf("unexpected failure output: %s", got.Output)
	}
}

func TestRunTaskEnforcesExecutionTimeout(t *testing.T) {
	e := setup(t)
	e.requireMarkAsFailed(t)

	task := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{
		TimeoutNano: pgtype.Int8{Int64: int64(200 * time.Millisecond), Valid: true},
	}), e.worker.id)

	var ctxErr error
	try(t, func() {
		e.worker.runTask(context.Background(), task, func(ctx context.Context, input []byte) ([]byte, error) {
			<-ctx.Done()
			ctxErr = ctx.Err()

			// keep running for a bit after the timeout, then report success: the task must stay failed
			time.Sleep(300 * time.Millisecond)

			return []byte(`{}`), nil
		})
	})

	if !errors.Is(ctxErr, context.DeadlineExceeded) {
		t.Errorf("the function's context should expire with DeadlineExceeded, got %v", ctxErr)
	}

	got := e.getTask(t, task.ID)
	if got.Status != sql.TaskStatusFAILED {
		t.Errorf("expected FAILED, got %s", got.Status)
	}
	if !strings.Contains(errText(t, got), "timed out") {
		t.Errorf(`failure output should mention that the task "timed out", got: %s`, got.Output)
	}
}

// Step 4: sendHeartbeat
func TestSendHeartbeatUpdatesWorker(t *testing.T) {
	e := setup(t)
	e.setHeartbeat(t, e.worker.id, time.Hour)

	try(t, func() {
		if err := e.worker.sendHeartbeat(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	if age := time.Since(e.heartbeatAt(t, e.worker.id)); age > 10*time.Second {
		t.Errorf("worker heartbeat should be fresh, but is %s old", age)
	}
}

// Step 5: reassignStaleWorkers
func TestReassignStaleWorkersRequeuesTheirTasks(t *testing.T) {
	e := setup(t)

	stale := e.newWorker(t, 1)
	e.setHeartbeat(t, stale.id, time.Hour)
	healthy := e.newWorker(t, 1)

	onStale := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{}), stale.id)
	onHealthy := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{}), healthy.id)

	try(t, func() {
		if err := e.worker.reassignStaleWorkers(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	got := e.getTask(t, onStale.ID)
	if got.Status != sql.TaskStatusQUEUED || got.WorkerID != nil {
		t.Errorf("task on a stale worker should be QUEUED and unassigned, got %s (worker %v)", got.Status, got.WorkerID)
	}

	got = e.getTask(t, onHealthy.ID)
	if got.Status != sql.TaskStatusRUNNING || got.WorkerID == nil || *got.WorkerID != healthy.id {
		t.Errorf("task on a healthy worker should be left alone, got %s (worker %v)", got.Status, got.WorkerID)
	}
}

// Step 6: processSchedulingTimeouts
func TestProcessSchedulingTimeoutsFailsOverdueTasks(t *testing.T) {
	e := setup(t)

	past := pgtype.Timestamptz{Time: time.Now().Add(-time.Minute), Valid: true}
	future := pgtype.Timestamptz{Time: time.Now().Add(time.Hour), Valid: true}

	// retries are available, but a task that was never picked up must not be retried
	overdue := e.createTask(t, sql.CreateTaskParams{ScheduleTimeoutAt: past, MaxRetries: 3})
	notYet := e.createTask(t, sql.CreateTaskParams{ScheduleTimeoutAt: future})
	noTimeout := e.createTask(t, sql.CreateTaskParams{})

	try(t, func() {
		if err := e.worker.processSchedulingTimeouts(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	got := e.getTask(t, overdue.ID)
	if got.Status != sql.TaskStatusFAILED || got.RetryCount != 0 {
		t.Errorf("overdue task should be FAILED without retrying, got %s with retry_count %d", got.Status, got.RetryCount)
	}
	if errText(t, got) == "" {
		t.Errorf("overdue task should record why it failed, got output: %s", got.Output)
	}

	for _, id := range []int64{notYet.ID, noTimeout.ID} {
		if got := e.getTask(t, id); got.Status != sql.TaskStatusQUEUED {
			t.Errorf("task %d is not overdue and should still be QUEUED, got %s", id, got.Status)
		}
	}
}

// Step 7: Start
func TestStartRunsAllBackgroundLoops(t *testing.T) {
	e := setup(t)
	e.requirePoll(t)
	e.requireMarkAsFailed(t)
	e.requireRunTask(t)
	e.requireHeartbeat(t)
	e.requireReassign(t)
	e.requireScheduleTimeouts(t)

	// shorten the intervals so the test doesn't take long
	origPoll, origBeat, origStale, origSchedule := POLL_INTERVAL, WORKER_HEARTBEAT_INTERVAL, STALE_WORKER_TICK_INTERVAL, SCHEDULE_TIMEOUT_TICK_INTERVAL
	POLL_INTERVAL, WORKER_HEARTBEAT_INTERVAL, STALE_WORKER_TICK_INTERVAL, SCHEDULE_TIMEOUT_TICK_INTERVAL =
		50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() {
		POLL_INTERVAL, WORKER_HEARTBEAT_INTERVAL, STALE_WORKER_TICK_INTERVAL, SCHEDULE_TIMEOUT_TICK_INTERVAL =
			origPoll, origBeat, origStale, origSchedule
	})

	var ran atomic.Int32
	e.worker.RegisterFunction("example_task", func(ctx context.Context, input []byte) ([]byte, error) {
		ran.Add(1)
		return []byte(`{}`), nil
	})

	// polling + running: a queued task gets executed
	queued := e.createTask(t, sql.CreateTaskParams{})

	// heartbeats: the worker's heartbeat starts out stale
	e.setHeartbeat(t, e.worker.id, time.Hour)

	// stale worker reassignment: a task stuck on a dead worker is requeued, then run by this worker
	dead := e.newWorker(t, 1)
	e.setHeartbeat(t, dead.id, time.Hour)
	stuck := e.forceRunning(t, e.createTask(t, sql.CreateTaskParams{}), dead.id)

	// scheduling timeouts: nobody works this queue, so the task is never picked up
	otherQueue := e.queue + "-unserved"
	t.Cleanup(func() {
		_, _ = e.pool.Exec(context.Background(), "DELETE FROM tasks WHERE queue = $1", otherQueue)
	})
	overdue := e.createTask(t, sql.CreateTaskParams{
		Queue:             otherQueue,
		ScheduleTimeoutAt: pgtype.Timestamptz{Time: time.Now().Add(-time.Minute), Valid: true},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := make(chan error, 1)
	go func() {
		result <- e.worker.Start(ctx, e.queue)
	}()

	e.waitForStatus(t, queued.ID, sql.TaskStatusCOMPLETED)
	e.waitForStatus(t, stuck.ID, sql.TaskStatusCOMPLETED)
	e.waitForStatus(t, overdue.ID, sql.TaskStatusFAILED)

	if ran.Load() != 2 {
		t.Errorf("expected the function to run for 2 tasks, ran %d times", ran.Load())
	}
	if age := time.Since(e.heartbeatAt(t, e.worker.id)); age > 10*time.Second {
		t.Errorf("worker should be sending heartbeats, but the last one is %s old", age)
	}

	cancel()

	select {
	case err := <-result:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("Start should return cleanly after cancellation, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start did not return after the context was cancelled")
	}
}
