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

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/07-durable-tasks/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests run against the Postgres from lesson 01, using the lesson_07 schema.
// Make sure you've applied sql/schema.sql and exported DATABASE_URL. Run them with:
//
//	go test -v .
//
// Each test uses its own queue name, so tests don't interfere with each other or
// with `go run .`.

type env struct {
	pool    *pgxpool.Pool
	queries *sql.Queries
	w       *Worker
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
	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_07"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)
	if err != nil {
		t.Fatal(err)
	}

	queries := sql.New()

	w, err := NewWorker(pool, queries, 10)
	if err != nil {
		t.Fatal(err)
	}

	queue := fmt.Sprintf("test-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), time.Now().UnixNano())

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, "DELETE FROM durable_events WHERE task_id IN (SELECT id FROM tasks WHERE queue = $1)", queue)
		_, _ = pool.Exec(bg, "DELETE FROM tasks WHERE queue = $1", queue)
		_, _ = pool.Exec(bg, "DELETE FROM workers WHERE id = $1", w.id)
		pool.Close()
	})

	return &env{pool: pool, queries: queries, w: w, queue: queue}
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

// skipUnless runs fn as test setup. If it panics (a step you haven't done yet), the test is skipped
// so you only see failures for the step you're working on.
func skipUnless(t *testing.T, step string, fn func()) {
	t.Helper()

	defer func() {
		if r := recover(); r != nil {
			t.Skipf("%s is not implemented yet", step)
		}
	}()

	fn()
}

// runningDurableTask creates a durable task and has the worker claim it, so it is RUNNING and
// assigned to the worker, just like a task which is being executed.
func (e *env) runningDurableTask(t *testing.T, retryCount, maxRetries int64) *sql.Task {
	t.Helper()

	_, err := e.queries.CreateTask(context.Background(), e.pool, sql.CreateTaskParams{
		Queue:       e.queue,
		TaskName:    "parent",
		DisplayName: "parent",
		Input:       []byte(`{}`),
		RetryCount:  retryCount,
		MaxRetries:  maxRetries,
		IsDurable:   true,
	})
	if err != nil {
		t.Fatal(err)
	}

	tasks, err := e.w.poll(context.Background(), e.queue, 1)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("failed to claim the parent task: %v", err)
	}

	return tasks[0]
}

// rawDC builds a DurableContextImpl by hand, so tests for later steps don't depend on NewDurableContext.
func (e *env) rawDC(ctx context.Context, task *sql.Task) *DurableContextImpl {
	return &DurableContextImpl{
		Context:      ctx,
		pool:         e.pool,
		queries:      e.queries,
		eventLogRepo: e.w.durableEventLog,
		taskId:       task.ID,
		workerId:     *task.WorkerID,
		retryCount:   task.RetryCount,
		queue:        task.Queue,
	}
}

func (e *env) count(t *testing.T, query string, args ...any) int {
	t.Helper()

	var n int
	if err := e.pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}

	return n
}

type taskRow struct {
	status     string
	retryCount int64
	hasWorker  bool
	isDurable  bool
	taskName   string
	queue      string
	input      []byte
	output     []byte
}

func (e *env) getTask(t *testing.T, id int64) taskRow {
	t.Helper()

	var r taskRow
	err := e.pool.QueryRow(context.Background(), `
		SELECT status::text, retry_count, worker_id IS NOT NULL, is_durable, task_name, queue,
		       input::text, COALESCE(output::text, '')
		FROM tasks WHERE id = $1`, id,
	).Scan(&r.status, &r.retryCount, &r.hasWorker, &r.isDurable, &r.taskName, &r.queue, &r.input, &r.output)
	if err != nil {
		t.Fatal(err)
	}

	return r
}

func (e *env) waitForStatus(t *testing.T, id int64, status string, timeout time.Duration) taskRow {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var r taskRow

	for time.Now().Before(deadline) {
		r = e.getTask(t, id)
		if r.status == status {
			return r
		}
		time.Sleep(100 * time.Millisecond)
	}

	t.Fatalf("task %d: expected status %s, still %s after %s", id, status, r.status, timeout)
	return r
}

// finishQueuedChildren plays the part of a worker for child tasks: any queued regular task in the
// queue is immediately marked COMPLETED with the given output, or FAILED with an error.
func (e *env) finishQueuedChildren(ctx context.Context, output string, failWith string) {
	go func() {
		for ctx.Err() == nil {
			if failWith != "" {
				_, _ = e.pool.Exec(context.Background(), `
					UPDATE tasks SET status = 'FAILED'::task_status, output = $2::jsonb
					WHERE queue = $1 AND NOT is_durable AND status = 'QUEUED'`,
					e.queue, fmt.Sprintf(`{"err":%q}`, failWith))
			} else {
				_, _ = e.pool.Exec(context.Background(), `
					UPDATE tasks SET status = 'COMPLETED'::task_status, output = $2::jsonb
					WHERE queue = $1 AND NOT is_durable AND status = 'QUEUED'`,
					e.queue, output)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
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

// Step 1: RegisterDurableFunction
func TestRegisterDurableFunction(t *testing.T) {
	e := setup(t)

	try(t, func() {
		e.w.RegisterDurableFunction("d", func(ctx DurableContext, input []byte) ([]byte, error) { return nil, nil })
	})

	if _, ok := e.w.durableFunctions.Load("d"); !ok {
		t.Error("the function should be stored in w.durableFunctions")
	}
	if _, ok := e.w.functions.Load("d"); ok {
		t.Error("a durable function must not be stored with the regular functions")
	}
}

// Step 2: getFunction
func TestGetFunctionChoosesByKind(t *testing.T) {
	e := setup(t)

	e.w.RegisterFunction("regular", func(ctx context.Context, input []byte) ([]byte, error) { return nil, nil })
	e.w.durableFunctions.Store("durable", DurableTaskFunction(func(ctx DurableContext, input []byte) ([]byte, error) { return nil, nil }))

	try(t, func() {
		fn, durableFn, ok := e.w.getFunction("regular", false)
		if !ok || fn == nil || durableFn != nil {
			t.Errorf("regular task: expected only a regular function, got fn=%v durable=%v ok=%v", fn != nil, durableFn != nil, ok)
		}

		fn, durableFn, ok = e.w.getFunction("durable", true)
		if !ok || fn != nil || durableFn == nil {
			t.Errorf("durable task: expected only a durable function, got fn=%v durable=%v ok=%v", fn != nil, durableFn != nil, ok)
		}

		if _, _, ok := e.w.getFunction("durable", false); ok {
			t.Error("a regular task must not resolve to a durable function")
		}
		if _, _, ok := e.w.getFunction("regular", true); ok {
			t.Error("a durable task must not resolve to a regular function")
		}
		if _, _, ok := e.w.getFunction("missing", true); ok {
			t.Error("unknown functions must not be found")
		}
	})
}

// Step 3: NewDurableContext
func TestNewDurableContext(t *testing.T) {
	e := setup(t)

	task := e.runningDurableTask(t, 2, 3)

	type key struct{}
	parent, cancel := context.WithCancel(context.WithValue(context.Background(), key{}, "v"))

	var dc *DurableContextImpl
	try(t, func() { dc = NewDurableContext(parent, e.pool, e.queries, e.w.durableEventLog, task) })

	if dc.RetryCount() != 2 {
		t.Errorf("expected retry count 2, got %d", dc.RetryCount())
	}
	if dc.taskId != task.ID || dc.queue != e.queue || dc.workerId != e.w.id {
		t.Errorf("context should carry the task id, queue and the worker running it: %+v", dc)
	}
	if dc.Value(key{}) != "v" {
		t.Error("the DurableContext should wrap the context it was given")
	}

	cancel()
	if dc.Err() == nil {
		t.Error("cancelling the wrapped context should cancel the DurableContext")
	}
}

// Step 4: startChildTask
func TestStartChildTaskCreatesEventAndChild(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	parent := e.runningDurableTask(t, 0, 3)
	dc := e.rawDC(ctx, parent)

	var first, second int64
	try(t, func() {
		var err error

		first, err = dc.startChildTask(ctx, "child", []byte(`{"a":1}`))
		if err != nil {
			t.Fatal(err)
		}

		second, err = dc.startChildTask(ctx, "other", []byte(`{}`))
		if err != nil {
			t.Fatal(err)
		}
	})

	child := e.getTask(t, first)
	if child.taskName != "child" || child.queue != e.queue || child.status != "QUEUED" || child.isDurable {
		t.Errorf("unexpected child task: %+v", child)
	}
	if !jsonEqual(child.input, `{"a":1}`) {
		t.Errorf("child should get the given input, got %s", child.input)
	}
	if first == second {
		t.Error("each call should create its own child task")
	}

	for eventId, want := range map[int64]int64{1: first, 2: second} {
		var got int64
		err := e.pool.QueryRow(ctx,
			"SELECT child_task_id FROM durable_events WHERE task_id = $1 AND event_id = $2", parent.ID, eventId,
		).Scan(&got)
		if err != nil {
			t.Fatalf("event %d missing from the durable event log: %v", eventId, err)
		}
		if got != want {
			t.Errorf("event %d should point at child task %d, got %d", eventId, want, got)
		}
	}
}

func TestStartChildTaskReplaysExistingEvent(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	parent := e.runningDurableTask(t, 0, 3)

	var first int64
	try(t, func() {
		var err error
		first, err = e.rawDC(ctx, parent).startChildTask(ctx, "child", []byte(`{"a":1}`))
		if err != nil {
			t.Fatal(err)
		}
	})

	// a fresh context for the same task, like a retry which starts over from the top of the function
	replay := e.rawDC(ctx, parent)

	again, err := replay.startChildTask(ctx, "child", []byte(`{"a":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if again != first {
		t.Errorf("replaying should return the original child task %d, got %d", first, again)
	}
	if n := e.count(t, "SELECT count(*) FROM tasks WHERE queue = $1", e.queue); n != 2 {
		t.Errorf("replaying must not create another child task: expected 2 tasks (parent + child), got %d", n)
	}

	// calling something different at the same point in the function is non-determinism
	diverged := e.rawDC(ctx, parent)

	_, err = diverged.startChildTask(ctx, "somethingElse", []byte(`{"a":1}`))
	if !errors.Is(err, NonDeterminismErr) {
		t.Errorf("expected NonDeterminismErr, got %v", err)
	}
	if n := e.count(t, "SELECT count(*) FROM tasks WHERE queue = $1", e.queue); n != 2 {
		t.Errorf("a non-deterministic call must not create a child task, got %d tasks", n)
	}
	if got := diverged.eventId.Load(); got != 0 {
		t.Errorf("a failed call must give its event id back, event counter is %d", got)
	}
}

func TestStartChildTaskFailsIfTaskIsNotRunningOnThisRetry(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	parent := e.runningDurableTask(t, 0, 3)

	// an old attempt of the task, which has since been retried
	stale := e.rawDC(ctx, parent)
	stale.retryCount = 5

	try(t, func() {
		_, err := stale.startChildTask(ctx, "child", []byte(`{}`))
		if !errors.Is(err, ErrDurableTaskNotAcquired) {
			t.Errorf("expected ErrDurableTaskNotAcquired, got %v", err)
		}
	})

	if n := e.count(t, "SELECT count(*) FROM tasks WHERE queue = $1", e.queue); n != 1 {
		t.Errorf("a stale attempt must not create child tasks, got %d tasks", n)
	}
}

// Step 5: waitForChildTask
func TestWaitForChildTaskReturnsOutput(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	parent := e.runningDurableTask(t, 0, 3)
	child := e.newChild(t, "child")
	e.setChildResult(t, child.ID, "COMPLETED", `{"result":"ok"}`)

	try(t, func() {
		out, err := e.rawDC(ctx, parent).waitForChildTask(ctx, child.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !jsonEqual(out, `{"result":"ok"}`) {
			t.Errorf("unexpected output: %s", out)
		}
	})
}

func TestWaitForChildTaskReturnsChildFailure(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	parent := e.runningDurableTask(t, 0, 3)
	child := e.newChild(t, "child")
	e.setChildResult(t, child.ID, "FAILED", `{"err":"boom"}`)

	try(t, func() {
		_, err := e.rawDC(ctx, parent).waitForChildTask(ctx, child.ID)
		if err == nil {
			t.Fatal("expected an error for a failed child task")
		}
		if !strings.Contains(err.Error(), "boom") || !strings.Contains(err.Error(), fmt.Sprint(child.ID)) {
			t.Errorf("the error should include the child task id and its reason, got: %v", err)
		}
	})
}

func TestWaitForChildTaskWaitsForCompletion(t *testing.T) {
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	parent := e.runningDurableTask(t, 0, 3)
	child := e.newChild(t, "child")

	go func() {
		time.Sleep(300 * time.Millisecond)
		e.setChildResult(t, child.ID, "COMPLETED", `{"late":true}`)
	}()

	start := time.Now()

	try(t, func() {
		out, err := e.rawDC(ctx, parent).waitForChildTask(ctx, child.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !jsonEqual(out, `{"late":true}`) {
			t.Errorf("unexpected output: %s", out)
		}
	})

	if time.Since(start) < 300*time.Millisecond {
		t.Error("returned before the child task finished")
	}
}

func (e *env) newChild(t *testing.T, name string) *sql.Task {
	t.Helper()

	child, err := e.queries.CreateTask(context.Background(), e.pool, sql.CreateTaskParams{
		Queue:       e.queue,
		TaskName:    name,
		DisplayName: name,
		Input:       []byte(`{}`),
	})
	if err != nil {
		t.Error(err)
	}

	return child
}

func (e *env) setChildResult(t *testing.T, id int64, status, output string) {
	if _, err := e.pool.Exec(context.Background(),
		"UPDATE tasks SET status = $2::task_status, output = $3::jsonb WHERE id = $1", id, status, output); err != nil {
		t.Error(err)
	}
}

// Step 6: RunTask
func TestRunTaskReturnsChildOutputAndRecordsEvent(t *testing.T) {
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	parent := e.runningDurableTask(t, 0, 3)
	e.finishQueuedChildren(ctx, `{"charged":true}`, "")

	try(t, func() {
		out, err := e.rawDC(ctx, parent).RunTask(ctx, "chargePayment", []byte(`{"amount":5}`))
		if err != nil {
			t.Fatal(err)
		}
		if !jsonEqual(out, `{"charged":true}`) {
			t.Errorf("unexpected output: %s", out)
		}
	})

	if n := e.count(t, "SELECT count(*) FROM durable_events WHERE task_id = $1", parent.ID); n != 1 {
		t.Errorf("expected 1 durable event, got %d", n)
	}
}

func TestRunTaskDoesNotRerunCompletedStepsOnReplay(t *testing.T) {
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	parent := e.runningDurableTask(t, 0, 3)
	e.finishQueuedChildren(ctx, `{"charged":true}`, "")

	try(t, func() {
		if _, err := e.rawDC(ctx, parent).RunTask(ctx, "chargePayment", []byte(`{}`)); err != nil {
			t.Fatal(err)
		}

		// the function starts over, and asks for the same step again
		out, err := e.rawDC(ctx, parent).RunTask(ctx, "chargePayment", []byte(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		if !jsonEqual(out, `{"charged":true}`) {
			t.Errorf("replay should return the original output, got %s", out)
		}
	})

	if n := e.count(t, "SELECT count(*) FROM tasks WHERE queue = $1 AND task_name = 'chargePayment'", e.queue); n != 1 {
		t.Errorf("chargePayment should only have run once, found %d child tasks", n)
	}
}

func TestRunTaskReturnsChildFailure(t *testing.T) {
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	parent := e.runningDurableTask(t, 0, 3)
	e.finishQueuedChildren(ctx, "", "card declined")

	try(t, func() {
		_, err := e.rawDC(ctx, parent).RunTask(ctx, "chargePayment", []byte(`{}`))
		if err == nil || !strings.Contains(err.Error(), "card declined") {
			t.Errorf("expected the child's failure to be returned, got: %v", err)
		}
	})
}

// Step 7: invoke
func TestInvokeCallsRegularFunctionWithPlainContext(t *testing.T) {
	e := setup(t)
	task := e.runningDurableTask(t, 0, 3)

	try(t, func() {
		out, err := e.w.invoke(context.Background(), task, func(ctx context.Context, input []byte) ([]byte, error) {
			if _, ok := ctx.(DurableContext); ok {
				t.Error("regular functions should not receive a DurableContext")
			}
			return []byte(`{"from":"regular"}`), nil
		}, nil)

		if err != nil || !jsonEqual(out, `{"from":"regular"}`) {
			t.Errorf("unexpected result: %s, %v", out, err)
		}
	})
}

func TestInvokeCallsDurableFunctionWithDurableContext(t *testing.T) {
	e := setup(t)
	task := e.runningDurableTask(t, 2, 3)

	skipUnless(t, "NewDurableContext (step 3)", func() {
		NewDurableContext(context.Background(), e.pool, e.queries, e.w.durableEventLog, task)
	})

	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "v")

	try(t, func() {
		out, err := e.w.invoke(ctx, task, nil, func(dctx DurableContext, input []byte) ([]byte, error) {
			if dctx.RetryCount() != 2 {
				t.Errorf("expected retry count 2, got %d", dctx.RetryCount())
			}
			if dctx.Value(key{}) != "v" {
				t.Error("the durable context should wrap the context passed to invoke")
			}
			return []byte(`{"from":"durable"}`), errors.New("durable failure")
		})

		if err == nil || err.Error() != "durable failure" {
			t.Errorf("errors from the function should be returned as is, got: %v", err)
		}
		if !jsonEqual(out, `{"from":"durable"}`) {
			t.Errorf("unexpected output: %s", out)
		}
	})
}

// Step 8: reassignStaleTask
func TestReassignStaleTaskEvictsDurableTaskWithoutLosingProgress(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	task := e.runningDurableTask(t, 0, 3)

	_, err := e.pool.Exec(ctx,
		"INSERT INTO durable_events (task_id, event_id, kind, key) VALUES ($1, 1, 'TASK_STARTED', 'k')", task.ID)
	if err != nil {
		t.Fatal(err)
	}

	try(t, func() {
		e.w.reassignStaleTask(ctx, e.pool, &sql.PollTasksOnInactiveWorkersRow{ID: task.ID, IsDurable: true})
	})

	r := e.getTask(t, task.ID)
	if r.status != "QUEUED" || r.hasWorker {
		t.Errorf("an evicted task should be queued and unassigned, got status=%s hasWorker=%v", r.status, r.hasWorker)
	}
	if r.retryCount != 0 {
		t.Errorf("eviction is not a failure: retry count should stay 0, got %d", r.retryCount)
	}
	if n := e.count(t, "SELECT count(*) FROM durable_events WHERE task_id = $1", task.ID); n != 1 {
		t.Errorf("the durable event log must be preserved, found %d events", n)
	}
}

func TestReassignStaleTaskRetriesRegularTask(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	task := e.runningRegularTask(t, 1)

	try(t, func() {
		e.w.reassignStaleTask(ctx, e.pool, &sql.PollTasksOnInactiveWorkersRow{ID: task.ID, IsDurable: false})
	})

	r := e.getTask(t, task.ID)
	if r.status != "QUEUED" || r.retryCount != 1 {
		t.Errorf("expected a retry (QUEUED, retry count 1), got status=%s retry_count=%d", r.status, r.retryCount)
	}
	if !strings.Contains(string(r.output), "inactive") {
		t.Errorf("the failure reason should be recorded, got: %s", r.output)
	}
}

func TestReassignStaleTaskFailsRegularTaskWithoutRetries(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	task := e.runningRegularTask(t, 0)

	try(t, func() {
		e.w.reassignStaleTask(ctx, e.pool, &sql.PollTasksOnInactiveWorkersRow{ID: task.ID, IsDurable: false})
	})

	if r := e.getTask(t, task.ID); r.status != "FAILED" {
		t.Errorf("expected FAILED, got %s", r.status)
	}
}

func (e *env) runningRegularTask(t *testing.T, maxRetries int64) *sql.Task {
	t.Helper()

	_, err := e.queries.CreateTask(context.Background(), e.pool, sql.CreateTaskParams{
		Queue:       e.queue,
		TaskName:    "regular",
		DisplayName: "regular",
		Input:       []byte(`{}`),
		MaxRetries:  maxRetries,
	})
	if err != nil {
		t.Fatal(err)
	}

	tasks, err := e.w.poll(context.Background(), e.queue, 1)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("failed to claim the task: %v", err)
	}

	return tasks[0]
}

// requireEngineSteps skips the end-to-end tests until the worker pieces they rely on exist.
// (A panic in one of the worker's background goroutines would otherwise crash the whole test run.)
func (e *env) requireEngineSteps(t *testing.T) {
	t.Helper()

	skipUnless(t, "RegisterDurableFunction (step 1)", func() {
		e.w.RegisterDurableFunction("preflight", func(ctx DurableContext, in []byte) ([]byte, error) { return nil, nil })
	})
	skipUnless(t, "getFunction (step 2)", func() { e.w.getFunction("preflight", true) })
	skipUnless(t, "reassignStaleTask (step 8)", func() {
		e.w.reassignStaleTask(context.Background(), e.pool, &sql.PollTasksOnInactiveWorkersRow{ID: -1, IsDurable: true})
	})
}

// waitForCompleted waits for the task to complete, and fails fast if it ends up FAILED.
func (e *env) waitForCompleted(t *testing.T, id int64, timeout time.Duration) taskRow {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var r taskRow

	for time.Now().Before(deadline) {
		r = e.getTask(t, id)

		switch r.status {
		case "COMPLETED":
			return r
		case "FAILED":
			t.Fatalf("task %d failed: %s", id, r.output)
		}

		time.Sleep(100 * time.Millisecond)
	}

	t.Fatalf("task %d: expected COMPLETED, still %s after %s", id, r.status, timeout)
	return r
}

// Everything together: a worker running a real durable task.
func (e *env) startWorker(t *testing.T) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		_ = e.w.Start(ctx, e.queue)
	}()

	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	})
}

func (e *env) enqueueDurable(t *testing.T, name string) *sql.Task {
	t.Helper()

	task, err := e.queries.CreateTask(context.Background(), e.pool, sql.CreateTaskParams{
		Queue:       e.queue,
		TaskName:    name,
		DisplayName: name,
		Input:       []byte(`{}`),
		MaxRetries:  3,
		IsDurable:   true,
	})
	if err != nil {
		t.Fatal(err)
	}

	return task
}

func TestWorkerRunsDurableTaskWithChildTasks(t *testing.T) {
	e := setup(t)
	e.requireEngineSteps(t)

	var charged, emailed atomic.Int32

	e.w.RegisterFunction("chargePayment", func(ctx context.Context, in []byte) ([]byte, error) {
		charged.Add(1)
		return []byte(`{"charged":true}`), nil
	})
	e.w.RegisterFunction("sendConfirmationEmail", func(ctx context.Context, in []byte) ([]byte, error) {
		emailed.Add(1)
		return []byte(`{}`), nil
	})
	e.w.RegisterDurableFunction("processOrder", func(ctx DurableContext, in []byte) ([]byte, error) {
		if _, err := ctx.RunTask(ctx, "chargePayment", []byte(`{}`)); err != nil {
			return nil, err
		}
		if _, err := ctx.RunTask(ctx, "sendConfirmationEmail", []byte(`{}`)); err != nil {
			return nil, err
		}
		return []byte(`{"result":"done"}`), nil
	})

	task := e.enqueueDurable(t, "processOrder")
	e.startWorker(t)

	r := e.waitForCompleted(t, task.ID, 25*time.Second)

	if !jsonEqual(r.output, `{"result":"done"}`) {
		t.Errorf("unexpected output: %s", r.output)
	}
	if charged.Load() != 1 || emailed.Load() != 1 {
		t.Errorf("each child task should run once, charged=%d emailed=%d", charged.Load(), emailed.Load())
	}
	if n := e.count(t, "SELECT count(*) FROM durable_events WHERE task_id = $1", task.ID); n != 2 {
		t.Errorf("expected 2 durable events, got %d", n)
	}
}

func TestWorkerResumesDurableTaskAfterCrashWithoutRepeatingSteps(t *testing.T) {
	e := setup(t)
	e.requireEngineSteps(t)

	var charged, emailed, runs atomic.Int32

	e.w.RegisterFunction("chargePayment", func(ctx context.Context, in []byte) ([]byte, error) {
		charged.Add(1)
		return []byte(`{}`), nil
	})
	e.w.RegisterFunction("sendConfirmationEmail", func(ctx context.Context, in []byte) ([]byte, error) {
		emailed.Add(1)
		return []byte(`{}`), nil
	})
	e.w.RegisterDurableFunction("processOrder", func(ctx DurableContext, in []byte) ([]byte, error) {
		runs.Add(1)

		if _, err := ctx.RunTask(ctx, "chargePayment", []byte(`{}`)); err != nil {
			return nil, err
		}

		if ctx.RetryCount() < 1 {
			panic("simulated crash halfway through processOrder")
		}

		if _, err := ctx.RunTask(ctx, "sendConfirmationEmail", []byte(`{}`)); err != nil {
			return nil, err
		}

		return []byte(`{"result":"done"}`), nil
	})

	task := e.enqueueDurable(t, "processOrder")
	e.startWorker(t)

	r := e.waitForCompleted(t, task.ID, 40*time.Second)

	if r.retryCount != 1 || runs.Load() != 2 {
		t.Errorf("expected the function to run twice (1 retry), got retry_count=%d runs=%d", r.retryCount, runs.Load())
	}
	if charged.Load() != 1 {
		t.Errorf("chargePayment completed before the crash, so it must not run again: ran %d times", charged.Load())
	}
	if emailed.Load() != 1 {
		t.Errorf("sendConfirmationEmail should run once, ran %d times", emailed.Load())
	}
}
