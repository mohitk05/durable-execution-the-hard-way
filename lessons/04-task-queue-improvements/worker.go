package main

// CHALLENGE: extend the task queue with retries, timeouts, worker heartbeats and priorities.
// Complete each STEP below, in order. Add imports as you need them.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/04-task-queue-improvements/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

const INACTIVITY_THRESHOLD_SECONDS = 10

// these are variables (not constants) so that tests can shorten them
var (
	POLL_INTERVAL                  = 1 * time.Second
	WORKER_HEARTBEAT_INTERVAL      = 4 * time.Second
	STALE_WORKER_TICK_INTERVAL     = 5 * time.Second
	SCHEDULE_TIMEOUT_TICK_INTERVAL = 5 * time.Second
)

// TaskFunction is called by the worker when it receives a task. Inputs and outputs are assumed
// to be JSON byte slices.
type TaskFunction func(ctx context.Context, input []byte) (output []byte, err error)

type NonRetryableError struct {
	Err error
}

func (e NonRetryableError) Error() string {
	return e.Err.Error()
}

func (e NonRetryableError) Unwrap() error {
	return e.Err
}

type TaskError struct {
	Err string `json:"err"`
}

type Worker struct {
	pool    *pgxpool.Pool
	queries *sql.Queries

	id uuid.UUID

	sem         chan struct{}
	concurrency int32

	functions sync.Map
}

func NewWorker(pool *pgxpool.Pool, queries *sql.Queries, concurrency int32) (*Worker, error) {
	// create the worker, using the hostname as the display name for the worker
	hostname, err := os.Hostname()

	if err != nil {
		hostname = "unknown"
	}

	worker, err := queries.CreateWorker(context.Background(), pool, hostname)

	if err != nil {
		return nil, fmt.Errorf("failed to create worker: %w", err)
	}

	return &Worker{
		pool:        pool,
		queries:     queries,
		sem:         make(chan struct{}, concurrency),
		concurrency: concurrency,
		functions:   sync.Map{},
		id:          worker.ID,
	}, nil
}

// RegisterFunction maps a given function by name to a function definition
func (w *Worker) RegisterFunction(name string, fn TaskFunction) {
	w.functions.Store(name, fn)
}

func (w *Worker) Drain() error {
	for range cap(w.sem) {
		w.sem <- struct{}{}
	}

	return nil
}

func (w *Worker) runPoller(ctx context.Context, queue string) error {
	t := time.NewTicker(POLL_INTERVAL)

	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			tasks, err := w.poll(ctx, queue, w.concurrency-int32(len(w.sem)))

			if err != nil {
				if !errors.Is(err, context.Canceled) {
					slog.Error("failed to poll for tasks", "error", err)
				}
				continue
			}

			for _, task := range tasks {
				w.dispatch(ctx, task)
			}
		}
	}
}

func (w *Worker) runWorkerHeartbeat(ctx context.Context) error {
	heartbeatTicker := time.NewTicker(WORKER_HEARTBEAT_INTERVAL)
	defer heartbeatTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-heartbeatTicker.C:
			err := w.sendHeartbeat(ctx)

			if err != nil && !errors.Is(err, context.Canceled) {
				slog.Error("failed to update worker heartbeat", "worker_id", w.id, "error", err)
			}
		}
	}
}

func (w *Worker) runStaleWorkerReassignment(ctx context.Context) error {
	staleWorkerTicker := time.NewTicker(STALE_WORKER_TICK_INTERVAL)
	defer staleWorkerTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-staleWorkerTicker.C:
			if err := w.reassignStaleWorkers(ctx); err != nil && !errors.Is(err, context.Canceled) {
				slog.Error("failed to reassign stale worker tasks", "error", err)
			}
		}
	}
}

func (w *Worker) runSchedulingTimeout(ctx context.Context) error {
	scheduleTimeoutTicker := time.NewTicker(SCHEDULE_TIMEOUT_TICK_INTERVAL)
	defer scheduleTimeoutTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-scheduleTimeoutTicker.C:
			if err := w.processSchedulingTimeouts(ctx); err != nil && !errors.Is(err, context.Canceled) {
				slog.Error("failed to process scheduling task timeouts", "error", err)
			}
		}
	}
}

func (w *Worker) getFunction(name string) (TaskFunction, bool) {
	fn, ok := w.functions.Load(name)

	if !ok {
		return nil, false
	}

	return fn.(TaskFunction), true
}

func (w *Worker) dispatch(ctx context.Context, task *sql.Task) {
	fn, ok := w.getFunction(task.TaskName)

	if !ok {
		_, err := w.markAsFailed(ctx, task.ID, fmt.Errorf("no function registered for name: %s", task.TaskName), false)

		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("failed to mark task as failed", "task_id", task.ID, "error", err)
		}

		return
	}

	w.sem <- struct{}{}

	go func() {
		defer func() {
			// panic-recover middleware in case the function panics
			if r := recover(); r != nil {
				err, ok := r.(error)

				if !ok {
					err = fmt.Errorf("panic: %v", r)
				}

				_, err = w.markAsFailed(ctx, task.ID, err, true)

				if err != nil && !errors.Is(err, context.Canceled) {
					slog.Error("failed to mark task as failed after panic", "task_id", task.ID, "error", err)
				}
			}

			<-w.sem
		}()

		w.runTask(ctx, task, fn)
	}()
}

func (w *Worker) markAsCompleted(ctx context.Context, taskId int64, output []byte) (*sql.Task, error) {
	slog.Info("marking task as completed", "task_id", taskId)

	return w.queries.UpdateTaskCompleted(ctx, w.pool, sql.UpdateTaskCompletedParams{
		ID:     taskId,
		Output: output,
	})
}

// STEP 1: claim up to `limit` tasks from the queue for this worker, highest priority first.
func (w *Worker) poll(ctx context.Context, queue string, limit int32) ([]*sql.Task, error) {
	panic("TODO: implement poll")
}

// STEP 2: record that a task failed, along with why (a JSON-encoded TaskError). If the failure is retryable
// and the task has retries left, it should go back in the queue instead of being failed for good.
func (w *Worker) markAsFailed(ctx context.Context, taskId int64, err error, isRetryable bool) (*sql.Task, error) {
	panic("TODO: implement markAsFailed")
}

// STEP 3: run fn for the task and record the outcome. The task's execution timeout (if any) must be enforced,
// and a NonRetryableError must not be retried.
func (w *Worker) runTask(ctx context.Context, task *sql.Task, fn TaskFunction) {
	panic("TODO: implement runTask")
}

// STEP 4: let the database know this worker is still alive.
func (w *Worker) sendHeartbeat(ctx context.Context) error {
	panic("TODO: implement sendHeartbeat")
}

// STEP 5: put tasks that are running on workers which stopped sending heartbeats back in the queue.
func (w *Worker) reassignStaleWorkers(ctx context.Context) error {
	panic("TODO: implement reassignStaleWorkers")
}

// STEP 6: fail queued tasks which were not picked up before their scheduling timeout.
func (w *Worker) processSchedulingTimeouts(ctx context.Context) error {
	panic("TODO: implement processSchedulingTimeouts")
}

// STEP 7: run everything this worker needs in the background (polling, heartbeats, stale worker reassignment,
// scheduling timeouts) until ctx is cancelled.
func (w *Worker) Start(ctx context.Context, queue string) error {
	panic("TODO: implement Start")
}
