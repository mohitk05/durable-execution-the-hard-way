//go:build ignore

// Reference solution for lesson 07. Try the challenge first!
// This file is excluded from the build. To check it, copy it over the file of the same name in the lesson directory
// and delete these first lines (the build tag and this comment).

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/07-durable-tasks/sql"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

const (
	INACTIVITY_THRESHOLD_SECONDS   = 10
	POLL_INTERVAL                  = 1 * time.Second
	WORKER_HEARTBEAT_INTERVAL      = 4 * time.Second
	STALE_WORKER_TICK_INTERVAL     = 5 * time.Second
	SCHEDULE_TIMEOUT_TICK_INTERVAL = 5 * time.Second
)

// TaskFunction is called by the worker when it receives a task. Inputs and outputs are assumed
// to be JSON byte slices.
type TaskFunction func(ctx context.Context, input []byte) (output []byte, err error)

type DurableTaskFunction func(ctx DurableContext, input []byte) (output []byte, err error)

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

	durableEventLog *DurableEventLogImpl

	id uuid.UUID

	sem         chan struct{}
	concurrency int32

	functions        sync.Map
	durableFunctions sync.Map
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
		pool:             pool,
		queries:          queries,
		durableEventLog:  NewDurableEventLogRepository(pool, queries),
		sem:              make(chan struct{}, concurrency),
		concurrency:      concurrency,
		functions:        sync.Map{},
		durableFunctions: sync.Map{},
		id:               worker.ID,
	}, nil
}

// RegisterFunction maps a given function by name to a function definition
func (w *Worker) RegisterFunction(name string, fn TaskFunction) {
	w.functions.Store(name, fn)
}

func (w *Worker) RegisterDurableFunction(name string, fn DurableTaskFunction) {
	w.durableFunctions.Store(name, fn)
}

// Start begins a new polling ticker which periodically calls PollTasks to query for new
// tasks from the given queue
func (w *Worker) Start(ctx context.Context, queue string) error {
	eg := errgroup.Group{}

	eg.Go(func() error {
		return w.runPoller(ctx, queue)
	})

	eg.Go(func() error {
		return w.runWorkerHeartbeat(ctx)
	})

	eg.Go(func() error {
		return w.runStaleWorkerReassignment(ctx)
	})

	eg.Go(func() error {
		return w.runSchedulingTimeout(ctx)
	})

	return eg.Wait()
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
			_, err := w.queries.UpdateWorkerHeartbeat(ctx, w.pool, w.id)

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

func (w *Worker) reassignStaleWorkers(ctx context.Context) error {
	tx, err := w.pool.Begin(ctx)

	if err != nil {
		return err
	}

	defer tx.Rollback(ctx)

	tasks, err := w.queries.PollTasksOnInactiveWorkers(ctx, tx, INACTIVITY_THRESHOLD_SECONDS)

	if err != nil {
		return fmt.Errorf("failed to poll for tasks on inactive workers: %w", err)
	}

	for _, task := range tasks {
		w.reassignStaleTask(ctx, tx, task)
	}

	return tx.Commit(ctx)
}

// reassignStaleTask handles a single task which was running on an inactive worker. Durable tasks
// are evicted (put back in the queue without touching their event log or retry count), while
// regular tasks are retried like any other task failure.
func (w *Worker) reassignStaleTask(ctx context.Context, tx sql.DBTX, task *sql.PollTasksOnInactiveWorkersRow) {
	if task.IsDurable {
		// eviction: preserve event log, no retry_count bump
		_, err := w.queries.ReassignTask(ctx, tx, task.ID)

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Error("failed to evict durable task from inactive worker", "task_id", task.ID, "error", err)
			}
			return
		}

		slog.Info("evicted durable task from inactive worker", "task_id", task.ID)
	} else {
		// retry: same code path as a regular task failure
		errJson, err := json.Marshal(TaskError{
			Err: "worker became inactive before task completed",
		})

		if err != nil {
			slog.Error("failed to marshal task error for stale-worker reassignment", "task_id", task.ID, "error", err)
			return
		}

		_, err = w.queries.UpdateTaskFailed(ctx, tx, sql.UpdateTaskFailedParams{
			ID:          task.ID,
			Isretryable: true,
			Output:      errJson,
		})

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Error("failed to retry regular task from inactive worker", "task_id", task.ID, "error", err)
			}
			return
		}

		slog.Info("reassigned regular task from inactive worker as retry", "task_id", task.ID)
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

func (w *Worker) processSchedulingTimeouts(ctx context.Context) error {
	tx, err := w.pool.Begin(ctx)

	if err != nil {
		return err
	}

	defer tx.Rollback(ctx)

	tasks, err := w.queries.PollTasksPastScheduleTimeout(ctx, tx)

	if err != nil {
		return fmt.Errorf("failed to poll for tasks past schedule timeout: %w", err)
	}

	errJson, err := json.Marshal(TaskError{
		Err: "task was not picked up by a worker within the scheduled time limit",
	})

	if err != nil {
		return fmt.Errorf("failed to marshal task error: %w", err)
	}

	for _, task := range tasks {
		_, err := w.queries.UpdateTaskFailed(ctx, tx, sql.UpdateTaskFailedParams{
			Isretryable: false,
			ID:          task,
			Output:      errJson,
		})

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Error("failed to fail task past schedule timeout", "task_id", task, "error", err)
			}
			continue
		}

		slog.Info("failed task past schedule timeout", "task_id", task)
	}

	return tx.Commit(ctx)
}

func (w *Worker) getFunction(name string, isDurable bool) (TaskFunction, DurableTaskFunction, bool) {
	if isDurable {
		fn, ok := w.durableFunctions.Load(name)

		if ok {
			return nil, fn.(DurableTaskFunction), true
		}

		return nil, nil, false
	}

	fn, ok := w.functions.Load(name)

	if ok {
		return fn.(TaskFunction), nil, true
	}

	return nil, nil, false
}

func (w *Worker) dispatch(ctx context.Context, task *sql.Task) {
	fn, durableFn, ok := w.getFunction(task.TaskName, task.IsDurable)

	if !ok {
		funcKind := "regular"
		if task.IsDurable {
			funcKind = "durable"
		}

		_, err := w.markAsFailed(ctx, task.ID, fmt.Errorf("no %s function registered for name: %s", funcKind, task.TaskName), false)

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

		// initialize a new context for the function with a timeout value
		var (
			fnCtx  context.Context
			cancel context.CancelFunc
		)

		if task.TimeoutNano.Valid {
			fnCtx, cancel = context.WithTimeout(ctx, time.Duration(task.TimeoutNano.Int64))
		} else {
			fnCtx, cancel = context.WithCancel(ctx)
		}

		defer cancel()

		wasTimedOut := false
		wasTimedOutMu := sync.Mutex{}

		// we must track cancellations in a separate goroutine, since the function may not return immediately when the
		// function is cancelled
		go func() {
			<-fnCtx.Done()

			if errors.Is(fnCtx.Err(), context.DeadlineExceeded) {
				slog.Error("task timed out", "task_id", task.ID)

				_, err := w.markAsFailed(ctx, task.ID, fmt.Errorf("task timed out after %d nanoseconds", task.TimeoutNano.Int64), true)

				if err != nil {
					if !errors.Is(err, context.Canceled) {
						slog.Error("failed to mark task as failed after timeout", "task_id", task.ID, "error", err)
					}
				} else {
					wasTimedOutMu.Lock()
					wasTimedOut = true
					wasTimedOutMu.Unlock()
				}
			}
		}()

		out, err := w.invoke(fnCtx, task, fn, durableFn)

		// if the task was already failed by the timeout goroutine, don't double-handle it
		wasTimedOutMu.Lock()
		if wasTimedOut {
			wasTimedOutMu.Unlock()
			return
		}
		wasTimedOutMu.Unlock()

		// if the task errors, mark it as errored in the database
		if err != nil {
			var nre NonRetryableError
			isNonRetryable := errors.As(err, &nre)

			_, err = w.markAsFailed(ctx, task.ID, err, !isNonRetryable)

			if err != nil && !errors.Is(err, context.Canceled) {
				slog.Error("failed to mark task as failed", "task_id", task.ID, "error", err)
			}

			return
		}

		// if the task completes successfully, mark it as completed in the database
		_, err = w.markAsCompleted(ctx, task.ID, out)

		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("failed to mark task as completed", "task_id", task.ID, "error", err)
		}
	}()
}

// invoke calls the task's function. Regular functions receive the plain context, while durable
// functions receive a DurableContext tied to this task and its event log.
func (w *Worker) invoke(ctx context.Context, task *sql.Task, fn TaskFunction, durableFn DurableTaskFunction) ([]byte, error) {
	if durableFn != nil {
		durableCtx := NewDurableContext(ctx, w.pool, w.queries, w.durableEventLog, task)
		return durableFn(durableCtx, task.Input)
	}

	if fn != nil {
		return fn(ctx, task.Input)
	}

	return nil, nil
}

func (w *Worker) markAsFailed(ctx context.Context, taskId int64, err error, isRetryable bool) (*sql.Task, error) {
	errJson, err := json.Marshal(TaskError{
		Err: err.Error(),
	})

	if err != nil {
		return nil, err
	}

	return w.queries.UpdateTaskFailed(ctx, w.pool, sql.UpdateTaskFailedParams{
		ID:          taskId,
		Isretryable: isRetryable,
		Output:      errJson,
	})
}

func (w *Worker) markAsCompleted(ctx context.Context, taskId int64, output []byte) (*sql.Task, error) {
	slog.Info("marking task as completed", "task_id", taskId)

	return w.queries.UpdateTaskCompleted(ctx, w.pool, sql.UpdateTaskCompletedParams{
		ID:     taskId,
		Output: output,
	})
}

func (w *Worker) poll(ctx context.Context, queue string, limit int32) ([]*sql.Task, error) {
	return w.queries.PollTasks(ctx, w.pool, sql.PollTasksParams{
		Limit: pgtype.Int4{
			Int32: limit,
			Valid: true,
		},
		Queue:    queue,
		WorkerID: &w.id,
	})
}
