package main

// CHALLENGE: add worker slots to the task queue worker.
// Complete each STEP below, in order. Everything else is carried over from lesson 02.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/03-limiting-concurrent-tasks/sql"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TaskFunction is called by the worker when it receives a task. Inputs and outputs are assumed
// to be JSON byte slices.
type TaskFunction func(ctx context.Context, input []byte) (output []byte, err error)

type TaskError struct {
	Err string `json:"err"`
}

type Worker struct {
	pool    *pgxpool.Pool
	queries *sql.Queries

	sem         chan struct{}
	concurrency int32

	functions sync.Map
}

// STEP 1: create a worker which runs at most `concurrency` tasks at once.
func NewWorker(pool *pgxpool.Pool, queries *sql.Queries, concurrency int32) *Worker {
	panic("TODO: implement NewWorker")
}

// RegisterFunction maps a given function by name to a function definition
func (w *Worker) RegisterFunction(name string, fn TaskFunction) {
	w.functions.Store(name, fn)
}

// Start begins a new polling ticker which periodically calls PollTasks to query for new
// tasks from the given queue
func (w *Worker) Start(ctx context.Context, queue string) error {
	t := time.NewTicker(1 * time.Second)

	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			// STEP 2: don't poll for more tasks than there are free slots on this worker.
			tasks, err := w.poll(ctx, queue, 100)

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

// STEP 4: block until every running task has finished, and stop the worker from
// taking on any more work.
func (w *Worker) Drain() error {
	panic("TODO: implement Drain")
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
		_, err := w.markAsFailed(ctx, task.ID, fmt.Errorf("no function registered for name: %s", task.TaskName))

		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("failed to mark task as failed", "task_id", task.ID, "error", err)
		}

		return
	}

	// STEP 3: a running task must hold a slot until it finishes.

	go func() {
		defer func() {
			// panic-recover middleware in case the function panics
			if r := recover(); r != nil {
				err, ok := r.(error)

				if !ok {
					err = fmt.Errorf("panic: %v", r)
				}

				_, err = w.markAsFailed(ctx, task.ID, err)

				if err != nil && !errors.Is(err, context.Canceled) {
					slog.Error("failed to mark task as failed after panic", "task_id", task.ID, "error", err)
				}
			}

		}()

		out, err := fn(ctx, task.Input)

		// if the task errors, mark it as errored in the database
		if err != nil {
			_, err = w.markAsFailed(ctx, task.ID, err)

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

func (w *Worker) markAsFailed(ctx context.Context, taskId int64, err error) (*sql.Task, error) {
	errJson, err := json.Marshal(TaskError{
		Err: err.Error(),
	})

	if err != nil {
		return nil, err
	}

	return w.queries.MarkTaskFinalized(ctx, w.pool, sql.MarkTaskFinalizedParams{
		ID:     taskId,
		Status: sql.TaskStatusFAILED,
		Output: errJson,
	})
}

func (w *Worker) markAsCompleted(ctx context.Context, taskId int64, output []byte) (*sql.Task, error) {
	return w.queries.MarkTaskFinalized(ctx, w.pool, sql.MarkTaskFinalizedParams{
		ID:     taskId,
		Status: sql.TaskStatusCOMPLETED,
		Output: output,
	})
}

func (w *Worker) poll(ctx context.Context, queue string, limit int32) ([]*sql.Task, error) {
	return w.queries.PollTasks(ctx, w.pool, sql.PollTasksParams{
		Limit: pgtype.Int4{
			Int32: limit,
			Valid: true,
		},
		Queue: queue,
	})
}
