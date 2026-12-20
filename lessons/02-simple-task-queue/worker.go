package main

// CHALLENGE: build the worker for a Postgres-backed task queue.
// Complete each STEP below, in order. Add imports as you need them.

import (
	"context"
	"sync"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/02-simple-task-queue/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TaskFunction is called by the worker when it receives a task. Inputs and outputs are assumed
// to be JSON byte slices.
type TaskFunction func(ctx context.Context, input []byte) (output []byte, err error)

// TaskError is the JSON shape stored in a failed task's output column.
type TaskError struct {
	Err string `json:"err"`
}

type Worker struct {
	pool    *pgxpool.Pool
	queries *sql.Queries

	functions sync.Map
}

func NewWorker(pool *pgxpool.Pool, queries *sql.Queries) *Worker {
	return &Worker{
		pool:      pool,
		queries:   queries,
		functions: sync.Map{},
	}
}

// RegisterFunction maps a given function by name to a function definition
func (w *Worker) RegisterFunction(name string, fn TaskFunction) {
	w.functions.Store(name, fn)
}

// getFunction looks up a registered function by name.
func (w *Worker) getFunction(name string) (TaskFunction, bool) {
	fn, ok := w.functions.Load(name)

	if !ok {
		return nil, false
	}

	return fn.(TaskFunction), true
}

// STEP 1: dequeue up to `limit` tasks from the queue and mark them RUNNING.
func (w *Worker) poll(ctx context.Context, queue string, limit int32) ([]*sql.Task, error) {
	panic("TODO: implement poll")
}

// STEP 2: record that a task completed, along with its output.
func (w *Worker) markAsCompleted(ctx context.Context, taskId int64, output []byte) (*sql.Task, error) {
	panic("TODO: implement markAsCompleted")
}

// STEP 3: record that a task failed, along with why (store a JSON-encoded TaskError).
func (w *Worker) markAsFailed(ctx context.Context, taskId int64, err error) (*sql.Task, error) {
	panic("TODO: implement markAsFailed")
}

// STEP 4: run the function registered for this task and record the outcome.
func (w *Worker) dispatch(ctx context.Context, task *sql.Task) {
	panic("TODO: implement dispatch")
}

// STEP 5: keep polling the queue and dispatching what you find, until ctx is cancelled.
func (w *Worker) Start(ctx context.Context, queue string) error {
	panic("TODO: implement Start")
}
