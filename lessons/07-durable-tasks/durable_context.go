package main

// CHALLENGE: durable tasks. Complete each STEP below, in order. Add imports as you need them.

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/07-durable-tasks/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

const CHILD_TASK_POLL_INTERVAL = 1 * time.Second

type DurableContext interface {
	context.Context

	RetryCount() int64

	RunTask(ctx context.Context, taskName string, in []byte) (out []byte, err error)
}

type DurableContextImpl struct {
	context.Context

	pool         *pgxpool.Pool
	queries      *sql.Queries
	eventLogRepo *DurableEventLogImpl

	eventId    atomic.Int64
	taskId     int64
	retryCount int64
	workerId   uuid.UUID
	queue      string
}

// STEP 3: create the DurableContext for a running durable task.
func NewDurableContext(ctx context.Context, pool *pgxpool.Pool, queries *sql.Queries, eventLogRepo *DurableEventLogImpl, task *sql.Task) *DurableContextImpl {
	panic("TODO: implement NewDurableContext")
}

func (c *DurableContextImpl) RetryCount() int64 {
	return c.retryCount
}

// STEP 4: record a TASK_STARTED event and create the child task, or reuse the child task if the event already exists. Returns the child task's id.
func (c *DurableContextImpl) startChildTask(ctx context.Context, taskName string, in []byte) (int64, error) {
	panic("TODO: implement startChildTask")
}

// STEP 5: wait until the child task has finished, then return its output, or an error if it failed.
func (c *DurableContextImpl) waitForChildTask(ctx context.Context, taskId int64) ([]byte, error) {
	panic("TODO: implement waitForChildTask")
}

// STEP 6: run another task as a durable step and return its output.
func (c *DurableContextImpl) RunTask(ctx context.Context, taskName string, in []byte) (out []byte, err error) {
	panic("TODO: implement RunTask")
}
