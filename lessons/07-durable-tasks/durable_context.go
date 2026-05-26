package main

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/07-durable-tasks/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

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

func NewDurableContext(ctx context.Context, pool *pgxpool.Pool, queries *sql.Queries, eventLogRepo *DurableEventLogImpl, task *sql.Task) *DurableContextImpl {
	return &DurableContextImpl{
		Context:      ctx,
		pool:         pool,
		queries:      queries,
		eventLogRepo: eventLogRepo,
		taskId:       task.ID,
		workerId:     *task.WorkerID,
		retryCount:   task.RetryCount,
		queue:        task.Queue,
	}
}

func (c *DurableContextImpl) RetryCount() int64 {
	return c.retryCount
}

func (c *DurableContextImpl) RunTask(ctx context.Context, taskName string, in []byte) (out []byte, err error) {
	// start a tx
	tx, err := c.pool.Begin(ctx)

	if err != nil {
		return nil, err
	}

	defer tx.Rollback(ctx)

	// create durable event log entry
	event, err := c.eventLogRepo.CreateDurableEvent(ctx, tx, CreateDurableEventOptions{
		TaskID:          c.taskId,
		EventID:         c.eventId.Add(1),
		WorkerID:        c.workerId,
		RetryCount:      c.retryCount,
		Kind:            sql.DurableEventKindTASKSTARTED,
		Data:            in,
	})

	slog.Info("created durable event log entry for task", "task_id", c.taskId, "event_id", event.EventID)

	if err != nil {
		c.eventId.Add(-1)
		return nil, err
	}

	// create the child task
	task, err := c.queries.CreateTask(ctx, tx, sql.CreateTaskParams{
		Queue:       c.queue,
		TaskName:    taskName,
		DisplayName: taskName,
		Input:       in,
		IsDurable:   false,
	})

	if err != nil {
		c.eventId.Add(-1)
		return nil, err
	}

	// commit the tx
	err = tx.Commit(ctx)

	if err != nil {
		c.eventId.Add(-1)
		return nil, err
	}

	// wait for the child task to complete
	for {
		task, err = c.queries.GetTask(ctx, c.pool, task.ID)

		if err != nil {
			return nil, err
		}

		if task.Status == sql.TaskStatusCOMPLETED {
			break
		}

		time.Sleep(1 * time.Second)
	}

	return task.Output, nil
}
