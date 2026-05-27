package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	event, alreadyExists, err := c.eventLogRepo.CreateDurableEvent(ctx, tx, CreateDurableEventOptions{
		TaskID:     c.taskId,
		EventID:    c.eventId.Add(1),
		WorkerID:   c.workerId,
		RetryCount: c.retryCount,
		Kind:       sql.DurableEventKindTASKSTARTED,
		TaskName:   taskName,
		Data:       in,
	})

	if err != nil {
		c.eventId.Add(-1)
		return nil, err
	}

	var taskId int64

	if alreadyExists {
		if !event.ChildTaskID.Valid {
			c.eventId.Add(-1)
			return nil, errors.New("durable event exists but has no associated child task id")
		}

		taskId = event.ChildTaskID.Int64
	} else {
		slog.Info("created durable event log entry for task", "task_id", c.taskId, "event_id", event.EventID)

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

		if err := c.queries.SetDurableEventChildTaskID(ctx, tx, sql.SetDurableEventChildTaskIDParams{
			Taskid:      c.taskId,
			Eventid:     event.EventID,
			Childtaskid: task.ID,
		}); err != nil {
			c.eventId.Add(-1)
			return nil, err
		}

		taskId = task.ID
	}

	// commit the tx
	err = tx.Commit(ctx)

	if err != nil {
		c.eventId.Add(-1)
		return nil, err
	}

	// wait for the child task to complete or fail
	var task *sql.Task

	for {
		task, err = c.queries.GetTask(ctx, c.pool, taskId)

		if err != nil {
			return nil, err
		}

		if task.Status == sql.TaskStatusCOMPLETED || task.Status == sql.TaskStatusFAILED {
			break
		}

		time.Sleep(CHILD_TASK_POLL_INTERVAL)
	}

	if task.Status == sql.TaskStatusFAILED {
		var taskErr TaskError

		if err := json.Unmarshal(task.Output, &taskErr); err != nil {
			return nil, fmt.Errorf("child task %d failed (unparseable error output): %w", taskId, err)
		}

		return nil, fmt.Errorf("child task %d failed: %s", taskId, taskErr.Err)
	}

	return task.Output, nil
}
