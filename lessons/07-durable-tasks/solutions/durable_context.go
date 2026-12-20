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

// RunTask runs another task as a step of this durable task, and waits for its result.
func (c *DurableContextImpl) RunTask(ctx context.Context, taskName string, in []byte) (out []byte, err error) {
	childTaskId, err := c.startChildTask(ctx, taskName, in)

	if err != nil {
		return nil, err
	}

	return c.waitForChildTask(ctx, childTaskId)
}

// startChildTask records a TASK_STARTED event in the durable event log and, if this is the first
// time this event has been seen, creates the child task. If the event already exists (we are
// replaying after a retry), it returns the id of the child task which was created before.
func (c *DurableContextImpl) startChildTask(ctx context.Context, taskName string, in []byte) (int64, error) {
	// start a tx
	tx, err := c.pool.Begin(ctx)

	if err != nil {
		return 0, err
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
		return 0, err
	}

	var taskId int64

	if alreadyExists {
		if !event.ChildTaskID.Valid {
			c.eventId.Add(-1)
			return 0, errors.New("durable event exists but has no associated child task id")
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
			return 0, err
		}

		if err := c.queries.SetDurableEventChildTaskID(ctx, tx, sql.SetDurableEventChildTaskIDParams{
			Taskid:      c.taskId,
			Eventid:     event.EventID,
			Childtaskid: task.ID,
		}); err != nil {
			c.eventId.Add(-1)
			return 0, err
		}

		taskId = task.ID
	}

	// commit the tx
	err = tx.Commit(ctx)

	if err != nil {
		c.eventId.Add(-1)
		return 0, err
	}

	return taskId, nil
}

// waitForChildTask polls the database until the child task completes or fails, and returns its
// output (or an error if it failed).
func (c *DurableContextImpl) waitForChildTask(ctx context.Context, taskId int64) ([]byte, error) {
	var (
		task *sql.Task
		err  error
	)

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
