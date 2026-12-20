//go:build ignore

// Reference solution for lesson 05. Try the challenge in ../durable_event_log.go first!
// This file is excluded from the build. To check it, copy it over ../durable_event_log.go
// and delete these first lines (the build tag and this comment).
//
// Note: the README walks through CreateDurableEvent as one function. Here it is split into
// acquireEventLog (step 1), getExistingEvent (step 2) and CreateDurableEvent (step 3) so each
// piece can be tested on its own. The behaviour is the same.

package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/05-durable-event-log/sql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrDurableTaskNotAcquired = errors.New("durable task event log lock not acquired; task may have been evicted")

type CreateDurableEventOptions struct {
	TaskID     int64
	EventID    int64
	WorkerID   uuid.UUID
	RetryCount int64
	Kind       sql.DurableEventKind
}

type DurableEventLogImpl struct {
	queries *sql.Queries
	pool    *pgxpool.Pool
}

func NewDurableEventLogRepository(pool *pgxpool.Pool, queries *sql.Queries) *DurableEventLogImpl {
	return &DurableEventLogImpl{
		queries: queries,
		pool:    pool,
	}
}

// acquireEventLog locks the task row, but only if this (task, retry count, worker) is still
// the live instance of the task.
func (r *DurableEventLogImpl) acquireEventLog(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) error {
	_, err := r.queries.AcquireDurableTaskEventLog(ctx, tx, sql.AcquireDurableTaskEventLogParams{
		Taskid:     options.TaskID,
		Retrycount: options.RetryCount,
		Workerid:   options.WorkerID,
	})

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			slog.Info("no durable task found to acquire lock for creating durable event", "task_id", options.TaskID, "retry_count", options.RetryCount)
			return ErrDurableTaskNotAcquired
		}

		slog.Error("failed to acquire lock on durable task for creating durable event", "error", err)
		return err
	}

	return nil
}

// getExistingEvent returns the event at (task id, event id), or nil if there isn't one.
func (r *DurableEventLogImpl) getExistingEvent(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) (*sql.DurableEvent, error) {
	existingEvent, err := r.queries.GetDurableTaskEvent(ctx, tx, sql.GetDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
	})

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}

		slog.Error("failed to get durable task event for creating durable event", "error", err)
		return nil, err
	}

	return existingEvent, nil
}

func (r *DurableEventLogImpl) CreateDurableEvent(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) (*sql.DurableEvent, error) {
	// acquire a lock on the durable task
	if err := r.acquireEventLog(ctx, tx, options); err != nil {
		return nil, err
	}

	existingEvent, err := r.getExistingEvent(ctx, tx, options)

	if err != nil {
		return nil, err
	}

	if existingEvent != nil {
		slog.Info("durable event already exists for task, returning existing event", "task_id", options.TaskID, "event_id", options.EventID)
		return existingEvent, nil
	}

	createdEvent, err := r.queries.CreateDurableTaskEvent(ctx, tx, sql.CreateDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
		Kind:    options.Kind,
	})

	if err != nil {
		slog.Error("failed to create durable event for task", "error", err)
		return nil, err
	}

	return createdEvent, nil
}
