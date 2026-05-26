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

type DurableEventLogRepository interface {
	CreateDurableEvent(ctx context.Context, options CreateDurableEventOptions) (*sql.DurableEvent, error)
}

type DurableEventLogImpl struct {
	queries *sql.Queries
	pool    *pgxpool.Pool
}

func NewDurableEventLogRepository(pool *pgxpool.Pool, queries *sql.Queries) DurableEventLogRepository {
	return &DurableEventLogImpl{
		queries: queries,
		pool:    pool,
	}
}

func (r *DurableEventLogImpl) CreateDurableEvent(ctx context.Context, options CreateDurableEventOptions) (*sql.DurableEvent, error) {
	tx, err := r.pool.Begin(ctx)

	if err != nil {
		slog.Error("failed to begin transaction for creating durable event", "error", err)
		return nil, err
	}

	defer tx.Rollback(ctx)

	// acquire a lock on the durable task
	_, err = r.queries.AcquireDurableTaskEventLog(ctx, tx, sql.AcquireDurableTaskEventLogParams{
		Taskid:     options.TaskID,
		Retrycount: options.RetryCount,
		Workerid:   options.WorkerID,
	})

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			slog.Info("no durable task found to acquire lock for creating durable event", "task_id", options.TaskID, "retry_count", options.RetryCount)
			return nil, ErrDurableTaskNotAcquired
		}

		slog.Error("failed to acquire lock on durable task for creating durable event", "error", err)
		return nil, err
	}

	existingEvent, err := r.queries.GetDurableTaskEvent(ctx, tx, sql.GetDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
	})

	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		slog.Error("failed to get durable task event for creating durable event", "error", err)
		return nil, err
	} else if existingEvent != nil && !errors.Is(err, pgx.ErrNoRows) {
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

	err = tx.Commit(ctx)

	if err != nil {
		slog.Error("failed to commit transaction for creating durable event", "error", err)
		return nil, err
	}

	return createdEvent, nil
}
