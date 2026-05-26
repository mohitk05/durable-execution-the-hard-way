package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/06-non-determinism/sql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var NonDeterminismErr = errors.New("non-determinism detected for durable event")

var ErrDurableTaskNotAcquired = errors.New("durable task event log lock not acquired; task may have been evicted")

type CreateDurableEventOptions struct {
	TaskID     int64
	EventID    int64
	WorkerID   uuid.UUID
	RetryCount int64
	Kind       sql.DurableEventKind

	// Associated data to hash for the key
	Data []byte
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

	key := createKey(options.Kind, options.Data)

	existingEvent, err := r.queries.GetDurableTaskEvent(ctx, tx, sql.GetDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
	})

	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		slog.Error("failed to get durable task event for creating durable event", "error", err)
		return nil, err
	} else if existingEvent != nil && !errors.Is(err, pgx.ErrNoRows) {
		if existingEvent.Key != key {
			slog.Warn("non-determinism detected for durable event, existing event has different key", "task_id", options.TaskID, "event_id", options.EventID)
			return nil, NonDeterminismErr
		}

		slog.Info("durable event already exists for task, returning existing event", "task_id", options.TaskID, "event_id", options.EventID)
		return existingEvent, nil
	}

	createdEvent, err := r.queries.CreateDurableTaskEvent(ctx, tx, sql.CreateDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
		Kind:    options.Kind,
		Key:     key,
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

func createKey(kind sql.DurableEventKind, data []byte) string {
	dataToHash := []byte(kind)
	dataToHash = append(dataToHash, 0x00)

	if data != nil {
		dataToHash = append(dataToHash, data...)
	}

	h := sha256.New()
	h.Write(dataToHash)
	hashBytes := h.Sum(nil)
	key := make([]byte, hex.EncodedLen(len(hashBytes)))
	hex.Encode(key, hashBytes)

	return string(key)
}
