//go:build ignore

// Reference solution for lesson 06. Try the challenge in ../durable_event_log.go first!
// This file is excluded from the build. To check it, copy it over ../durable_event_log.go
// and delete the build tag and this comment.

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

	// The task name to hash for the key, alongside the data. Including this means
	// that swapping the called task name in a retry (e.g. chargePayment ->
	// refundPayment) trips the non-determinism check even when the input is unchanged.
	TaskName string

	// Associated data to hash for the key
	Data []byte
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

func (r *DurableEventLogImpl) CreateDurableEvent(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) (*sql.DurableEvent, error) {
	// acquire a lock on the durable task
	_, err := r.queries.AcquireDurableTaskEventLog(ctx, tx, sql.AcquireDurableTaskEventLogParams{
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

	key := createKey(options.Kind, options.TaskName, options.Data)

	existingEvent, err := r.queries.GetDurableTaskEvent(ctx, tx, sql.GetDurableTaskEventParams{
		TaskID:  options.TaskID,
		EventID: options.EventID,
	})

	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		slog.Error("failed to get durable task event for creating durable event", "error", err)
		return nil, err
	} else if existingEvent != nil && !errors.Is(err, pgx.ErrNoRows) {
		if err := checkDeterminism(existingEvent, key); err != nil {
			slog.Warn("non-determinism detected for durable event, existing event has different key", "task_id", options.TaskID, "event_id", options.EventID)
			return nil, err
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

	return createdEvent, nil
}

// checkDeterminism returns NonDeterminismErr if the event already in the log has a different key
// than the one the current execution just computed.
func checkDeterminism(existing *sql.DurableEvent, key string) error {
	if existing.Key != key {
		return NonDeterminismErr
	}

	return nil
}

func createKey(kind sql.DurableEventKind, taskName string, data []byte) string {
	dataToHash := []byte(kind)
	dataToHash = append(dataToHash, 0x00)
	dataToHash = append(dataToHash, []byte(taskName)...)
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
