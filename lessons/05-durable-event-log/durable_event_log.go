package main

// CHALLENGE: build the durable event log: the record of every action a durable task has
// taken, so that it can resume from where it left off.
// Complete each STEP below, in order. Add imports as you need them.

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/05-durable-event-log/sql"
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

// STEP 1: lock the task row if (task id, retry count, worker id) is still its live running instance, otherwise return ErrDurableTaskNotAcquired.
func (r *DurableEventLogImpl) acquireEventLog(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) error {
	panic("TODO: implement acquireEventLog")
}

// STEP 2: return the event at (task id, event id), or nil with no error if there isn't one.
func (r *DurableEventLogImpl) getExistingEvent(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) (*sql.DurableEvent, error) {
	panic("TODO: implement getExistingEvent")
}

// STEP 3: append the event to the log, or return the existing one if it was already written. Only the lock holder may write.
func (r *DurableEventLogImpl) CreateDurableEvent(ctx context.Context, tx sql.DBTX, options CreateDurableEventOptions) (*sql.DurableEvent, error) {
	panic("TODO: implement CreateDurableEvent")
}
