package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/google/uuid"
	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/06-non-determinism/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	dbUrl := os.Getenv("DATABASE_URL")

	if dbUrl == "" {
		panic("DATABASE_URL environment variable is not set")
	}

	conf, err := pgxpool.ParseConfig(dbUrl)

	if err != nil {
		panic(err)
	}

	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_06"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)

	if err != nil {
		panic(err)
	}

	defer pool.Close()

	queries := sql.New()

	task := createTask(context.Background(), queries, pool)

	slog.Info("running first execution, durable events will be created")
	runFirstExecution(context.Background(), queries, pool, task)
	slog.Info("first execution completed, durable events created")

	slog.Info("running second execution, existing durable events will be used")
	runSecondExecution(context.Background(), queries, pool, task)
	slog.Info("second execution completed, existing durable events were used")
}

func createTask(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool) *sql.Task {
	workerID := uuid.New()

	// create a durable task
	input, err := json.Marshal(map[string]string{
		"message": "Hello, world!",
	})

	if err != nil {
		panic(err)
	}

	task, err := queries.CreateTask(context.Background(), pool, sql.CreateTaskParams{
		Queue:       "default",
		TaskName:    "example_task",
		DisplayName: "example_task",
		Input:       input,
		IsDurable:   true,
	})

	if err != nil {
		panic(err)
	}

	_, err = queries.PollTasks(ctx, pool, sql.PollTasksParams{
		Queue:    "default",
		WorkerID: &workerID,
	})

	if err != nil {
		panic(err)
	}

	task, err = queries.GetTask(ctx, pool, task.ID)

	if err != nil {
		panic(err)
	}

	return task
}

func runFirstExecution(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool, task *sql.Task) {

	// create two events during the first execution
	firstEventOpt := CreateDurableEventOptions{
		TaskID:     task.ID,
		EventID:    0,
		WorkerID:   *task.WorkerID,
		RetryCount: 0,
		Kind:       sql.DurableEventKindTASKSTARTED,
		Data:       []byte("1"),
	}

	secondEventOpt := CreateDurableEventOptions{
		TaskID:     task.ID,
		EventID:    1,
		WorkerID:   *task.WorkerID,
		RetryCount: 0,
		Kind:       sql.DurableEventKindTASKSTARTED,
		Data:       []byte("2"),
	}

	durableEventLogRepo := NewDurableEventLogRepository(pool, queries)

	_, err := durableEventLogRepo.CreateDurableEvent(ctx, firstEventOpt)

	if err != nil {
		panic(fmt.Sprintf("failed to create first durable event: %v", err))
	}

	_, err = durableEventLogRepo.CreateDurableEvent(ctx, secondEventOpt)

	if err != nil {
		panic(fmt.Sprintf("failed to create second durable event: %v", err))
	}
}

func runSecondExecution(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool, task *sql.Task) {

	// create two events during the first execution
	firstEventOpt := CreateDurableEventOptions{
		TaskID:     task.ID,
		EventID:    0,
		WorkerID:   *task.WorkerID,
		RetryCount: 0,
		Kind:       sql.DurableEventKindTASKSTARTED,
		Data:       []byte("2"),
	}

	secondEventOpt := CreateDurableEventOptions{
		TaskID:     task.ID,
		EventID:    1,
		WorkerID:   *task.WorkerID,
		RetryCount: 0,
		Kind:       sql.DurableEventKindTASKSTARTED,
		Data:       []byte("1"),
	}

	durableEventLogRepo := NewDurableEventLogRepository(pool, queries)

	_, err := durableEventLogRepo.CreateDurableEvent(ctx, firstEventOpt)

	if errors.Is(err, NonDeterminismErr) {
		slog.Warn("non-determinism detected as expected", "task_id", task.ID, "event_id", firstEventOpt.EventID)
	}

	if err != nil {
		panic(fmt.Sprintf("failed to create first durable event: %v", err))
	}

	_, err = durableEventLogRepo.CreateDurableEvent(ctx, secondEventOpt)

	if err != nil {
		panic(fmt.Sprintf("failed to create second durable event: %v", err))
	}
}
