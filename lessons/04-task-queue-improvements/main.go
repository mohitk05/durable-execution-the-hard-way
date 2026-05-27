package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/04-task-queue-improvements/sql"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	STATUS_POLL_INTERVAL    = 1 * time.Second
	SCHEDULE_TIMEOUT_OFFSET = 2 * time.Second
	EXECUTION_TIMEOUT       = 10 * time.Second
	WAIT_FOR_TIMEOUT        = 10 * time.Second
	WAIT_FOR_PICKUP         = 5 * time.Second
	WAIT_FOR_REASSIGNMENT   = 35 * time.Second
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

	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_04"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)

	if err != nil {
		panic(err)
	}

	defer pool.Close()

	queries := sql.New()

	// wait for a bit to let the worker process the task
	runPriorityTasks(context.Background(), queries, pool)
	runRetryTasks(context.Background(), queries, pool)
	runScheduleTimeoutTasks(context.Background(), queries, pool)
	runReassignmentAndTimeoutTask(context.Background(), queries, pool)
}

type priorityTaskInput struct {
	Num      int   `json:"num"`
	Priority int32 `json:"priority"`
}

func runPriorityTasks(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool) {
	for i := 0; i < 10; i++ {
		enqueueExamplePriorityTask(ctx, queries, pool, i, int32(i))
	}

	worker, err := NewWorker(pool, queries, 1)

	if err != nil {
		panic(err)
	}

	var latestPriority int32 = 11
	var numProcessed int = 0

	worker.RegisterFunction("example_task", func(ctx context.Context, input []byte) (output []byte, err error) {
		var inputData priorityTaskInput

		err = json.Unmarshal(input, &inputData)

		if err != nil {
			return nil, err
		}

		if inputData.Priority > latestPriority {
			return nil, fmt.Errorf("processed a task with priority %d after processing a task with priority %d", inputData.Priority, latestPriority)
		}

		slog.Info("processing task", "num", inputData.Num, "priority", inputData.Priority)

		// safe to update latestPriority and numProcessed since concurrency is 1
		latestPriority = inputData.Priority
		numProcessed++

		return nil, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		err := worker.Start(ctx, "default")

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				panic(err)
			}
		}
	}()

	ticker := time.NewTicker(STATUS_POLL_INTERVAL)
	defer ticker.Stop()

	for range ticker.C {
		slog.Info("processed tasks", "count", numProcessed)

		if numProcessed >= 10 {
			slog.Info("processed all tasks, exiting")
			return
		}
	}
}

func enqueueExamplePriorityTask(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool, num int, priority int32) {
	input, err := json.Marshal(priorityTaskInput{
		Num:      num,
		Priority: priority,
	})

	if err != nil {
		panic(err)
	}

	task, err := queries.CreateTask(ctx, pool, sql.CreateTaskParams{
		Queue:       "default",
		TaskName:    "example_task",
		DisplayName: "example_task",
		Input:       input,
		Priority:    int32(priority),
	})

	if err != nil {
		panic(err)
	}

	slog.Info("enqueued task", "id", task.ID, "priority", priority)
}

type retryTaskInput struct {
	Num int `json:"num"`
}

func runRetryTasks(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool) {
	for i := 0; i < 10; i++ {
		enqueueExampleRetryTask(ctx, queries, pool, i, 10)
	}

	worker, err := NewWorker(pool, queries, 10)

	if err != nil {
		panic(err)
	}

	var numProcessed int = 0
	var numProcessedMu sync.Mutex

	worker.RegisterFunction("example_task", func(ctx context.Context, input []byte) (output []byte, err error) {
		var inputData retryTaskInput

		err = json.Unmarshal(input, &inputData)

		if err != nil {
			return nil, err
		}

		// randomly fail some tasks to demonstrate retries
		if rand.IntN(2) == 0 {
			slog.Info("failing task", "num", inputData.Num)

			return nil, fmt.Errorf("task failed with num %d", inputData.Num)
		}

		slog.Info("processing task", "num", inputData.Num)

		// safe to update numProcessed since concurrency is 1
		numProcessedMu.Lock()
		numProcessed++
		numProcessedMu.Unlock()

		return nil, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		err := worker.Start(ctx, "default")

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				panic(err)
			}
		}
	}()

	ticker := time.NewTicker(STATUS_POLL_INTERVAL)
	defer ticker.Stop()

	for range ticker.C {
		slog.Info("processed tasks", "count", numProcessed)

		numProcessedMu.Lock()
		count := numProcessed
		numProcessedMu.Unlock()

		if count >= 10 {
			slog.Info("processed all tasks, exiting")
			return
		}
	}
}

func enqueueExampleRetryTask(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool, num, maxRetries int) {
	input, err := json.Marshal(retryTaskInput{
		Num: num,
	})

	if err != nil {
		panic(err)
	}

	task, err := queries.CreateTask(ctx, pool, sql.CreateTaskParams{
		Queue:       "default",
		TaskName:    "example_task",
		DisplayName: "example_task",
		Input:       input,
		MaxRetries:  int64(maxRetries),
	})

	if err != nil {
		panic(err)
	}

	slog.Info("enqueued task", "id", task.ID, "max_retries", maxRetries)
}

func runScheduleTimeoutTasks(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool) {
	task, err := queries.CreateTask(ctx, pool, sql.CreateTaskParams{
		Queue:       "notaregisteredqueue",
		TaskName:    "notaregisteredtask",
		DisplayName: "notaregisteredtask",
		Input:       []byte("{}"),
		ScheduleTimeoutAt: pgtype.Timestamptz{
			Time:  time.Now().UTC().Add(SCHEDULE_TIMEOUT_OFFSET),
			Valid: true,
		},
	})

	if err != nil {
		panic(err)
	}

	slog.Info("enqueued task", "id", task.ID, "schedule_timeout_at", task.ScheduleTimeoutAt)

	// run a worker not registered with this queue
	worker, err := NewWorker(pool, queries, 10)

	if err != nil {
		panic(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		err := worker.Start(ctx, "default")

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				panic(err)
			}
		}
	}()

	// wait for the scheduled timeout to trigger
	time.Sleep(WAIT_FOR_TIMEOUT)

	// check that the task was marked as failed due to the schedule timeout
	fetchedTask, err := queries.GetTask(ctx, pool, task.ID)

	if err != nil {
		panic(err)
	}

	slog.Info("fetched task after schedule timeout", "id", fetchedTask.ID, "status", fetchedTask.Status, "output", string(fetchedTask.Output))

	// ensure the status is failed
	if fetchedTask.Status != sql.TaskStatusFAILED {
		panic(fmt.Sprintf("expected task status to be FAILED, got %s", fetchedTask.Status))
	}
}

func runReassignmentAndTimeoutTask(ctx context.Context, queries *sql.Queries, pool *pgxpool.Pool) {
	task, err := queries.CreateTask(ctx, pool, sql.CreateTaskParams{
		Queue:       "default",
		TaskName:    "example_task",
		DisplayName: "example_task",
		Input:       []byte("{}"),
		TimeoutNano: pgtype.Int8{
			Int64: int64(EXECUTION_TIMEOUT),
			Valid: true,
		},
	})

	if err != nil {
		panic(err)
	}

	slog.Info("enqueued task", "id", task.ID, "timeout_nano", task.TimeoutNano)

	fn := func(ctx context.Context, input []byte) (output []byte, err error) {
		<-ctx.Done()

		if ctx.Err() != context.DeadlineExceeded {
			panic(fmt.Sprintf("expected context error to be DeadlineExceeded, got %v", ctx.Err()))
		}

		// sleep a bit longer to ensure the execution timeout has passed and we don't race on completion
		time.Sleep(1 * time.Second)

		return nil, nil
	}

	// run a worker not registered with this queue
	worker, err := NewWorker(pool, queries, 10)

	if err != nil {
		panic(err)
	}

	slog.Info("starting worker with id", "worker_id", worker.id)
	worker.RegisterFunction("example_task", fn)

	ctxToCancel, cancel := context.WithCancel(context.Background())

	go func() {
		err := worker.Start(ctxToCancel, "default")

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				panic(err)
			}
		}
	}()

	// wait for the worker to pick up the task
	time.Sleep(WAIT_FOR_PICKUP)

	cancel()

	// start a new worker to pick up the reassigned task
	worker2, err := NewWorker(pool, queries, 10)

	if err != nil {
		panic(err)
	}

	slog.Info("starting second worker with id", "worker_id", worker2.id)
	worker2.RegisterFunction("example_task", fn)

	go func() {
		err := worker2.Start(ctx, "default")

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				panic(err)
			}
		}
	}()

	// wait for the reassignment and timeout to trigger
	time.Sleep(WAIT_FOR_REASSIGNMENT)

	// check that the task was marked as failed due to the execution timeout
	fetchedTask, err := queries.GetTask(ctx, pool, task.ID)

	if err != nil {
		panic(err)
	}

	slog.Info("fetched task after execution timeout", "id", fetchedTask.ID, "status", fetchedTask.Status, "output", string(fetchedTask.Output))

	// ensure the status is failed
	if fetchedTask.Status != sql.TaskStatusFAILED {
		panic(fmt.Sprintf("expected task status to be FAILED, got %s", fetchedTask.Status))
	}

	// ensure that the worker id is set to worker2
	if fetchedTask.WorkerID == nil || *fetchedTask.WorkerID != worker2.id {
		panic(fmt.Sprintf("expected worker id to be %s, got %v", worker2.id, fetchedTask.WorkerID))
	}
}
