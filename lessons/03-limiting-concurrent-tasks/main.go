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

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/03-limiting-concurrent-tasks/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

var processedCount int = 0
var processedMu sync.Mutex

func main() {
	dbUrl := os.Getenv("DATABASE_URL")

	if dbUrl == "" {
		panic("DATABASE_URL environment variable is not set")
	}

	conf, err := pgxpool.ParseConfig(dbUrl)

	if err != nil {
		panic(err)
	}

	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_03"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)

	if err != nil {
		panic(err)
	}

	defer pool.Close()

	queries := sql.New()

	// create and start the worker in a goroutine
	worker := NewWorker(pool, queries, 100)

	worker.RegisterFunction("example_task", exampleTask)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := range 1000 {
		// enqueue a task
		input, err := json.Marshal(map[string]string{
			"number": fmt.Sprintf("%d", i),
		})

		if err != nil {
			panic(err)
		}

		task, err := queries.CreateTask(ctx, pool, sql.CreateTaskParams{
			Queue:       "default",
			TaskName:    "example_task",
			DisplayName: "example_task",
			Input:       input,
		})

		if err != nil {
			panic(err)
		}

		slog.Info("enqueued task", "id", task.ID)
	}

	go func() {
		err := worker.Start(ctx, "default")

		if err != nil {
			if !errors.Is(err, context.Canceled) {
				panic(err)
			}
		}
	}()

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		processedMu.Lock()
		count := processedCount
		processedMu.Unlock()

		slog.Info("processed tasks", "count", count, "semaphore_size", len(worker.sem))

		if count >= 1000 {
			slog.Info("processed all tasks, exiting")
			return
		}
	}
}

type exampleTaskOutput struct {
	Result string `json:"result"`
}

func exampleTask(ctx context.Context, input []byte) ([]byte, error) {
	// pretend to do some work for a random duration of time between 1 second and 1.5 seconds
	rand := time.Duration(1000+rand.IntN(500)) * time.Millisecond
	time.Sleep(rand)

	singleTaskOutput := exampleTaskOutput{
		Result: "Task completed successfully!",
	}

	processedMu.Lock()
	processedCount++
	processedMu.Unlock()

	// return some output
	return json.Marshal(singleTaskOutput)
}
