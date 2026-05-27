package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/02-simple-task-queue/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

var singleTaskOutput exampleTaskOutput

func main() {
	dbUrl := os.Getenv("DATABASE_URL")

	if dbUrl == "" {
		panic("DATABASE_URL environment variable is not set")
	}

	conf, err := pgxpool.ParseConfig(dbUrl)

	if err != nil {
		panic(err)
	}

	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_02"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)

	if err != nil {
		panic(err)
	}

	defer pool.Close()

	queries := sql.New()

	// create and start the worker in a goroutine
	worker := NewWorker(pool, queries)

	worker.RegisterFunction("example_task", exampleTask)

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

	// enqueue a task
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
	})

	if err != nil {
		panic(err)
	}

	slog.Info("enqueued task", "id", task.ID)

	// wait for a bit to let the worker process the task
	time.Sleep(5 * time.Second)

	// print the output of the task
	slog.Info("task output", "result", singleTaskOutput.Result)
}

type exampleTaskOutput struct {
	Result string `json:"result"`
}

func exampleTask(ctx context.Context, input []byte) ([]byte, error) {
	// pretend to do some work
	slog.Info("processing task", "input", string(input))
	time.Sleep(2 * time.Second)

	singleTaskOutput = exampleTaskOutput{
		Result: "Task completed successfully!",
	}

	// return some output
	return json.Marshal(singleTaskOutput)
}
