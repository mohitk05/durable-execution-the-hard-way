package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"time"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/07-durable-tasks/sql"
	"github.com/jackc/pgx/v5/pgxpool"
)

const DEMO_DURATION = 20 * time.Second

func main() {
	panicMode := flag.Bool("panic", false, "if set, start two workers and panic halfway through processOrder on the first attempt")
	flag.Parse()

	dbUrl := os.Getenv("DATABASE_URL")

	if dbUrl == "" {
		panic("DATABASE_URL environment variable is not set")
	}

	conf, err := pgxpool.ParseConfig(dbUrl)

	if err != nil {
		panic(err)
	}

	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_07"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)

	if err != nil {
		panic(err)
	}

	defer pool.Close()

	queries := sql.New()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	numWorkers := 1
	if *panicMode {
		numWorkers = 2
	}

	for i := 0; i < numWorkers; i++ {
		worker, err := NewWorker(pool, queries, 100)

		if err != nil {
			panic(err)
		}

		worker.RegisterDurableFunction("processOrder", newProcessOrder(*panicMode))
		worker.RegisterFunction("chargePayment", chargePayment)
		worker.RegisterFunction("sendConfirmationEmail", sendConfirmationEmail)

		go func() {
			err := worker.Start(ctx, "default")

			if err != nil {
				if !errors.Is(err, context.Canceled) {
					panic(err)
				}
			}
		}()
	}

	// enqueue a durable task
	input, err := json.Marshal(map[string]string{
		"message": "Hello, world!",
	})

	if err != nil {
		panic(err)
	}

	_, err = queries.CreateTask(ctx, pool, sql.CreateTaskParams{
		Queue:       "default",
		TaskName:    "processOrder",
		DisplayName: "processOrder",
		Input:       input,
		MaxRetries:  3,
		IsDurable:   true,
	})

	if err != nil {
		panic(err)
	}

	slog.Info("durable task enqueued")

	time.Sleep(DEMO_DURATION)
}

type exampleTaskOutput struct {
	Result string `json:"result"`
}

func newProcessOrder(panicMode bool) DurableTaskFunction {
	return func(ctx DurableContext, in []byte) (output []byte, err error) {
		slog.Info("running processOrder durable task function", "retry_count", ctx.RetryCount())

		if _, err := ctx.RunTask(ctx, "chargePayment", []byte("{}")); err != nil {
			return nil, err
		}

		if panicMode && ctx.RetryCount() < 1 {
			slog.Info("panicking halfway through processOrder", "retry_count", ctx.RetryCount())
			panic("simulated panic halfway through processOrder")
		}

		if _, err := ctx.RunTask(ctx, "sendConfirmationEmail", []byte("{}")); err != nil {
			return nil, err
		}

		return json.Marshal(exampleTaskOutput{
			Result: "Order processed successfully!",
		})
	}
}

func chargePayment(ctx context.Context, in []byte) (output []byte, err error) {
	slog.Info("running chargePayment task")
	return []byte("{}"), nil
}

func sendConfirmationEmail(ctx context.Context, in []byte) (output []byte, err error) {
	slog.Info("running sendConfirmationEmail task")
	return []byte("{}"), nil
}
