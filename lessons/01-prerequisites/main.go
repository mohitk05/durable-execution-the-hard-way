package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/hatchet-dev/durable-execution-the-hard-way/lessons/01-prerequisites/sql"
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

	conf.ConnConfig.RuntimeParams["search_path"] = "lesson_01"

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)

	if err != nil {
		panic(err)
	}

	defer pool.Close()

	queries := sql.New()

	demo, err := queries.InsertDemo(context.Background(), pool)

	if err != nil {
		panic(err)
	}

	slog.Info("inserted demo", "id", demo)
	slog.Info("You're all set! In the next lesson, we'll start building out our durable execution system.")
}
