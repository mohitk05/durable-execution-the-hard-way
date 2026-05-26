# Prerequisites

We're going to start by creating a new Postgres database, ensuring that our tooling is set up to properly to run Go scripts against the database.

## Running the database

For these lessons, you will need a running Postgres database with `DATABASE_URL` exported:

```bash
docker compose up -d
export DATABASE_URL="postgresql://hatchet:hatchet@localhost:5432/hatchet"
```

## Applying migrations

Each lesson will contain a database schema at [`sql/schema.sql`](./sql/schema.sql). You can apply this via:

```bash
psql $DATABASE_URL -f sql/schema.sql
```

**Note:** to avoid dropping and recreating schemas for each lesson, each lesson uses a separate Postgres schema which is hard-coded into the lesson's `main.go` file.

## Running the Go scripts

Each lesson will contain a [`main.go`](./main.go) file which runs a complete version of the script we've put together for that lesson. Each lesson is meant to be run via:

```bash
go run .
```
