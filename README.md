# Durable execution, the hard way

Inspired by Kelsey Hightower's [Kubernetes the hard way](https://github.com/kelseyhightower/kubernetes-the-hard-way), we at [Hatchet](https://github.com/hatchet-dev/hatchet) wanted to make a tutorial on building your own durable execution engine from scratch via Postgres.

This guide uses Go and templated SQL using [sqlc](https://sqlc.dev/). The only dependencies are:

- Go 1.25+
- Postgres (by default, created via Docker)
- pgx

If you are interested in contributing support for other languages, please create a Github issue.

## Target audience

You will benefit from this guide if you:

- Want to understand how durable execution engines like Hatchet and Temporal work at a deeper level
- Are implementing your own workflow engine and would like a simple starting point for your architecture

This guide expects that you understand the foundations of SQL databases, can read code, and are familiar with some minimal backend engineering concepts, such as queues. More advanced terminology will be introduced in each lesson.

For a motivating guide on durable execution, see the blog post [How to think about durable execution](https://hatchet.run/blog/durable-execution).

## Navigating lessons

Each directory in [/lessons](./lessons/) is set up with an identical structure:

- A README.md file for navigating the lesson
- A `main.go` file for running the example code produced by the lesson, which can be run via `go run .`
- A `sql` directory which contains a `schema.sql` file, a `queries.sql` file, and a generated `queries.sql.go` file
- Optionally, a `pkg/` directory which contains utilities, which we will build out as we navigate the lessons

By the final lesson, the `pkg/` directory will contain a minimal but _fully-working workflow engine_.

## Lessons

1. [Prerequisites](./lessons/01-prerequisites/)
2. [Simple task queue](./lessons/02-simple-task-queue/)
3. [Limiting concurrent tasks](./lessons/03-limiting-concurrent-tasks/)
4. [Task queue improvements](./lessons/04-task-queue-improvements/)

## Opinions

This guide is a somewhat _opinionated_ view on durable execution. Specifically, it implements:

- Durable execution entirely in Postgres.
- Two types of functions: durable tasks and regular tasks. These map directly to durable tasks and tasks in Hatchet, and are akin to Temporal workflows and activities.
- Regular tasks invokable as standalone tasks, meaning this guide implements a simple Postgres-backed task queue as well in the first few lessons.
- Multiple types of retries and replays, which are treated as distinct:
  - Retries will retry a durable task without resetting the event history (preserving the execution state of the function)
  - Replays will reset a durable task's execution history to start from scratch.
  - Forking will reset a durable task's execution history at a given point in the execution history, effectively creating a "fork" of that task

## Modifying lessons

You can modify the schema, queries, and code in each lesson to experiment. To regenerate the SQL files in each directory, run the following:

```
go run github.com/sqlc-dev/sqlc/cmd/sqlc generate --file sql/sqlc.yaml
```

## Use of AI

AI has not been used to write this guide. All mistakes and turns of phrase are my own. AI has been used to _verify_ that each lesson of this guide is runnable and instructions are easy to follow.
