CREATE SCHEMA IF NOT EXISTS lesson_02;
SET search_path TO lesson_02;

CREATE TYPE task_status AS ENUM ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED');

CREATE TABLE tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    queue TEXT NOT NULL,
    task_name TEXT NOT NULL,
    display_name TEXT NOT NULL,
    input JSONB NOT NULL,
    output JSONB,
    status task_status NOT NULL DEFAULT 'QUEUED',
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);

CREATE INDEX tasks_query_idx ON tasks (queue, status, id);