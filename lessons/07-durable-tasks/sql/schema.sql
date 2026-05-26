CREATE SCHEMA IF NOT EXISTS lesson_07;
SET search_path TO lesson_07;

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
    retry_count BIGINT NOT NULL DEFAULT '0',
    max_retries BIGINT NOT NULL DEFAULT '0',
    timeout_nano BIGINT,
    worker_id UUID,
    schedule_timeout_at TIMESTAMPTZ,
    priority INT NOT NULL DEFAULT 0,
    is_durable BOOLEAN NOT NULL DEFAULT 'false',
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);

CREATE INDEX tasks_query_idx ON tasks (queue, status, priority DESC, id);
CREATE INDEX tasks_worker_id_idx ON tasks (worker_id, status, priority DESC, id);
CREATE INDEX tasks_schedule_timeout_at_idx ON tasks (status, schedule_timeout_at, priority DESC, id);

CREATE TABLE workers (
    id UUID DEFAULT gen_random_uuid(),
    display_name TEXT NOT NULL,
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT v1_worker_pkey PRIMARY KEY (id)
);

CREATE INDEX workers_heartbeat_idx ON workers (last_heartbeat_at);

CREATE TYPE durable_event_kind AS ENUM ('TASK_STARTED');

CREATE TABLE durable_events (
    task_id BIGINT NOT NULL,
    event_id BIGINT NOT NULL,
    kind durable_event_kind NOT NULL,
    key TEXT NOT NULL,
    child_task_id BIGINT,
    CONSTRAINT v1_durable_event_pkey PRIMARY KEY (task_id, event_id)
);