-- Migration: 001_tasks.sql
-- Description: Establishes tasks and checkpoints tables with state transition enforcement.

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'task_status') THEN
        CREATE TYPE task_status AS ENUM (
            'created',
            'queued',
            'running',
            'waiting_for_user',
            'completed',
            'failed'
        );
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id TEXT NOT NULL DEFAULT 'default',
    queue_name TEXT NOT NULL DEFAULT 'standard_run',
    status task_status NOT NULL DEFAULT 'created',
    instructions TEXT NOT NULL DEFAULT '',
    plan TEXT NOT NULL DEFAULT '',
    total_cost_usd NUMERIC(10, 6) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS queue_name TEXT NOT NULL DEFAULT 'standard_run';

CREATE INDEX IF NOT EXISTS idx_tasks_tenant_active
    ON tasks(tenant_id, status)
    WHERE status IN ('created', 'queued', 'running', 'waiting_for_user');

-- Pending queue tasks table for atomic PostgreSQL -> Redis Asynq forwarding
CREATE TABLE IF NOT EXISTS pending_queue_tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    queue_name TEXT NOT NULL DEFAULT 'standard_run',
    payload JSONB NOT NULL,
    dispatched_at TIMESTAMPTZ,
    attempts INT NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pending_queue_tasks_pending
    ON pending_queue_tasks(created_at ASC)
    WHERE dispatched_at IS NULL;

-- Notify task forwarder immediately when a new row is inserted
CREATE OR REPLACE FUNCTION notify_pending_queue_task()
RETURNS TRIGGER
AS $$
BEGIN
    PERFORM pg_notify('pending_queue_tasks', NEW.id::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS pending_queue_task_notify ON pending_queue_tasks;
CREATE TRIGGER pending_queue_task_notify
AFTER INSERT ON pending_queue_tasks
FOR EACH ROW
EXECUTE FUNCTION notify_pending_queue_task();

-- Active E2B MicroVM sandbox leases for tracking and reaping orphaned sandboxes
CREATE TABLE IF NOT EXISTS sandbox_leases (
    sandbox_id TEXT PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    tenant_id TEXT NOT NULL DEFAULT 'default',
    state TEXT NOT NULL DEFAULT 'active',
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sandbox_leases_stale
    ON sandbox_leases(state, last_heartbeat_at ASC)
    WHERE state = 'active';

-- Idempotent tool execution ledger to prevent duplicate side effects across retries
CREATE TABLE IF NOT EXISTS tool_executions (
    idempotency_key TEXT PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    step_seq INT NOT NULL,
    tool_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'started',
    output TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tool_executions_task_id ON tool_executions(task_id, step_seq ASC);

-- Checkpoints table for immutable event-sourced execution history
CREATE TABLE IF NOT EXISTS checkpoints (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    step INT NOT NULL,
    type VARCHAR(50) NOT NULL,
    content TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_snapshot BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE checkpoints ADD COLUMN IF NOT EXISTS is_snapshot BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_checkpoints_task_id_step ON checkpoints(task_id, step ASC);
CREATE INDEX IF NOT EXISTS idx_checkpoints_snapshot ON checkpoints(task_id, step DESC) WHERE is_snapshot = TRUE;

-- State transition enforcement trigger
CREATE OR REPLACE FUNCTION update_states_check()
RETURNS TRIGGER
AS $$
BEGIN
    IF OLD.status = NEW.status THEN
        RETURN NEW;
    END IF;

    IF (OLD.status = 'created' AND NEW.status = 'queued') OR
       (OLD.status = 'queued' AND NEW.status = 'running') OR
       (OLD.status = 'running' AND NEW.status IN ('waiting_for_user', 'completed', 'failed')) OR
       (OLD.status = 'waiting_for_user' AND NEW.status IN ('running', 'completed', 'failed')) THEN
        NEW.updated_at = NOW();
        RETURN NEW;
    END IF;

    RAISE EXCEPTION 'Invalid task status transition from "%" to "%"', OLD.status, NEW.status;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS state_check ON tasks;
CREATE TRIGGER state_check
BEFORE UPDATE OF status ON tasks
FOR EACH ROW
EXECUTE FUNCTION update_states_check();
