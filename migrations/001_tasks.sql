-- Migration: 001_tasks.sql
-- Description: Establishes tasks and task_steps_history tables with state transition enforcement.


-- Enables Postgres's uuid-ossp extension.
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Creates ENUM. 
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
    user_id TEXT NOT NULL DEFAULT 'default',
    queue_name TEXT NOT NULL DEFAULT 'standard_run',    -- there are many queue's but use only this one for current status 
    status task_status NOT NULL DEFAULT 'created',
    user_given_task TEXT NOT NULL DEFAULT '',
    latest_plan TEXT NOT NULL DEFAULT '',
    total_cost_usd NUMERIC(10, 6) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS user_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS queue_name TEXT NOT NULL DEFAULT 'standard_run';

-- Adding index over active tasks, so we can directly move to the matching row over moving row by row. index_name: indexing_active_tasks.
CREATE INDEX IF NOT EXISTS indexing_active_tasks
    ON tasks(user_id, status)
    WHERE status IN ('created', 'queued', 'running', 'waiting_for_user');

-- Pending queue tasks table for atomic PostgreSQL -> Redis Asynq forwarding
CREATE TABLE IF NOT EXISTS pending_tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    queue_name TEXT NOT NULL DEFAULT 'standard_run',
    user_task_jsonb JSONB NOT NULL,
    dispatched_at TIMESTAMPTZ,
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS indexing_pending_tasks
    ON pending_tasks(created_at ASC)
    WHERE dispatched_at IS NULL;

-- Notify task forwarder immediately when a new row is inserted
CREATE OR REPLACE FUNCTION pending_task_notifier()
RETURNS TRIGGER
AS $$
BEGIN
    PERFORM pg_notify('pending_task_notifier_channel', NEW.id::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trigger_pending_task ON pending_tasks; -- Remove if trigger already exists. 

CREATE TRIGGER trigger_pending_task
AFTER INSERT ON pending_tasks
FOR EACH ROW
EXECUTE FUNCTION pending_task_notifier();

-- Active E2B MicroVM sandboxes for tracking and cleaning up expired sandboxes
CREATE TABLE IF NOT EXISTS active_sandboxes (
    sandbox_id TEXT PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    user_id TEXT NOT NULL DEFAULT 'default',
    state TEXT NOT NULL DEFAULT 'active',
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS indexing_expired_sandboxes
    ON active_sandboxes(state, last_heartbeat_at ASC)
    WHERE state = 'active';

-- Idempotent tool call ledger to prevent duplicate side effects across retries
CREATE TABLE IF NOT EXISTS tool_calls (
    unique_key TEXT PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    step INT NOT NULL,
    tool_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'started',
    output TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS indexing_tool_calls_task_id ON tool_calls(task_id, step ASC);

-- Task steps history table for immutable event-sourced execution history
CREATE TABLE IF NOT EXISTS task_steps_history (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    step_indx INT NOT NULL,
    type VARCHAR(50) NOT NULL,
    step_output TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_resume_point BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (task_id, step_indx)
);

ALTER TABLE task_steps_history ADD COLUMN IF NOT EXISTS is_resume_point BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS indexing_task_steps_history_table ON task_steps_history(task_id, step_indx ASC);
CREATE INDEX IF NOT EXISTS indexing_task_snapshot ON task_steps_history(task_id, step_indx DESC) WHERE is_resume_point = TRUE;

-- State transition rules: new our state would only update if it follow some sort of rules otherwise exceptions happen. 
CREATE OR REPLACE FUNCTION update_states_check()
RETURNS TRIGGER
AS $$
BEGIN
    -- 1. Allowing no updates when status hasn't changed
    IF OLD.status = NEW.status THEN
        RETURN NEW;
    END IF;

    -- 2. Allowing valid state transitions and refresh updated_at
    IF (OLD.status = 'created' AND NEW.status = 'queued') OR
       (OLD.status = 'queued' AND NEW.status IN ('running', 'failed')) OR
       (OLD.status = 'running' AND NEW.status IN ('waiting_for_user', 'completed', 'failed')) OR
       (OLD.status = 'waiting_for_user' AND NEW.status IN ('running', 'completed', 'failed')) THEN
        NEW.updated_at = NOW();
        RETURN NEW;
    END IF;

    -- 3. Rejecting any invalid state transition
    RAISE EXCEPTION 'Invalid task status transition from "%" to "%"', OLD.status, NEW.status;
END;
$$ LANGUAGE plpgsql;

-- 4. Attach trigger to run before status updates on tasks
DROP TRIGGER IF EXISTS state_check ON tasks;

CREATE TRIGGER state_check
BEFORE UPDATE OF status ON tasks -- before a state update state the below function runs and let the state update or let it raise exception. 
FOR EACH ROW
EXECUTE FUNCTION update_states_check();
