-- Migration: 002_task_usage_metadata.sql
-- Description: Extends the database to track first_token_ms, cached_tokens, cost_usd, and sandbox_boot_ms.

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS sandbox_boot_ms INTEGER DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS first_token_ms INTEGER DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS cached_tokens INTEGER DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS cost_usd NUMERIC(10, 6) DEFAULT 0;

-- Task usage metadata table for granular speed, token, and cost tracking for each step to execute the task.
CREATE TABLE IF NOT EXISTS task_usage_metadata (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    event_type VARCHAR(64) NOT NULL,    -- a label: sandbox_boot, llm_call etc. 
    duration_ms INTEGER NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS indexing_task_usage_metadata_table ON task_usage_metadata(task_id);
