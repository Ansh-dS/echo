-- Migration: 002_github_app.sql
-- Description: Stores users, GitHub App installations, connected repositories, webhook deduplication, and task repo metadata.

CREATE TABLE IF NOT EXISTS users (
    clerk_user_id TEXT PRIMARY KEY,
    email         TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS user_github_connections (
    installation_id   BIGINT PRIMARY KEY,
    clerk_user_id     TEXT NOT NULL REFERENCES users(clerk_user_id) ON DELETE CASCADE,
    github_username   TEXT NOT NULL DEFAULT '',
    connection_status TEXT NOT NULL DEFAULT 'active', -- active | suspended | deleted
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Backfill existing connections and enforce the foreign key if table already existed.
INSERT INTO users (clerk_user_id)
SELECT DISTINCT clerk_user_id FROM user_github_connections
ON CONFLICT DO NOTHING;

DO $$g
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_user_github_connections_user'
    ) THEN
        ALTER TABLE user_github_connections
            ADD CONSTRAINT fk_user_github_connections_user
            FOREIGN KEY (clerk_user_id) REFERENCES users(clerk_user_id) ON DELETE CASCADE;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS indexing_user_github_connections_user
    ON user_github_connections(clerk_user_id)
    WHERE connection_status = 'active';

CREATE TABLE IF NOT EXISTS connected_github_repos (
    github_repo_id  BIGINT PRIMARY KEY,
    installation_id BIGINT NOT NULL REFERENCES user_github_connections(installation_id) ON DELETE CASCADE,
    repo_full_name  TEXT NOT NULL,
    default_branch  TEXT NOT NULL DEFAULT 'main',
    has_access      BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS indexing_connected_github_repos_install
    ON connected_github_repos(installation_id)
    WHERE has_access = TRUE;

CREATE TABLE IF NOT EXISTS processed_github_webhooks (
    github_delivery_id TEXT PRIMARY KEY,
    event_name         TEXT NOT NULL,
    processed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS github_repo_id BIGINT;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS pr_url TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS pause_snapshot_key TEXT NOT NULL DEFAULT '';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_tasks_connected_github_repo'
    ) THEN
        ALTER TABLE tasks
            ADD CONSTRAINT fk_tasks_connected_github_repo
            FOREIGN KEY (github_repo_id) REFERENCES connected_github_repos(github_repo_id) ON DELETE SET NULL;
    END IF;
END $$;
