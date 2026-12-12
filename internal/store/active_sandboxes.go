package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ActiveSandbox tracks an active E2B MicroVM in PostgreSQL.
type ActiveSandbox struct {
	SandboxID       string    `json:"sandbox_id"`
	TaskID          string    `json:"task_id"`
	UserID          string    `json:"user_id"`
	State           string    `json:"state"`
	LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
	CreatedAt       time.Time `json:"created_at"`
}

// ActiveSandboxesTableClient manages active_sandboxes records in PostgreSQL.
type ActiveSandboxesTableClient struct {
	client *pgxpool.Pool
}

// NewActiveSandboxesTableClient constructs an ActiveSandboxesTableClient with the given database client.
func NewActiveSandboxesTableClient(client *pgxpool.Pool) *ActiveSandboxesTableClient {
	return &ActiveSandboxesTableClient{client: client}
}

// CreateActiveSandbox records a newly started E2B sandbox for a task.
func (s *ActiveSandboxesTableClient) CreateActiveSandbox(ctx context.Context, sandboxID string, taskID string, userID string) error {
	if userID == "" {
		userID = "default"
	}

	// we are using upsert here: By default we try to insert but if already exists then update in mentioned way.  
	query := `
		INSERT INTO active_sandboxes (sandbox_id, task_id, user_id, state, last_heartbeat_at)
		VALUES ($1, $2, $3, 'active', NOW())
		ON CONFLICT (sandbox_id) DO UPDATE
		SET state = 'active', last_heartbeat_at = NOW();
	`
	if _, err := s.client.Exec(ctx, query, sandboxID, taskID, userID); err != nil {
		return fmt.Errorf("failed to create active sandbox %s: %w", sandboxID, err)
	}
	return nil
}

// RefreshHeartbeat updates last_heartbeat_at for an active sandbox.
func (s *ActiveSandboxesTableClient) RefreshHeartbeat(ctx context.Context, sandboxID string) error {
	query := `
		UPDATE active_sandboxes
		SET last_heartbeat_at = NOW()
		WHERE sandbox_id = $1 AND state = 'active';
	`
	if _, err := s.client.Exec(ctx, query, sandboxID); err != nil {
		return fmt.Errorf("failed to refresh sandbox heartbeat %s: %w", sandboxID, err)
	}
	return nil
}

// UpdateSandboxState transitions a sandbox record to a new state ('active', 'paused', or 'killed').
func (s *ActiveSandboxesTableClient) UpdateSandboxState(ctx context.Context, sandboxID string, state string) error {
	query := `
		UPDATE active_sandboxes
		SET state = $2, last_heartbeat_at = NOW()
		WHERE sandbox_id = $1;
	`
	if _, err := s.client.Exec(ctx, query, sandboxID, state); err != nil {
		return fmt.Errorf("failed to update active sandbox %s to %s: %w", sandboxID, state, err)
	}
	return nil
}

// ListExpiredSandboxes returns active sandboxes whose heartbeat is older than expireAfter.
func (s *ActiveSandboxesTableClient) ListExpiredSandboxes(ctx context.Context, expireAfter time.Duration, maxRowsToFetch int) ([]ActiveSandbox, error) {
	if maxRowsToFetch <= 0 {
		maxRowsToFetch = 50
	}

	// 30min '-' current time. 
	cutoff := time.Now().UTC().Add(-expireAfter)
	query := `
		SELECT sandbox_id, task_id, user_id, state, last_heartbeat_at, created_at
		FROM active_sandboxes
		WHERE state = 'active' AND last_heartbeat_at < $1
		ORDER BY last_heartbeat_at ASC
		LIMIT $2;
	`

	rows, err := s.client.Query(ctx, query, cutoff, maxRowsToFetch)
	if err != nil {
		return nil, fmt.Errorf("failed to list expired sandboxes: %w", err)
	}
	defer rows.Close()

	var expiredSandboxes []ActiveSandbox
	for rows.Next() {
		var sandbox ActiveSandbox
		if err := rows.Scan(
			&sandbox.SandboxID,
			&sandbox.TaskID,
			&sandbox.UserID,
			&sandbox.State,
			&sandbox.LastHeartbeatAt,
			&sandbox.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan expired sandbox: %w", err)
		}
		expiredSandboxes = append(expiredSandboxes, sandbox)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating expired sandboxes: %w", err)
	}

	return expiredSandboxes, nil
}
