package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrRepoAccessDenied indicates the user does not own an active connection to the requested repository.
var ErrRepoAccessDenied = errors.New("repository access denied or disconnected")

// GitHubConnection represents a user's installed GitHub App connection.
type GitHubConnection struct {
	InstallationID   int64     `json:"installation_id"`
	ClerkUserID      string    `json:"clerk_user_id"`
	GitHubUsername   string    `json:"github_username"`
	ConnectionStatus string    `json:"connection_status"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// ConnectedGitHubRepo represents a GitHub repository mirrored from an active installation.
type ConnectedGitHubRepo struct {
	GitHubRepoID   int64     `json:"github_repo_id"`
	InstallationID int64     `json:"installation_id"`
	RepoFullName   string    `json:"repo_full_name"`
	DefaultBranch  string    `json:"default_branch"`
	HasAccess      bool      `json:"has_access"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// GitHubDBSendRequest defines persistence operations for users, GitHub App connections, repos, and webhook dedup.
type GitHubDBSendRequest interface {
	EnsureUserExists(ctx context.Context, clerkUserID string, email string) error
	SaveUserGitHubConnection(ctx context.Context, installationID int64, clerkUserID string, githubUsername string) error
	UpdateConnectionStatus(ctx context.Context, installationID int64, status string) error
	UpsertConnectedRepos(ctx context.Context, installationID int64, repos []ConnectedGitHubRepo) error
	RevokeConnectedRepos(ctx context.Context, installationID int64, repoIDs []int64) error
	ListUserConnectedRepos(ctx context.Context, clerkUserID string) ([]ConnectedGitHubRepo, error)
	VerifyUserRepoAccess(ctx context.Context, clerkUserID string, githubRepoID int64) (*ConnectedGitHubRepo, error)
	MarkWebhookProcessed(ctx context.Context, deliveryID string, eventName string) (bool, error)
}

// GitHubAppTableClient persists GitHub App state in PostgreSQL.
type GitHubAppTableClient struct {
	client *pgxpool.Pool
}

// NewGitHubAppTableClient constructs a GitHubAppTableClient.
func NewGitHubAppTableClient(client *pgxpool.Pool) *GitHubAppTableClient {
	return &GitHubAppTableClient{client: client}
}

// EnsureUserExists creates a user row if it does not already exist.
func (s *GitHubAppTableClient) EnsureUserExists(ctx context.Context, clerkUserID string, email string) error {
	query := `
		INSERT INTO users (clerk_user_id, email)
		VALUES ($1, $2)
		ON CONFLICT (clerk_user_id) DO UPDATE SET
			email = COALESCE(NULLIF(EXCLUDED.email, ''), users.email),
			updated_at = NOW();
	`
	if _, err := s.client.Exec(ctx, query, clerkUserID, email); err != nil {
		return fmt.Errorf("failed to ensure user %s exists: %w", clerkUserID, err)
	}
	return nil
}

// SaveUserGitHubConnection binds an installation_id to a verified Clerk user ID.
func (s *GitHubAppTableClient) SaveUserGitHubConnection(
	ctx context.Context,
	installationID int64,
	clerkUserID string,
	githubUsername string,
) error {
	if err := s.EnsureUserExists(ctx, clerkUserID, ""); err != nil {
		return err
	}

	query := `
		INSERT INTO user_github_connections (installation_id, clerk_user_id, github_username, connection_status)
		VALUES ($1, $2, $3, 'active')
		ON CONFLICT (installation_id) DO UPDATE SET
			clerk_user_id = EXCLUDED.clerk_user_id,
			github_username = COALESCE(NULLIF(EXCLUDED.github_username, ''), user_github_connections.github_username),
			connection_status = 'active',
			updated_at = NOW();
	`
	if _, err := s.client.Exec(ctx, query, installationID, clerkUserID, githubUsername); err != nil {
		return fmt.Errorf("failed to save github connection %d: %w", installationID, err)
	}
	return nil
}

// UpdateConnectionStatus updates an installation's status and revokes its repos if deleted.
func (s *GitHubAppTableClient) UpdateConnectionStatus(ctx context.Context, installationID int64, status string) error {
	tx, err := s.client.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin connection status update: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		`UPDATE user_github_connections SET connection_status = $2, updated_at = NOW() WHERE installation_id = $1;`,
		installationID, status,
	); err != nil {
		return fmt.Errorf("failed to update connection status: %w", err)
	}

	if status == "deleted" {
		if _, err := tx.Exec(ctx,
			`UPDATE connected_github_repos SET has_access = FALSE, updated_at = NOW() WHERE installation_id = $1;`,
			installationID,
		); err != nil {
			return fmt.Errorf("failed to revoke repos for deleted installation: %w", err)
		}
	}

	return tx.Commit(ctx)
}

// UpsertConnectedRepos inserts or re-enables repositories for an installation.
func (s *GitHubAppTableClient) UpsertConnectedRepos(ctx context.Context, installationID int64, repos []ConnectedGitHubRepo) error {
	if len(repos) == 0 {
		return nil
	}

	query := `
		INSERT INTO connected_github_repos (github_repo_id, installation_id, repo_full_name, default_branch, has_access, updated_at)
		VALUES ($1, $2, $3, $4, TRUE, NOW())
		ON CONFLICT (github_repo_id) DO UPDATE SET
			installation_id = EXCLUDED.installation_id,
			repo_full_name = EXCLUDED.repo_full_name,
			default_branch = COALESCE(NULLIF(EXCLUDED.default_branch, ''), connected_github_repos.default_branch),
			has_access = TRUE,
			updated_at = NOW();
	`
	for _, repo := range repos {
		defaultBranch := repo.DefaultBranch
		if defaultBranch == "" {
			defaultBranch = "main"
		}
		if _, err := s.client.Exec(ctx, query, repo.GitHubRepoID, installationID, repo.RepoFullName, defaultBranch); err != nil {
			return fmt.Errorf("failed to upsert repo %s: %w", repo.RepoFullName, err)
		}
	}
	return nil
}

// RevokeConnectedRepos marks removed repositories as inaccessible.
func (s *GitHubAppTableClient) RevokeConnectedRepos(ctx context.Context, installationID int64, repoIDs []int64) error {
	if len(repoIDs) == 0 {
		return nil
	}

	query := `
		UPDATE connected_github_repos
		SET has_access = FALSE, updated_at = NOW()
		WHERE installation_id = $1 AND github_repo_id = ANY($2);
	`
	if _, err := s.client.Exec(ctx, query, installationID, repoIDs); err != nil {
		return fmt.Errorf("failed to revoke repos: %w", err)
	}
	return nil
}

// ListUserConnectedRepos returns all active repositories owned by clerkUserID.
func (s *GitHubAppTableClient) ListUserConnectedRepos(ctx context.Context, clerkUserID string) ([]ConnectedGitHubRepo, error) {
	query := `
		SELECT r.github_repo_id, r.installation_id, r.repo_full_name, r.default_branch, r.has_access, r.updated_at
		FROM connected_github_repos r
		JOIN user_github_connections c ON c.installation_id = r.installation_id
		WHERE c.clerk_user_id = $1
		  AND c.connection_status = 'active'
		  AND r.has_access = TRUE
		ORDER BY r.repo_full_name ASC;
	`
	rows, err := s.client.Query(ctx, query, clerkUserID)
	if err != nil {
		return nil, fmt.Errorf("failed to list connected repos: %w", err)
	}
	defer rows.Close()

	var repos []ConnectedGitHubRepo
	for rows.Next() {
		var repo ConnectedGitHubRepo
		if err := rows.Scan(
			&repo.GitHubRepoID,
			&repo.InstallationID,
			&repo.RepoFullName,
			&repo.DefaultBranch,
			&repo.HasAccess,
			&repo.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan connected repo: %w", err)
		}
		repos = append(repos, repo)
	}
	return repos, rows.Err()
}

// VerifyUserRepoAccess confirms clerkUserID owns an active connection with access to githubRepoID.
func (s *GitHubAppTableClient) VerifyUserRepoAccess(ctx context.Context, clerkUserID string, githubRepoID int64) (*ConnectedGitHubRepo, error) {
	query := `
		SELECT r.github_repo_id, r.installation_id, r.repo_full_name, r.default_branch, r.has_access, r.updated_at
		FROM connected_github_repos r
		JOIN user_github_connections c ON c.installation_id = r.installation_id
		WHERE c.clerk_user_id = $1
		  AND r.github_repo_id = $2
		  AND c.connection_status = 'active'
		  AND r.has_access = TRUE;
	`
	var repo ConnectedGitHubRepo
	err := s.client.QueryRow(ctx, query, clerkUserID, githubRepoID).Scan(
		&repo.GitHubRepoID,
		&repo.InstallationID,
		&repo.RepoFullName,
		&repo.DefaultBranch,
		&repo.HasAccess,
		&repo.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRepoAccessDenied
		}
		return nil, fmt.Errorf("failed to verify repo access: %w", err)
	}
	return &repo, nil
}

// MarkWebhookProcessed records a GitHub delivery ID, returning false if it was already handled.
func (s *GitHubAppTableClient) MarkWebhookProcessed(ctx context.Context, deliveryID string, eventName string) (bool, error) {
	if deliveryID == "" {
		return true, nil
	}

	tag, err := s.client.Exec(ctx,
		`INSERT INTO processed_github_webhooks (github_delivery_id, event_name) VALUES ($1, $2) ON CONFLICT DO NOTHING;`,
		deliveryID, eventName,
	)
	if err != nil {
		return false, fmt.Errorf("failed to record webhook delivery %s: %w", deliveryID, err)
	}
	return tag.RowsAffected() == 1, nil
}
