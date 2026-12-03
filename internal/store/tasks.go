package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrTenantLimitExceeded is returned when a tenant exceeds its concurrent active-run limit.
var ErrTenantLimitExceeded = errors.New("tenant active task limit exceeded")

// Task represents an autonomous agent task stored in PostgreSQL.
type Task struct {
	ID                 string    `json:"id"`
	TenantID           string    `json:"tenant_id"`
	QueueName          string    `json:"queue_name"`
	Status             string    `json:"status"`
	Instructions       string    `json:"instructions"`
	Plan               string    `json:"plan,omitempty"`
	TotalCostUSD       float64   `json:"total_cost_usd"`
	SandboxColdStartMS int       `json:"sandbox_cold_start_ms,omitempty"`
	TTFTMS             int       `json:"ttft_ms,omitempty"`
	CachedTokens       int       `json:"cached_tokens,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// PendingQueueTask represents a queued task waiting in PostgreSQL to be forwarded to Redis.
type PendingQueueTask struct {
	ID        string    `json:"id"`
	TaskID    string    `json:"task_id"`
	QueueName string    `json:"queue_name"`
	Payload   []byte    `json:"payload"`
	CreatedAt time.Time `json:"created_at"`
}

// TaskStore manages persistence for tasks and task outbox records in PostgreSQL.
type TaskStore struct {
	dbPool *pgxpool.Pool
}

// NewTaskStore initializes a TaskStore with the database pool.
func NewTaskStore(dbPool *pgxpool.Pool) *TaskStore {
	return &TaskStore{dbPool: dbPool}
}

// Create inserts a new task in 'created' status.
func (s *TaskStore) Create(ctx context.Context, instructions string) (*Task, error) {
	query := `
		INSERT INTO tasks (status, instructions)
		VALUES ('created', $1)
		RETURNING id, status, instructions, plan, total_cost_usd, created_at, updated_at;
	`

	var task Task
	err := s.dbPool.QueryRow(ctx, query, instructions).Scan(
		&task.ID,
		&task.Status,
		&task.Instructions,
		&task.Plan,
		&task.TotalCostUSD,
		&task.CreatedAt,
		&task.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to insert task: %w", err)
	}

	return &task, nil
}

// CreateTaskWithPendingQueue enforces per-tenant active-run limits, inserts a queued task,
// and inserts a pending_queue_tasks row inside one atomic PostgreSQL batch.
func (s *TaskStore) CreateTaskWithPendingQueue(ctx context.Context, tenantID string, queueName string, instructions string, maxActiveRuns int) (*Task, error) {
	// 1. Apply defaults for missing tenant or queue name
	if tenantID == "" {
		tenantID = "default"
	}
	if queueName == "" {
		queueName = "standard_run"
	}

	// 2. Start an atomic DB batch (auto-rolls back if any step below fails)
	dbBatch, err := s.dbPool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to begin db batch: %w", err)
	}
	defer func() {
		_ = dbBatch.Rollback(ctx)
	}()

	// 3. Enforce per-tenant active-run limit before creating a new task
	if maxActiveRuns > 0 {
		var activeCount int
		countQuery := `
			SELECT COUNT(*)
			FROM tasks
			WHERE tenant_id = $1
			  AND status IN ('created', 'queued', 'running', 'waiting_for_user');
		`
		if err := dbBatch.QueryRow(ctx, countQuery, tenantID).Scan(&activeCount); err != nil {
			return nil, fmt.Errorf("failed to count active tenant tasks: %w", err)
		}
		if activeCount >= maxActiveRuns {
			return nil, ErrTenantLimitExceeded
		}
	}

	// 4. Insert the task row in 'queued' status
	insertTaskQuery := `
		INSERT INTO tasks (tenant_id, queue_name, status, instructions)
		VALUES ($1, $2, 'queued', $3)
		RETURNING id, tenant_id, queue_name, status, instructions, plan, total_cost_usd, created_at, updated_at;
	`

	var task Task
	err = dbBatch.QueryRow(ctx, insertTaskQuery, tenantID, queueName, instructions).Scan(
		&task.ID,
		&task.TenantID,
		&task.QueueName,
		&task.Status,
		&task.Instructions,
		&task.Plan,
		&task.TotalCostUSD,
		&task.CreatedAt,
		&task.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to insert task: %w", err)
	}

	// 5. Save a matching pending_queue_tasks row so the background forwarder sends it to Redis
	payloadBytes, err := json.Marshal(map[string]any{
		"id":           task.ID,
		"tenant_id":    task.TenantID,
		"queue_name":   task.QueueName,
		"status":       task.Status,
		"instructions": task.Instructions,
		"created_at":   task.CreatedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal pending queue payload: %w", err)
	}

	insertPendingQuery := `
		INSERT INTO pending_queue_tasks (task_id, queue_name, payload)
		VALUES ($1, $2, $3);
	`
	if _, err := dbBatch.Exec(ctx, insertPendingQuery, task.ID, task.QueueName, payloadBytes); err != nil {
		return nil, fmt.Errorf("failed to insert pending queue task: %w", err)
	}

	// 6. Commit both inserts together (triggers PostgreSQL NOTIFY for immediate forwarding)
	if err := dbBatch.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit task batch: %w", err)
	}

	return &task, nil
}

// ForwardPendingTasks: locks a batch of unsent tasks in Postgres (skipping any locked by another server),
// sends each to Redis via forwardFn, and marks it as sent.
func (s *TaskStore) ForwardPendingTasks(ctx context.Context, limit int, forwardFn func(ctx context.Context, item PendingQueueTask) error) (int, error) {
	// 1. Default batch size to 50 rows
	if limit <= 0 {
		limit = 50
	}

	// 2. Start an atomic DB batch so claimed rows stay locked until forwarding completes
	dbBatch, err := s.dbPool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to begin forward batch: %w", err)
	}
	defer func() {
		_ = dbBatch.Rollback(ctx)
	}()

	// 3. Claim undispatched rows while skipping rows already locked by another instance
	selectQuery := `
		SELECT id, task_id, queue_name, payload, created_at
		FROM pending_queue_tasks
		WHERE dispatched_at IS NULL
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED;
	`

	claimedRows, err := dbBatch.Query(ctx, selectQuery, limit)
	if err != nil {
		return 0, fmt.Errorf("failed to query pending queue tasks: %w", err)
	}

	var claimedTasks []PendingQueueTask
	for claimedRows.Next() {
		var pendingTask PendingQueueTask
		if err := claimedRows.Scan(&pendingTask.ID, &pendingTask.TaskID, &pendingTask.QueueName, &pendingTask.Payload, &pendingTask.CreatedAt); err != nil {
			claimedRows.Close()
			return 0, fmt.Errorf("failed to scan pending queue row: %w", err)
		}
		claimedTasks = append(claimedTasks, pendingTask)
	}
	claimedRows.Close()

	if err := claimedRows.Err(); err != nil {
		return 0, fmt.Errorf("error iterating pending queue rows: %w", err)
	}

	// 4. Forward each claimed task to Redis Asynq and record success or failure
	forwardedCount := 0
	for _, pendingTask := range claimedTasks {
		if err := forwardFn(ctx, pendingTask); err != nil {
			_, _ = dbBatch.Exec(ctx,
				`UPDATE pending_queue_tasks SET attempts = attempts + 1, last_error = $2 WHERE id = $1;`,
				pendingTask.ID, err.Error(),
			)
			continue
		}

		if _, err := dbBatch.Exec(ctx,
			`UPDATE pending_queue_tasks SET dispatched_at = NOW(), attempts = attempts + 1, last_error = '' WHERE id = $1;`,
			pendingTask.ID,
		); err != nil {
			return forwardedCount, fmt.Errorf("failed to mark pending task %s dispatched: %w", pendingTask.ID, err)
		}
		forwardedCount++
	}

	// 5. Commit all dispatch updates and release row locks
	if err := dbBatch.Commit(ctx); err != nil {
		return 0, fmt.Errorf("failed to commit forward batch: %w", err)
	}

	return forwardedCount, nil
}

// GetByID retrieves a task by its UUID.
func (s *TaskStore) GetByID(ctx context.Context, taskID string) (*Task, error) {
	query := `
		SELECT id, COALESCE(tenant_id, 'default'), COALESCE(queue_name, 'standard_run'),
		       status, COALESCE(instructions, ''), COALESCE(plan, ''), COALESCE(total_cost_usd, 0),
		       COALESCE(sandbox_cold_start_ms, 0), COALESCE(ttft_ms, 0), COALESCE(cached_tokens, 0),
		       created_at, updated_at
		FROM tasks
		WHERE id = $1;
	`

	var task Task
	err := s.dbPool.QueryRow(ctx, query, taskID).Scan(
		&task.ID,
		&task.TenantID,
		&task.QueueName,
		&task.Status,
		&task.Instructions,
		&task.Plan,
		&task.TotalCostUSD,
		&task.SandboxColdStartMS,
		&task.TTFTMS,
		&task.CachedTokens,
		&task.CreatedAt,
		&task.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch task %s: %w", taskID, err)
	}

	return &task, nil
}

// UpdateStatus transitions a task status (enforced by DB trigger).
func (s *TaskStore) UpdateStatus(ctx context.Context, taskID string, status string) error {
	query := `
		UPDATE tasks
		SET status = $2, updated_at = NOW()
		WHERE id = $1;
	`
	_, err := s.dbPool.Exec(ctx, query, taskID, status)
	if err != nil {
		return fmt.Errorf("failed to update task %s to status %s: %w", taskID, status, err)
	}

	return nil
}

// UpdatePlan updates the generated plan text and status for a task.
func (s *TaskStore) UpdatePlan(ctx context.Context, taskID string, plan string) error {
	query := `
		UPDATE tasks
		SET plan = $2, updated_at = NOW()
		WHERE id = $1;
	`
	_, err := s.dbPool.Exec(ctx, query, taskID, plan)
	if err != nil {
		return fmt.Errorf("failed to update plan for task %s: %w", taskID, err)
	}

	return nil
}

// TransitionToQueued moves a task from 'created' to 'queued'.
func (s *TaskStore) TransitionToQueued(ctx context.Context, taskID string) error {
	query := `
		UPDATE tasks
		SET status = 'queued', updated_at = NOW()
		WHERE id = $1 AND status = 'created';
	`
	cmdTag, err := s.dbPool.Exec(ctx, query, taskID)
	if err != nil {
		return fmt.Errorf("failed to transition task %s to queued: %w", taskID, err)
	}
	if cmdTag.RowsAffected() == 0 {
		return fmt.Errorf("task %s is not in 'created' state", taskID)
	}

	return nil
}

// UpdateTelemetry updates performance and cost metrics for a task.
func (s *TaskStore) UpdateTelemetry(ctx context.Context, taskID string, coldStartMs int, ttftMs int, cachedTokens int, costUSD float64) error {
	query := `
		UPDATE tasks
		SET sandbox_cold_start_ms = $2,
		    ttft_ms = $3,
		    cached_tokens = $4,
		    total_cost_usd = $5,
		    updated_at = NOW()
		WHERE id = $1;
	`
	_, err := s.dbPool.Exec(ctx, query, taskID, coldStartMs, ttftMs, cachedTokens, costUSD)
	if err != nil {
		return fmt.Errorf("failed to update telemetry for task %s: %w", taskID, err)
	}

	return nil
}

// ListRecent retrieves the most recently created tasks.
func (s *TaskStore) ListRecent(ctx context.Context, limit int) ([]Task, error) {
	if limit <= 0 {
		limit = 20
	}

	query := `
		SELECT id, status, COALESCE(instructions, ''), COALESCE(plan, ''), COALESCE(total_cost_usd, 0),
		       created_at, updated_at
		FROM tasks
		ORDER BY created_at DESC
		LIMIT $1;
	`

	rows, err := s.dbPool.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to list recent tasks: %w", err)
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		var t Task
		if err := rows.Scan(
			&t.ID,
			&t.Status,
			&t.Instructions,
			&t.Plan,
			&t.TotalCostUSD,
			&t.CreatedAt,
			&t.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan task: %w", err)
		}
		tasks = append(tasks, t)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating tasks: %w", err)
	}

	return tasks, nil
}
