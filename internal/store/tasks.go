package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrUserLimitExceeded is returned when a user exceeds their concurrent active-run limit.
var ErrUserLimitExceeded = errors.New("user active task limit exceeded")

// Task represents an autonomous agent task stored in PostgreSQL.
type Task struct {
	ID            string    `json:"id"`
	UserID        string    `json:"user_id"`
	QueueName     string    `json:"queue_name"`
	Status        string    `json:"status"`
	UserGivenTask string    `json:"user_given_task"`
	LatestPlan    string    `json:"latest_plan,omitempty"`
	TotalCostUSD  float64   `json:"total_cost_usd"`
	SandboxBootMS int       `json:"sandbox_boot_ms,omitempty"`
	FirstTokenMS  int       `json:"first_token_ms,omitempty"`
	CachedTokens  int       `json:"cached_tokens,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// PendingTask represents a queued task waiting in PostgreSQL to be forwarded to Redis.
type PendingTask struct {
	ID            string    `json:"id"`
	TaskID        string    `json:"task_id"`
	QueueName     string    `json:"queue_name"`
	UserTaskJSONB []byte    `json:"user_task_jsonb"`
	RetryCount    int       `json:"retry_count"`
	CreatedAt     time.Time `json:"created_at"`
}

const maxForwardRetries = 5

// TasksTableClient manages persistence for tasks and task outbox records in PostgreSQL.
type TasksTableClient struct {
	dbPool *pgxpool.Pool
}

// NewTasksTableClient initializes a TasksTableClient with the database pool.
func NewTasksTableClient(dbPool *pgxpool.Pool) *TasksTableClient {
	return &TasksTableClient{dbPool: dbPool}
}

// Create inserts a new task in 'created' status.
func (s *TasksTableClient) Create(ctx context.Context, userGivenTask string) (*Task, error) {
	query := `
		INSERT INTO tasks (status, user_given_task)
		VALUES ('created', $1)
		RETURNING id, status, user_given_task, latest_plan, total_cost_usd, created_at, updated_at;
	`

	var task Task
	err := s.dbPool.QueryRow(ctx, query, userGivenTask).Scan(
		&task.ID,
		&task.Status,
		&task.UserGivenTask,
		&task.LatestPlan,
		&task.TotalCostUSD,
		&task.CreatedAt,
		&task.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to insert task: %w", err)
	}

	return &task, nil
}


func (s *TasksTableClient) CreateTaskInTasksAndPTaskTable(ctx context.Context, userID string, queueName string, userGivenTask string, maxActiveRuns int) (*Task, error) {
	// 1. Apply defaults for missing user or queue name
	if userID == "" {
		userID = "default"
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

	// 3. checking limit: Enforce per-user active-run limit before creating a new task
	if maxActiveRuns > 0 {
		var activeCount int
		countQuery := `
			SELECT COUNT(*)
			FROM tasks
			WHERE user_id = $1
			  AND status IN ('created', 'queued', 'running', 'waiting_for_user');
		`
		if err := dbBatch.QueryRow(ctx, countQuery, userID).Scan(&activeCount); err != nil {
			return nil, fmt.Errorf("failed to count active user tasks: %w", err)
		}
		if activeCount >= maxActiveRuns {
			return nil, ErrUserLimitExceeded
		}
	}

	// 4. Insert the task row in 'queued' status
	insertTaskQuery := `
		INSERT INTO tasks (user_id, queue_name, status, user_given_task)
		VALUES ($1, $2, 'queued', $3)
		RETURNING id, user_id, queue_name, status, user_given_task, latest_plan, total_cost_usd, created_at, updated_at;
	`

	var task Task
	err = dbBatch.QueryRow(ctx, insertTaskQuery, userID, queueName, userGivenTask).Scan(
		&task.ID,
		&task.UserID,
		&task.QueueName,
		&task.Status,
		&task.UserGivenTask,
		&task.LatestPlan,
		&task.TotalCostUSD,
		&task.CreatedAt,
		&task.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to insert task: %w", err)
	}

	// 5. Save a matching pending_tasks row so the background forwarder sends it to Redis
	payloadBytes, err := json.Marshal(map[string]any{
		"id":           task.ID,
		"user_id":      task.UserID,
		"queue_name":   task.QueueName,
		"status":       task.Status,
		"user_given_task": task.UserGivenTask,
		"created_at":   task.CreatedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal pending queue payload: %w", err)
	}

	insertPendingQuery := `
		INSERT INTO pending_tasks (task_id, queue_name, user_task_jsonb)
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

// sends the maximum 50 task to queue so queue won't take more resource at once. some tasks may fail while sending, also handling them. 
// ForwardPendingToRedis: locks a batch of unsent tasks in Postgres (skipping any locked by another server),
// sends each to Redis via forwardTaskToRedis, and marks it as sent.
func (s *TasksTableClient) ForwardPendingToRedis(ctx context.Context, limit int, forwardTaskToRedis func(ctx context.Context, item PendingTask) error) (int, error) {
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
		SELECT id, task_id, queue_name, user_task_jsonb, retry_count, created_at
		FROM pending_tasks
		WHERE dispatched_at IS NULL
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED;
	`

	claimedRows, err := dbBatch.Query(ctx, selectQuery, limit)
	if err != nil {
		return 0, fmt.Errorf("failed to query pending queue tasks: %w", err)
	}

	claimedTasks, err := extractValidPendingTasks(claimedRows)
	if err != nil {
		return 0, err
	}

	// 4. Forward each claimed task to Redis Asynq and record success or failure
	forwardedCount := 0
	for _, pendingTask := range claimedTasks {
		// Failure: Try pushing the task to Redis; handle failure if it didn't go through
		if err := forwardTaskToRedis(ctx, pendingTask); err != nil {
			//  If retries are exhausted: mark the task failed in 'tasks' and remove it from 'pending_tasks'
			if pendingTask.RetryCount+1 >= maxForwardRetries {
				_, _ = dbBatch.Exec(ctx, `UPDATE tasks SET status = 'failed' WHERE id = $1;`, pendingTask.TaskID)
				_, _ = dbBatch.Exec(ctx, `DELETE FROM pending_tasks WHERE id = $1;`, pendingTask.ID)
				continue
			}

			// Otherwise increment retry_count and save the error so it retries on the next poll
			_, _ = dbBatch.Exec(ctx,
				`UPDATE pending_tasks SET retry_count = retry_count + 1, last_error = $2 WHERE id = $1;`,
				pendingTask.ID, err.Error(),
			)
			continue
		}

		// Success: Redis push succeeded: stamp dispatched_at, clear last_error, and count it as forwarded
		if _, err := dbBatch.Exec(ctx,
			`UPDATE pending_tasks SET dispatched_at = NOW(), retry_count = retry_count + 1, last_error = '' WHERE id = $1;`,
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

// Some rows could have some missing values like 'id', 'queueName' etc. This could give error.
// We are returning error free rows/tasks which doesn't have by not appending the errored once. 
func extractValidPendingTasks(claimedRows pgx.Rows) ([]PendingTask, error) {
	defer claimedRows.Close()

	var claimedTasks []PendingTask
	for claimedRows.Next() {
		var pendingTask PendingTask
		err := claimedRows.Scan(
			&pendingTask.ID,
			&pendingTask.TaskID,
			&pendingTask.QueueName,
			&pendingTask.UserTaskJSONB,
			&pendingTask.RetryCount,
			&pendingTask.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan pending queue row: %w", err)
		}
		claimedTasks = append(claimedTasks, pendingTask)
	}

	if err := claimedRows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating pending queue rows: %w", err)
	}

	return claimedTasks, nil
}

// GetTaskByID retrieves a task by its UUID.
func (s *TasksTableClient) GetTaskByID(ctx context.Context, taskID string) (*Task, error) {
	// coalessce: gives non null value if actual value is null, hence scan would work fine. 
	query := `
		SELECT id, COALESCE(user_id, 'default'), COALESCE(queue_name, 'standard_run'),
		       status, COALESCE(user_given_task, ''), COALESCE(latest_plan, ''), COALESCE(total_cost_usd, 0),
		       COALESCE(sandbox_boot_ms, 0), COALESCE(first_token_ms, 0), COALESCE(cached_tokens, 0),
		       created_at, updated_at
		FROM tasks
		WHERE id = $1;
	`

	var task Task
	err := s.dbPool.QueryRow(ctx, query, taskID).Scan(
		&task.ID,
		&task.UserID,
		&task.QueueName,
		&task.Status,
		&task.UserGivenTask,
		&task.LatestPlan,
		&task.TotalCostUSD,
		&task.SandboxBootMS,
		&task.FirstTokenMS,
		&task.CachedTokens,
		&task.CreatedAt,
		&task.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch task %s: %w", taskID, err)
	}

	return &task, nil
}

// UpdateTaskStatus transitions a task status (enforced by DB trigger).
func (s *TasksTableClient) UpdateTaskStatus(ctx context.Context, taskID string, status string) error {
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

// UpdateTaskPlan updates the generated plan text and status for a task.
func (s *TasksTableClient) UpdateTaskPlan(ctx context.Context, taskID string, plan string) error {
	query := `
		UPDATE tasks
		SET latest_plan = $2, updated_at = NOW()
		WHERE id = $1;
	`
	_, err := s.dbPool.Exec(ctx, query, taskID, plan)
	if err != nil {
		return fmt.Errorf("failed to update plan for task %s: %w", taskID, err)
	}

	return nil
}

// TransitionToQueued moves a task from 'created' to 'queued'.
func (s *TasksTableClient) TransitionToQueued(ctx context.Context, taskID string) error {
	query := `
		UPDATE tasks
		SET status = 'queued', updated_at = NOW()
		WHERE id = $1 AND status = 'created';
	`
	// Exec return some 'xyz', which here named as cmdTag, hence we can use RowsAffected.
	cmdTag, err := s.dbPool.Exec(ctx, query, taskID)
	if err != nil {
		return fmt.Errorf("failed to transition task %s to queued: %w", taskID, err)
	}
	if cmdTag.RowsAffected() == 0 {
		return fmt.Errorf("task %s is not in 'created' state", taskID)
	}

	return nil
}

// UpdateUsageMetrics updates speed, token, and cost metrics for a task.
func (s *TasksTableClient) UpdateUsageMetrics(ctx context.Context, taskID string, sandboxBootMs int, firstTokenMs int, cachedTokens int, costUSD float64) error {
	query := `
		UPDATE tasks
		SET sandbox_boot_ms = $2,
		    first_token_ms = $3,
		    cached_tokens = $4,
		    total_cost_usd = $5,
		    updated_at = NOW()
		WHERE id = $1;
	`
	_, err := s.dbPool.Exec(ctx, query, taskID, sandboxBootMs, firstTokenMs, cachedTokens, costUSD)
	if err != nil {
		return fmt.Errorf("failed to update usage metrics for task %s: %w", taskID, err)
	}

	return nil
}

// ListRecentTasks retrieves the most recently created tasks.
func (s *TasksTableClient) ListRecentTasks(ctx context.Context, limit int) ([]Task, error) {
	if limit <= 0 {
		limit = 20
	}

	query := `
		SELECT id, status, COALESCE(user_given_task, ''), COALESCE(latest_plan, ''), COALESCE(total_cost_usd, 0),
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
			&t.UserGivenTask,
			&t.LatestPlan,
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
