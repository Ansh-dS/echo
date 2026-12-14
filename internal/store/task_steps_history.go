package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TaskStepType identifies the category of recorded execution step.
type TaskStepType string

const (
	StepThought    TaskStepType = "thought"
	StepAction     TaskStepType = "action"
	StepToolCall   TaskStepType = "tool_call"
	StepToolResult TaskStepType = "tool_result"
	StepSystem     TaskStepType = "system"
)

// TaskStep represents a single immutable event-sourced step.
type TaskStep struct {
	ID         string         `json:"id"`
	TaskID     string         `json:"task_id"`
	StepIndx      int            `json:"step_indx"`
	Type       TaskStepType   `json:"type"`
	StepOutput    string         `json:"step_output"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	IsResumePoint bool           `json:"is_resume_point,omitempty"`
	CreatedAt  time.Time      `json:"created_at"`
}

// TaskStepsHistoryClient defines operations for recording and fetching task step histories.
type TaskStepsHistoryClient interface {
	AppendNewStep(ctx context.Context, step TaskStep) (*TaskStep, error)
	GetTaskStepsHistory(ctx context.Context, taskID string) ([]TaskStep, error)
	GetResumeHistory(ctx context.Context, taskID string) ([]TaskStep, error)
}

// TaskStepsHistoryTableClient persists task steps into PostgreSQL.
type TaskStepsHistoryTableClient struct {
	dbPool *pgxpool.Pool
}

// NewTaskStepsHistoryTableClient constructs a PostgreSQL task steps history client.
func NewTaskStepsHistoryTableClient(dbPool *pgxpool.Pool) *TaskStepsHistoryTableClient {
	return &TaskStepsHistoryTableClient{dbPool: dbPool}
}

// AppendNewStep appends a new task step to PostgreSQL with an auto-incrementing step per task.
func (s *TaskStepsHistoryTableClient) AppendNewStep(ctx context.Context, step TaskStep) (*TaskStep, error) {
	// 1. Validate required task_id
	if step.TaskID == "" {
		return nil, fmt.Errorf("task_id is required")
	}

	// 2. Serialize optional metadata map to JSON bytes
	metadataJSONB := []byte("{}")
	if len(step.Metadata) > 0 {
		var err error
		metadataJSONB, err = json.Marshal(step.Metadata)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal metadata: %w", err)
		}
	}

	// 3. Insert the step with the next sequential step number for this task
	query := `
		INSERT INTO task_steps_history (task_id, step_indx, type, step_output, metadata, is_resume_point, created_at)
		VALUES (
			$1,
			COALESCE((SELECT MAX(step_indx) + 1 FROM task_steps_history WHERE task_id = $1), 1),
			$2,
			$3,
			$4,
			$5,
			NOW()
		)
		RETURNING id, step_indx, created_at;
	`

	// 4. Execute insert and populate generated id, step, and created_at
	newStep := step
	err := s.dbPool.QueryRow(
		ctx,
		query,
		step.TaskID,
		string(step.Type),
		step.StepOutput,
		metadataJSONB,
		step.IsResumePoint,
	).Scan(&newStep.ID, &newStep.StepIndx, &newStep.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("failed to append task step for task %s: %w", step.TaskID, err)
	}

	return &newStep, nil
}

// GetTaskStepsHistory retrieves the complete chronological action history for a task.
func (s *TaskStepsHistoryTableClient) GetTaskStepsHistory(ctx context.Context, taskID string) ([]TaskStep, error) {
	// 1. Query all steps for the task in chronological order
	query := `
		SELECT id, task_id, step_indx, type, step_output, metadata, is_resume_point, created_at
		FROM task_steps_history
		WHERE task_id = $1
		ORDER BY step_indx ASC;
	`

	rows, err := s.dbPool.Query(ctx, query, taskID)
	if err != nil {
		return nil, fmt.Errorf("failed to query task steps for task %s: %w", taskID, err)
	}
	defer rows.Close()

	// 2. Decode streamed Postgres rows into TaskStep slice
	return scanAndDecodeStepHistory(rows)
}

// GetResumeHistory: Returns all the steps after last_resume_point. 
func (s *TaskStepsHistoryTableClient) GetResumeHistory(ctx context.Context, taskID string) ([]TaskStep, error) {
	// 1. Query steps starting from the latest resume point (or step 0 if none exists)
	query := `
		SELECT id, task_id, step_indx, type, step_output, metadata, is_resume_point, created_at
		FROM task_steps_history
		WHERE task_id = $1
		  AND step_indx >= COALESCE((SELECT MAX(step_indx) FROM task_steps_history WHERE task_id = $1 AND is_resume_point = TRUE), 0)
		ORDER BY step_indx ASC;
	`

	rows, err := s.dbPool.Query(ctx, query, taskID)
	if err != nil {
		return nil, fmt.Errorf("failed to query resume task steps for task %s: %w", taskID, err)
	}
	defer rows.Close()

	// 2. Decode streamed Postgres rows into TaskStep slice
	return scanAndDecodeStepHistory(rows)
}

func scanAndDecodeStepHistory(rows pgx.Rows) ([]TaskStep, error) {
	// 1. Stream each row and decode its fields and JSON metadata
	var history []TaskStep
	for rows.Next() {
		var (
			step         TaskStep
			rawType      string
			metadataJSONB []byte
		)

		if err := rows.Scan(
			&step.ID,
			&step.TaskID,
			&step.StepIndx,
			&rawType,
			&step.StepOutput,
			&metadataJSONB,
			&step.IsResumePoint,
			&step.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan task step row: %w", err)
		}

		// just unmarshal to append clear message in step_history. 
		step.Type = TaskStepType(rawType)
		if len(metadataJSONB) > 0 {
			_ = json.Unmarshal(metadataJSONB, &step.Metadata)
		}

		history = append(history, step)
	}

	// 2. Check for any stream iteration errors
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error reading task step rows: %w", err)
	}

	return history, nil
}


// For testing: if doesn't have postgress available. 
// MemoryTaskStepsClient provides an in-memory thread-safe client for testing.
type MemoryTaskStepsClient struct {
	mu      sync.RWMutex
	records map[string][]TaskStep
}

// NewMemoryTaskStepsClient constructs an in-memory task steps client.
func NewMemoryTaskStepsClient() *MemoryTaskStepsClient {
	return &MemoryTaskStepsClient{
		records: make(map[string][]TaskStep),
	}
}

// AppendNewStep adds a task step to the in-memory client.
func (m *MemoryTaskStepsClient) AppendNewStep(_ context.Context, step TaskStep) (*TaskStep, error) {
	// 1. Validate required task_id
	if step.TaskID == "" {
		return nil, fmt.Errorf("task_id is required")
	}

	// 2. Lock map and assign next step number, timestamp, and synthetic ID
	m.mu.Lock()
	defer m.mu.Unlock()

	history := m.records[step.TaskID]
	newStep := step
	newStep.StepIndx = len(history) + 1
	newStep.CreatedAt = time.Now().UTC()
	if newStep.ID == "" {
		newStep.ID = fmt.Sprintf("cp-%d", newStep.StepIndx)
	}

	// 3. Append step to in-memory history
	m.records[step.TaskID] = append(m.records[step.TaskID], newStep)
	return &newStep, nil
}

// GetTaskStepsHistory returns a copy of recorded task steps for a task.
func (m *MemoryTaskStepsClient) GetTaskStepsHistory(_ context.Context, taskID string) ([]TaskStep, error) {
	// 1. Acquire read lock and look up task history
	m.mu.RLock()
	defer m.mu.RUnlock()

	history, exists := m.records[taskID]
	if !exists {
		return []TaskStep{}, nil
	}

	// 2. Return a defensive copy so callers can't mutate internal slice
	copied := make([]TaskStep, len(history))
	copy(copied, history)
	return copied, nil
}

// GetResumeHistory returns task steps starting from the latest snapshot item if present.
func (m *MemoryTaskStepsClient) GetResumeHistory(_ context.Context, taskID string) ([]TaskStep, error) {
	// 1. Acquire read lock and look up task history
	m.mu.RLock()
	defer m.mu.RUnlock()

	history, exists := m.records[taskID]
	if !exists {
		return []TaskStep{}, nil
	}

	// 2. Walk backwards to find the latest resume point
	startIndex := 0
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].IsResumePoint {
			startIndex = i
			break
		}
	}

	// 3. Return a copy from that resume point forward
	slice := history[startIndex:]
	copied := make([]TaskStep, len(slice))
	copy(copied, slice)
	return copied, nil
}
