package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ToolCall represents a unique record for a single tool invocation.
type ToolCall struct {
	UniqueKey    string    `json:"unique_key"`
	TaskID       string    `json:"task_id"`
	Step         int       `json:"step"`
	ToolName     string    `json:"tool_name"`
	Status       string    `json:"status"` // "started", "completed", "failed"
	Output       string    `json:"output"`
	ErrorMessage string    `json:"error_message"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// ToolCallsClient guards tool calls against duplicate runs across worker retries.
type ToolCallsClient interface {
	AddOrGetOldToolCall(ctx context.Context, key string, taskID string, step int, toolName string) (*ToolCall, bool, error)
	StoreMetadataToolCallEnds(ctx context.Context, key string, status string, output string, errorMsg string) error
}

// BuildToolCallKey computes a deterministic SHA-256 key for a tool call.
func BuildToolCallKey(taskID string, step int, toolCallID string) string {
	// 1. Combine task ID, step number, and tool call ID into one string
	raw := fmt.Sprintf("%s:%d:%s", taskID, step, toolCallID)
	// 2. Hash with SHA-256 and encode as hex for a fixed-length unique key
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// ToolCallsTableClient persists tool call records in PostgreSQL.
type ToolCallsTableClient struct {
	client *pgxpool.Pool
}

// NewToolCallsTableClient constructs a ToolCallsTableClient.
func NewToolCallsTableClient(client *pgxpool.Pool) *ToolCallsTableClient {
	return &ToolCallsTableClient{client: client}
}

// AddOrGetOldToolCall inserts a 'started' row with ON CONFLICT DO NOTHING.
// If the key already exists, it returns (existingRecord, false, nil).
func (s *ToolCallsTableClient) AddOrGetOldToolCall(
	ctx context.Context,
	key string,
	taskID string,
	step int,
	toolName string,
) (*ToolCall, bool, error) {
	// 1. Upsert: Try inserting a 'started' row (do nothing if unique_key already exists)
	// if row already exists then it means it has got implemented or started before. so fetching that row only. 
	insertQuery := `
		INSERT INTO tool_calls (unique_key, task_id, step, tool_name, status)
		VALUES ($1, $2, $3, $4, 'started')
		ON CONFLICT (unique_key) DO NOTHING;
	`

	tag, err := s.client.Exec(ctx, insertQuery, key, taskID, step, toolName)
	if err != nil {
		return nil, false, fmt.Errorf("failed to start tool call %s: %w", key, err)
	}
	// 2. If 1 row was inserted, this worker owns the call and can run it
	if tag.RowsAffected() == 1 {
		return nil, true, nil
	}

	// 3. Otherwise, load and return the existing record (already running or completed)
	selectQuery := `
		SELECT unique_key, task_id, step, tool_name, status, output, error_message, created_at, updated_at
		FROM tool_calls
		WHERE unique_key = $1;
	`
	var existing ToolCall
	err = s.client.QueryRow(ctx, selectQuery, key).Scan(
		&existing.UniqueKey,
		&existing.TaskID,
		&existing.Step,
		&existing.ToolName,
		&existing.Status,
		&existing.Output,
		&existing.ErrorMessage,
		&existing.CreatedAt,
		&existing.UpdatedAt,
	)
	if err != nil {
		return nil, false, fmt.Errorf("failed to load existing tool call %s: %w", key, err)
	}

	return &existing, false, nil
}

// StoreMetadataToolCallEnds marks a tool call as 'completed' or 'failed' and stores its output.
func (s *ToolCallsTableClient) StoreMetadataToolCallEnds(
	ctx context.Context,
	key string,
	status string,
	output string,
	errorMsg string,
) error {
	// 1. Update status, output, and error_message for the tool call row
	updateQuery := `
		UPDATE tool_calls
		SET status = $2, output = $3, error_message = $4, updated_at = NOW()
		WHERE unique_key = $1;
	`
	if _, err := s.client.Exec(ctx, updateQuery, key, status, output, errorMsg); err != nil {
		return fmt.Errorf("failed to finish tool call %s: %w", key, err)
	}
	return nil
}

// MemoryToolCallsClient provides an in-memory client for unit tests.
type MemoryToolCallsClient struct {
	mu      sync.Mutex
	records map[string]ToolCall
}

// NewMemoryToolCallsClient constructs an in-memory tool calls client.
func NewMemoryToolCallsClient() *MemoryToolCallsClient {
	return &MemoryToolCallsClient{
		records: make(map[string]ToolCall),
	}
}

// AddOrGetOldToolCall records or retrieves an in-memory tool call by unique key.
func (m *MemoryToolCallsClient) AddOrGetOldToolCall(
	_ context.Context,
	key string,
	taskID string,
	step int,
	toolName string,
) (*ToolCall, bool, error) {
	// 1. Lock map and return existing record if this key already ran
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, exists := m.records[key]; exists {
		copyRec := existing
		return &copyRec, false, nil
	}

	// 2. Otherwise store a new 'started' record and grant execution
	now := time.Now().UTC()
	m.records[key] = ToolCall{
		UniqueKey: key,
		TaskID:    taskID,
		Step:      step,
		ToolName:  toolName,
		Status:    "started",
		CreatedAt: now,
		UpdatedAt: now,
	}
	return nil, true, nil
}

// StoreMetadataToolCallEnds updates an in-memory tool call status and output.
func (m *MemoryToolCallsClient) StoreMetadataToolCallEnds(
	_ context.Context,
	key string,
	status string,
	output string,
	errorMsg string,
) error {
	// 1. Lock map and look up the tool call record
	m.mu.Lock()
	defer m.mu.Unlock()

	rec, exists := m.records[key]
	if !exists {
		return fmt.Errorf("tool call %s not found", key)
	}

	// 2. Update status, output, error, and timestamp
	rec.Status = status
	rec.Output = output
	rec.ErrorMessage = errorMsg
	rec.UpdatedAt = time.Now().UTC()
	m.records[key] = rec
	return nil
}
