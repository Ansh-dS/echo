package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
)

// TaskTypeProcess identifies the agent execution job.
const TaskTypeProcess = "task:process"

// ErrQueueSaturated indicates Redis is out of memory or unable to accept new tasks.
var ErrQueueSaturated = errors.New("queue is saturated or out of memory")

// TaskPayload represents task information placed onto the Redis queue.
type TaskPayload struct {
	ID           string    `json:"id"`
	TenantID     string    `json:"tenant_id,omitempty"`
	QueueName    string    `json:"queue_name,omitempty"`
	Status       string    `json:"status"`
	Instructions string    `json:"instructions"`
	CreatedAt    time.Time `json:"created_at"`
}

// StreamEvent represents a real-time event broadcast to SSE subscribers.
type StreamEvent struct {
	EventID   string    `json:"event_id,omitempty"`
	Type      string    `json:"type"` // "status", "thought", "tool_call", "tool_result", "plan", "done"
	TaskID    string    `json:"task_id"`
	Payload   any       `json:"payload"`
	Timestamp time.Time `json:"timestamp"`
}

// TaskQueue manages enqueuing tasks and publishing streaming events via Redis.
type TaskQueue struct {
	asynqClient *asynq.Client
	redisClient *redis.Client
}

// NewTaskQueue constructs a TaskQueue with the provided Asynq and Redis clients.
func NewTaskQueue(asynqClient *asynq.Client, redisClient *redis.Client) *TaskQueue {
	return &TaskQueue{
		asynqClient: asynqClient,
		redisClient: redisClient,
	}
}

// Enqueue marshals the task payload and submits it to the appropriate priority queue.
func (q *TaskQueue) Enqueue(ctx context.Context, payload TaskPayload) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal task payload: %w", err)
	}

	return q.EnqueueRaw(ctx, payload.ID, payload.QueueName, data)
}

// EnqueueRaw submits a pre-serialized payload with a deterministic TaskID for idempotent dispatch.
func (q *TaskQueue) EnqueueRaw(ctx context.Context, taskID string, queueName string, data []byte) error {
	targetQueue := normalizeQueue(queueName)

	opts := []asynq.Option{
		asynq.Queue(targetQueue),
		asynq.MaxRetry(3),
		asynq.Timeout(30 * time.Minute),
		asynq.Retention(24 * time.Hour),
	}
	if taskID != "" {
		opts = append(opts, asynq.TaskID(taskID))
	}

	task := asynq.NewTask(TaskTypeProcess, data, opts...)

	_, err := q.asynqClient.EnqueueContext(ctx, task)
	if err != nil {
		if errors.Is(err, asynq.ErrTaskIDConflict) {
			return nil
		}
		if isRedisSaturatedError(err) {
			return fmt.Errorf("%w: %v", ErrQueueSaturated, err)
		}
		return fmt.Errorf("failed to enqueue task %s: %w", taskID, err)
	}

	return nil
}

func normalizeQueue(name string) string {
	switch name {
	case QueueInteractiveResume, QueueStandardRun, QueueEvalBatch:
		return name
	default:
		return QueueStandardRun
	}
}

func isRedisSaturatedError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToUpper(err.Error())
	return strings.Contains(msg, "OOM") ||
		strings.Contains(msg, "MAXMEMORY") ||
		strings.Contains(msg, "LOADING") ||
		strings.Contains(msg, "BUSY")
}

// channelName returns the Redis Pub/Sub channel for a given task.
func channelName(taskID string) string {
	return fmt.Sprintf("echo:task:%s:events", taskID)
}

func streamKey(taskID string) string {
	return fmt.Sprintf("echo:task:%s:stream", taskID)
}

// PublishEvent records the event in a bounded Redis Stream (for Last-Event-ID replay)
// and broadcasts it to the Redis Pub/Sub channel for live subscribers.
func (q *TaskQueue) PublishEvent(ctx context.Context, event StreamEvent) error {
	if q.redisClient == nil {
		return nil
	}

	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	rawData, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal stream event: %w", err)
	}

	// Append to bounded Redis Stream for reconnect replay
	key := streamKey(event.TaskID)
	streamID, err := q.redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: key,
		MaxLen: 1000,
		Approx: true,
		Values: map[string]any{"data": string(rawData)},
	}).Result()
	if err == nil {
		event.EventID = streamID
		_ = q.redisClient.Expire(ctx, key, 24*time.Hour).Err()
		if updatedData, marshalErr := json.Marshal(event); marshalErr == nil {
			rawData = updatedData
		}
	}

	return q.redisClient.Publish(ctx, channelName(event.TaskID), rawData).Err()
}

// ReadMissedEvents fetches events from the Redis Stream strictly after lastEventID.
func (q *TaskQueue) ReadMissedEvents(ctx context.Context, taskID string, lastEventID string) ([]StreamEvent, error) {
	if q.redisClient == nil || lastEventID == "" {
		return nil, nil
	}

	entries, err := q.redisClient.XRange(ctx, streamKey(taskID), "("+lastEventID, "+").Result()
	if err != nil {
		return nil, fmt.Errorf("failed to read missed stream events: %w", err)
	}

	missed := make([]StreamEvent, 0, len(entries))
	for _, entry := range entries {
		raw, ok := entry.Values["data"].(string)
		if !ok {
			continue
		}
		var ev StreamEvent
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			continue
		}
		ev.EventID = entry.ID
		missed = append(missed, ev)
	}
	return missed, nil
}

// SubscribeToTaskChannel opens a Redis Pub/Sub subscription on the task's event channel.
func (q *TaskQueue) SubscribeToTaskChannel(ctx context.Context, taskID string) *redis.PubSub {
	if q.redisClient == nil {
		return nil
	}
	return q.redisClient.Subscribe(ctx, channelName(taskID))
}

// Close gracefully releases client resources.
func (q *TaskQueue) Close() error {
	if q.asynqClient != nil {
		_ = q.asynqClient.Close()
	}
	if q.redisClient != nil {
		_ = q.redisClient.Close()
	}
	return nil
}
