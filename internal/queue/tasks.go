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

// ProcessingQueueTaskType identifies the agent execution job in Redis Asynq.
const ProcessingQueueTaskType = "task:process"

// RedisQueueFullErr indicates Redis is out of memory or unable to accept new tasks.
var RedisQueueFullErr = errors.New("queue is saturated or out of memory")

// QueuedTaskInRedis represents task information placed onto the Redis queue.
type QueuedTaskInRedis struct {
	ID            string    `json:"id"`
	UserID        string    `json:"user_id,omitempty"`
	QueueName     string    `json:"queue_name,omitempty"`
	Status        string    `json:"status"`
	UserGivenTask string    `json:"user_given_task"`
	CreatedAt     time.Time `json:"created_at"`
}

// TaskUpdateToBrowser represents a real-time update broadcast to SSE subscribers.
type TaskUpdateToBrowser struct {
	LastUpdateID string    `json:"event_id,omitempty"`
	Type         string    `json:"type"` // "status", "thought", "tool_call", "tool_result", "plan", "done"
	TaskID       string    `json:"task_id"`
	Data         any       `json:"payload"`
	Timestamp    time.Time `json:"timestamp"`
}

// RedisTaskClient manages adding tasks to Redis Asynq and sending live task updates via Redis.
type RedisTaskClient struct {
	asynqClient *asynq.Client
	redisClient *redis.Client
}

// NewRedisTaskClient constructs a RedisTaskClient with the provided Asynq and Redis clients.
func NewRedisTaskClient(asynqClient *asynq.Client, redisClient *redis.Client) *RedisTaskClient {
	return &RedisTaskClient{
		asynqClient: asynqClient,
		redisClient: redisClient,
	}
}

// AddTaskToRedis marshals the task and submits it to the appropriate priority queue.
func (q *RedisTaskClient) AddTaskToRedis(ctx context.Context, task QueuedTaskInRedis) error {
	// 1. Serialize task struct into JSON bytes
	data, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("failed to marshal queued task: %w", err)
	}

	// 2. Submit serialized task bytes to Redis Asynq
	return q.AddTaskJSONBToRedis(ctx, task.ID, task.QueueName, data)
}

// AddTaskJSONBToRedis submits pre-serialized task JSON with a deterministic TaskID for idempotent dispatch.
func (q *RedisTaskClient) AddTaskJSONBToRedis(ctx context.Context, taskID string, queueName string, data []byte) error {
	// 1. Ensure queueName is valid (falls back to standard_run)
	targetQueue := correctingQueueName(queueName)

	// 2. Configure Asynq priority queue, retries, timeout, retention, and unique TaskID
	opts := []asynq.Option{
		asynq.Queue(targetQueue),
		asynq.MaxRetry(3),
		asynq.Timeout(30 * time.Minute),
		asynq.Retention(24 * time.Hour),
	}
	if taskID != "" {
		opts = append(opts, asynq.TaskID(taskID))
	}

	// 3. Push the job onto Redis Asynq
	task := asynq.NewTask(ProcessingQueueTaskType, data, opts...) // Just creates client.
	_, err := q.asynqClient.EnqueueContext(ctx, task)             // This actually tries to add new row.

	// 4. Ignore duplicate TaskID conflicts and map Redis memory/busy errors
	if err != nil {
		if errors.Is(err, asynq.ErrTaskIDConflict) {
			return nil
		}
		if isRedisFullError(err) {
			return fmt.Errorf("%w: %v", RedisQueueFullErr, err)
		}
		return fmt.Errorf("failed to add task %s to redis: %w", taskID, err)
	}

	return nil
}

func correctingQueueName(queueName string) string {
	switch queueName {
	case QueueInteractiveResume, QueueStandardRun, QueueEvalBatch:
		return queueName
	default:
		return QueueStandardRun
	}
}

func isRedisFullError(err error) bool {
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

func taskProgressLogKeyRedis(taskID string) string {
	return fmt.Sprintf("echo:task:%s:stream", taskID)
}

// SaveAndPublishTaskUpdateInRedis records the update in a Redis history (for Last-Event-ID replay)
// and broadcasts it to the Redis Pub/Sub channel for live subscribers.
func (q *RedisTaskClient) SaveAndPublishTaskUpdateInRedis(ctx context.Context, updateForBrowser TaskUpdateToBrowser) error {
	// 1. Skip if Redis client is not configured
	if q.redisClient == nil {
		return nil
	}

	// 2. Stamp timestamp and serialize update to JSON
	if updateForBrowser.Timestamp.IsZero() {
		updateForBrowser.Timestamp = time.Now().UTC()
	}

	taskUpdateJSON, err := json.Marshal(updateForBrowser)
	if err != nil {
		return fmt.Errorf("failed to marshal task update: %w", err)
	}

	// 3. Append to Redis Stream (max 1000 entries, 24h TTL) for reconnect replay
	progressLogKey := taskProgressLogKeyRedis(updateForBrowser.TaskID)
	lastUpdateID, err := q.redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: progressLogKey,
		MaxLen: 1000,
		Approx: true,
		Values: map[string]any{"data": string(taskUpdateJSON)},
	}).Result()

	// Attach the Redis-generated lastUpdateID for SSE Last-Event-ID replay and set a 24h TTL
	if err == nil {
		updateForBrowser.LastUpdateID = lastUpdateID
		_ = q.redisClient.Expire(ctx, progressLogKey, 24*time.Hour).Err()

		// after adding progressLogid, we are converting that updates to JSONbytes.
		if updatedJSON, marshalErr := json.Marshal(updateForBrowser); marshalErr == nil {
			taskUpdateJSON = updatedJSON
		}
	}

	// 4. Broadcast live update at channelName channelName(updateForBrowser.TaskID).
	return q.redisClient.Publish(ctx, channelName(updateForBrowser.TaskID), taskUpdateJSON).Err()
}

// GetUpdatesAfterLastUpdateID fetches updates from the Redis history strictly after lastUpdateID,
// or from the beginning of the stream when lastUpdateID is empty.
func (q *RedisTaskClient) GetUpdatesAfterLastUpdateID(ctx context.Context, taskID string, lastUpdateID string) ([]TaskUpdateToBrowser, error) {
	// 1. Skip if Redis is unconfigured
	if q.redisClient == nil {
		return nil, nil
	}

	// 2. Read from the beginning ("-") on first connect, or strictly after lastUpdateID ("(") on reconnect
	startRange := "-"
	if lastUpdateID != "" {
		startRange = "(" + lastUpdateID
	}

	entries, err := q.redisClient.XRange(ctx, taskProgressLogKeyRedis(taskID), startRange, "+").Result()
	if err != nil {
		return nil, fmt.Errorf("failed to read missed task updates: %w", err)
	}

	// 3. Decode each stored JSON entry into TaskUpdateToBrowser structs/
	// each entry have it's own id.
	missed := make([]TaskUpdateToBrowser, 0, len(entries))
	for _, entry := range entries {
		raw, ok := entry.Values["data"].(string)
		if !ok {
			continue
		}

		var upd TaskUpdateToBrowser
		if err := json.Unmarshal([]byte(raw), &upd); err != nil {
			continue
		}

		upd.LastUpdateID = entry.ID
		missed = append(missed, upd)
	}
	return missed, nil
}

// SubscribeToRedisChannelForTaskUpdates opens a Redis Pub/Sub subscription on the task's update channel.
func (q *RedisTaskClient) SubscribeToRedisChannelForTaskUpdates(ctx context.Context, taskID string) *redis.PubSub {
	if q.redisClient == nil {
		return nil
	}
	return q.redisClient.Subscribe(ctx, channelName(taskID))
}

// Close gracefully releases client resources.
func (q *RedisTaskClient) Close() error {
	if q.asynqClient != nil {
		_ = q.asynqClient.Close()
	}
	if q.redisClient != nil {
		_ = q.redisClient.Close()
	}
	return nil
}
