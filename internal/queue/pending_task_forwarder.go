package queue

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github/Ansh-dS/echo/internal/store"
)

// PendingTaskForwarder forwards pending tasks from PostgreSQL (pending_queue_tasks) to Redis Asynq
// using LISTEN/NOTIFY with a SKIP LOCKED fallback poll.
type PendingTaskForwarder struct {
	databaseURL  string
	taskStore    *store.TasksTableClient
	taskQueue    *RedisTaskClient
	pollInterval time.Duration
	batchSize    int
}

// NewPendingTaskForwarder constructs a PendingTaskForwarder.
func NewPendingTaskForwarder(databaseURL string, taskStore *store.TasksTableClient, taskQueue *RedisTaskClient) *PendingTaskForwarder {
	return &PendingTaskForwarder{
		databaseURL:  databaseURL,
		taskStore:    taskStore,
		taskQueue:    taskQueue,
		pollInterval: 2 * time.Second,
		batchSize:    50,
	}
}

// Run blocks until ctx is cancelled, forwarding pending tasks on notification or poll.
func (f *PendingTaskForwarder) Run(ctx context.Context) {
	// Forward any backlog immediately on startup
	f.forwardBatch(ctx)

	notifyCh := make(chan struct{}, 1)
	go f.listenNotifications(ctx, notifyCh)

	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-notifyCh:
			f.forwardBatch(ctx)
		case <-ticker.C:
			f.forwardBatch(ctx)
		}
	}
}

func (f *PendingTaskForwarder) forwardBatch(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		forwardedCount, err := f.taskStore.ForwardPendingToRedis(ctx, f.batchSize, func(c context.Context, item store.PendingTask) error {
			return f.taskQueue.AddTaskJSONBToRedis(c, item.TaskID, item.QueueName, item.UserTaskJSONB)
		})
		if err != nil {
			slog.Warn("pending task forward batch failed", "error", err)
			return
		}
		if forwardedCount < f.batchSize {
			return
		}
	}
}

func (f *PendingTaskForwarder) listenNotifications(ctx context.Context, notifyCh chan<- struct{}) {
	for {
		if ctx.Err() != nil {
			return
		}

		conn, err := pgx.Connect(ctx, f.databaseURL)
		if err != nil {
			slog.Warn("outbox listener failed to connect, relying on poll", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				continue
			}
		}

		if _, err := conn.Exec(ctx, "LISTEN pending_queue_tasks"); err != nil {
			_ = conn.Close(context.Background())
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				continue
			}
		}

		for {
			_, err := conn.WaitForNotification(ctx)
			if err != nil {
				_ = conn.Close(context.Background())
				break
			}
			select {
			case notifyCh <- struct{}{}:
			default:
			}
		}
	}
}
