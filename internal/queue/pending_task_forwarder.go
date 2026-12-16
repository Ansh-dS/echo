package queue

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github/Ansh-dS/echo/internal/store"
)

// PendingTaskToRedisForwarder forwards pending tasks from PostgreSQL (pending_tasks) to the Redis queue
// using LISTEN/NOTIFY with a SKIP LOCKED fallback poll.
type PendingTaskToRedisForwarder struct {
	databaseURL       string
	taskStore         *store.TasksTableClient
	taskQueue         *RedisTaskClient
	pollInterval      time.Duration
	maxTasksToForward int
}

// NewPendingTaskToRedisForwarder constructs a PendingTaskToRedisForwarder.
func NewPendingTaskToRedisForwarder(databaseURL string, taskStore *store.TasksTableClient, taskQueue *RedisTaskClient) *PendingTaskToRedisForwarder {
	return &PendingTaskToRedisForwarder{
		databaseURL:       databaseURL,
		taskStore:         taskStore,
		taskQueue:         taskQueue,
		pollInterval:      2 * time.Second,
		maxTasksToForward: 50,
	}
}


// Run blocks until ctx is cancelled, forwarding pending tasks on notification or poll.
func (f *PendingTaskToRedisForwarder) Run(ctx context.Context) {
	// 1. Forward any existing backlog immediately on startup
	f.forwardBatch(ctx)

	// 2. notify channel and ticker: use to run forwardbatch. 
	// notify: something gets add to postgres channel, our notify gets struct hence we execute forwardBatch. 
	notifyCh := make(chan struct{}, 1)
	go f.connectingToChannelAndListenNotifications(ctx, notifyCh)

	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()

	// 3. Wait for instant notifications, periodic polls, or shutdown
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


// Runs only one time in Run(), rest of the time forward batch runs. 
func (f *PendingTaskToRedisForwarder) connectingToChannelAndListenNotifications(ctx context.Context, notifyCh chan<- struct{}) {
	for {
		// 1. Exit if the service is shutting down
		if ctx.Err() != nil {
			return
		}

		// 2. Open a dedicated Postgres connection (separate from dbPool) for LISTEN
		dbConn, err := pgx.Connect(ctx, f.databaseURL)
		if err != nil {
			slog.Warn("outbox listener failed to connect, relying on poll", "error", err)
			select {
			case <-ctx.Done():		// if app is shutting, then don't wait. 
				return
			case <-time.After(5 * time.Second):	// if not then wait for 5 seconds here. 
				continue
			}
		}

		// 3. Subscribe to the pending_tasks NOTIFY channel=> LISTEN: is command, whereas pending_tasks: is a channel name b/w postgress and queue. 
		if _, err := dbConn.Exec(ctx, "LISTEN pending_task_notifier_channel"); err != nil {
			_ = dbConn.Close(context.Background())
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				continue
			}
		}

		// 4. Block waiting for notifications and wake up Run() via notifyCh
		for {
			_, err := dbConn.WaitForNotification(ctx)	// We are waiting at this point. In next iteration, we still get stuck here. 
			if err != nil {
				_ = dbConn.Close(context.Background())
				break
			}
			
			select {
			case notifyCh <- struct{}{}: //we don't add anything when notifyCh full. 
			default:
			}
		}
	}
}


func (f *PendingTaskToRedisForwarder) forwardBatch(ctx context.Context) {
	for {
		// 1. Stop draining if the service is shutting down
		if ctx.Err() != nil {
			return
		}

		// 2. Claim up to maxTasksToForward rows from Postgres and push each into Redis
		forwardedCount, err := f.taskStore.ForwardPendingToRedis(ctx, f.maxTasksToForward, func(c context.Context, item store.PendingTask) error {
			return f.taskQueue.AddTaskJSONBToRedis(c, item.TaskID, item.QueueName, item.UserTaskJSONB)
		})
		if err != nil {
			slog.Warn("pending task forward batch failed", "error", err)
			return
		}

		// 3. Stop looping once fewer than maxTasksToForward rows remain
		if forwardedCount < f.maxTasksToForward {
			return
		}
	}
}

