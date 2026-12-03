package queue

import (
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
)

const (
	QueueInteractiveResume = "interactive_resume"
	QueueStandardRun       = "standard_run"
	QueueEvalBatch         = "eval_batch"
)

// PriorityQueues defines Asynq queue weights so interactive tasks preempt batch evals.
var PriorityQueues = map[string]int{
	QueueInteractiveResume: 6,
	QueueStandardRun:       3,
	QueueEvalBatch:         1,
}

// Config holds Redis connection and worker pool parameters.
type Config struct {
	RedisAddr   string
	RedisPass   string
	Concurrency int
	TaskTimeout time.Duration
}

// NewRedisClient creates a go-redis client for pub/sub operations.
func NewRedisClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPass,
	})
}

// NewAsynqClient creates an Asynq client for task enqueuing.
func NewAsynqClient(cfg Config) *asynq.Client {
	return asynq.NewClient(asynq.RedisClientOpt{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPass,
	})
}

// NewAsynqServer creates an Asynq server for background task processing.
func NewAsynqServer(cfg Config) *asynq.Server {
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 5
	}

	return asynq.NewServer(
		asynq.RedisClientOpt{
			Addr:     cfg.RedisAddr,
			Password: cfg.RedisPass,
		},
		asynq.Config{
			Concurrency:     concurrency,
			Queues:          PriorityQueues,
			ShutdownTimeout: 10 * time.Second,
		},
	)
}
