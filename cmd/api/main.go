package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github/Ansh-dS/echo/internal/api"
	"github/Ansh-dS/echo/internal/queue"
	"github/Ansh-dS/echo/internal/store"
)

type Config struct {
	HTTPPort    string
	DatabaseURL string
	RedisAddr   string
	RedisPass   string
}

func loadConfig() Config {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		databaseURL = "postgres://echo_admin:echo_password@localhost:5432/echo_db?sslmode=disable"
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	redisPass := os.Getenv("REDIS_PASSWORD")
	if redisPass == "" {
		redisPass = "echo_password"
	}

	return Config{
		HTTPPort:    port,
		DatabaseURL: databaseURL,
		RedisAddr:   redisAddr,
		RedisPass:   redisPass,
	}
}

func main() {
	if err := run(); err != nil {
		slog.Error("api gateway failed", "error", err)
		os.Exit(1)
	}
}

// Start main server which rotues to other endpoints and also starts third party services like redis, queue etc.
func run() error {
	cfg := loadConfig()

	// Just watching any intrupt in operating sysytem like ctrl + C.
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	slog.Info("starting api gateway", "port", cfg.HTTPPort)

	// 1. Initialize PostgreSQL connection pool
	dbPool, err := store.NewDBPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer dbPool.Close()

	// 2. Initialize Stores and Queues
	tasksTableClient := store.NewTasksTableClient(dbPool)
	githubDBClient := store.NewGitHubAppTableClient(dbPool)

	queueCfg := queue.Config{
		RedisAddr: cfg.RedisAddr,
		RedisPass: cfg.RedisPass,
	}
	asynqClient := queue.NewAsynqClient(queueCfg)
	redisClient := queue.NewRedisClient(queueCfg)
	taskQueue := queue.NewRedisTaskClient(asynqClient, redisClient)
	defer taskQueue.Close()

	// Forward pending tasks from PostgreSQL to Redis Asynq (LISTEN/NOTIFY + SKIP LOCKED poll)
	pendingTaskForwarder := queue.NewPendingTaskToRedisForwarder(cfg.DatabaseURL, tasksTableClient, taskQueue)
	go pendingTaskForwarder.Run(ctx)

	// 3. Initialize HTTP API Server and Router
	clerkJWTVerifier := api.NewClerkAuthClient(api.ClerkAuthConfig{
		JWKSURL: os.Getenv("CLERK_JWKS_URL"),
		Issuer:  os.Getenv("CLERK_ISSUER"),
	})
	githubAppSettings := api.GitHubAppConfig{
		AppName:       os.Getenv("GITHUB_APP_SLUG"),
		WebhookSecret: os.Getenv("GITHUB_WEBHOOK_SECRET"),
		StateSecret:   os.Getenv("GITHUB_STATE_SECRET"),
	}
	apiServer := api.NewServer(api.ServerDeps{
		TaskStore:  tasksTableClient,
		Queue:      taskQueue,
		GitHubDB:   githubDBClient,
		GitHubCfg:  githubAppSettings,
		AuthClient: clerkJWTVerifier,
	})
	
	router := api.NewRouter(apiServer)

	server := &http.Server{
		Addr:         ":" + cfg.HTTPPort,
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// 4. Start HTTP Server in background
	serverErrCh := make(chan error, 1)
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
	}()

	slog.Info("api gateway listening", "addr", server.Addr)

	// 5. Wait for shutdown signal or fatal error
	select {
	case <-ctx.Done():
		slog.Info("shutdown signal received, draining connections...")
	case err := <-serverErrCh:
		return fmt.Errorf("server error encountered: %w", err)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("error during server shutdown: %w", err)
	}

	slog.Info("api gateway stopped cleanly")
	return nil
}
