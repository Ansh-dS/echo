package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github/Ansh-dS/echo/internal/queue"
	"github/Ansh-dS/echo/internal/store"
)

// single user can only open 'x' tasks.
const defaultMaxActivePerUser = 10

// Server serves all HTTP endpoints for tasks and live updates.
type Server struct {
	taskStore        *store.TasksTableClient
	queue            *queue.RedisTaskClient
	githubStore      store.GitHubDBSendRequest
	githubCfg        GitHubAppConfig
	authMiddleware   *ClerkAuthClient
	maxActivePerUser int
}

// ServerDeps groups the dependencies required to construct an API Server.
type ServerDeps struct {
	TaskStore  *store.TasksTableClient
	Queue      *queue.RedisTaskClient
	GitHubDB   store.GitHubDBSendRequest
	GitHubCfg  GitHubAppConfig
	AuthClient *ClerkAuthClient
}

// NewServer constructs an API Server with all required dependencies.
func NewServer(deps ServerDeps) *Server {
	return &Server{
		taskStore:        deps.TaskStore,
		queue:            deps.Queue,
		githubStore:      deps.GitHubDB,
		githubCfg:        deps.GitHubCfg,
		authMiddleware:   deps.AuthClient,
		maxActivePerUser: defaultMaxActivePerUser,
	}
}

// createTaskRequest represents the JSON request payload to create a task.
type createTaskRequest struct {
	UserID       string `json:"user_id,omitempty"`
	GitHubRepoID int64  `json:"github_repo_id,omitempty"`
	QueueName    string `json:"queue_name,omitempty"`
	Instructions string `json:"instructions"`
}

// CreateTask handles POST /task:
func (s *Server) CreateTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// 1. Decode JSON request body
	var req createTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, http.ErrBodyNotAllowed) {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	// 2. Read verified Clerk userID from auth middleware context
	userID := ClerkUserIDFromContext(ctx)
	if userID == "" {
		if s.authMiddleware != nil {
			writeJSONError(w, http.StatusUnauthorized, "authentication required")
			return
		}
		userID = "default"
	}

	// 2b. Verify repo ownership when a GitHub repository is targeted
	if req.GitHubRepoID > 0 && s.githubStore != nil {
		if _, err := s.githubStore.VerifyUserRepoAccess(ctx, userID, req.GitHubRepoID); err != nil {
			if errors.Is(err, store.ErrRepoAccessDenied) {
				writeJSONError(w, http.StatusForbidden, "repository access denied or disconnected")
				return
			}
			writeJSONError(w, http.StatusInternalServerError, "failed to verify repository access")
			return
		}
	}

	// 3. Persist task and pending queue entry atomically (enforcing user limit)
	task, err := s.taskStore.CreateTaskInTasksAndPTaskTable(ctx, userID, req.QueueName, req.Instructions, s.maxActivePerUser)
	if err != nil {
		if errors.Is(err, store.ErrUserLimitExceeded) {
			writeJSONError(w, http.StatusTooManyRequests, "active task limit exceeded for user")
			return
		}
		if errors.Is(err, queue.RedisQueueFullErr) {
			writeJSONError(w, http.StatusServiceUnavailable, "queue is saturated, try again later")
			return
		}
		slog.Error("failed to create task with pending queue", "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to create task")
		return
	}

	// 4. Immediately return 202 Accepted without waiting for Redis or worker execution
	writeJSON(w, http.StatusAccepted, task)
}

// GetTask handles GET /tasks/{id}: returns the current state of the requested task.
func (s *Server) GetTask(w http.ResponseWriter, r *http.Request) {
	taskID := extractIDFromPath(r)
	if taskID == "" {
		writeJSONError(w, http.StatusBadRequest, "task id is required")
		return
	}

	task, err := s.taskStore.GetTaskByID(r.Context(), taskID)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "task not found")
		return
	}

	writeJSON(w, http.StatusOK, task)
}

// ListTasks handles GET /tasks: returns the most recent tasks.
func (s *Server) ListTasks(w http.ResponseWriter, r *http.Request) {
	tasks, err := s.taskStore.ListRecentTasks(r.Context(), 30)
	if err != nil {
		slog.Error("failed to list tasks", "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list tasks")
		return
	}

	writeJSON(w, http.StatusOK, tasks)
}

// ApproveTask handles POST /tasks/{id}/approve:
// Approves the generated plan and moves status from waiting_for_user to running.
func (s *Server) ApproveTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	taskID := extractIDFromPath(r)
	if taskID == "" {
		writeJSONError(w, http.StatusBadRequest, "task id is required")
		return
	}

	task, err := s.taskStore.GetTaskByID(ctx, taskID)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "task not found")
		return
	}

	if task.Status != "waiting_for_user" {
		writeJSONError(w, http.StatusConflict, fmt.Sprintf("task is in '%s' status, must be 'waiting_for_user' to approve", task.Status))
		return
	}

	if err := s.taskStore.UpdateTaskStatus(ctx, taskID, "running"); err != nil {
		slog.Error("failed to update task status to running", "task_id", taskID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to approve task")
		return
	}

	_ = s.queue.SaveAndPublishTaskUpdateInRedis(ctx, queue.TaskUpdateToBrowser{
		Type:   "status",
		TaskID: taskID,
		Data:   map[string]string{"status": "running"},
	})

	writeJSON(w, http.StatusOK, map[string]string{"status": "running"})
}

// extractIDFromPath extracts the {id} path parameter.
func extractIDFromPath(r *http.Request) string {
	id := r.PathValue("id")
	if id != "" {
		return id
	}

	// Fallback URL segment parsing
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	for i, part := range parts {
		if part == "tasks" && i+1 < len(parts) {
			return parts[i+1]
		}
	}
	return ""
}

// writeJSON writes a JSON response with status code.
func writeJSON(w http.ResponseWriter, statusCode int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(data)
}

// writeJSONError writes an error response in JSON format.
func writeJSONError(w http.ResponseWriter, statusCode int, message string) {
	writeJSON(w, statusCode, map[string]string{"error": message})
}
