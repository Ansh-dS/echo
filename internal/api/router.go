package api

import (
	"net/http"
)

// NewRouter constructs and configures HTTP routes for the API gateway.
func NewRouter(s *Server) http.Handler {
	router := http.NewServeMux()

	protect := func(h http.HandlerFunc) http.Handler {
		if s.authMiddleware != nil {
			return s.authMiddleware.Authenticate(h)
		}
		return h
	}

	// Task endpoints
	router.Handle("POST /task", protect(s.CreateTask))
	router.Handle("GET /tasks", protect(s.ListTasks))
	router.Handle("GET /tasks/{id}", protect(s.GetTask))
	router.Handle("POST /tasks/{id}/approve", protect(s.ApproveTask))

	// GitHub App endpoints
	router.Handle("GET /github/install-url", protect(s.GetGitHubInstallURL))
	router.Handle("GET /github/repos", protect(s.ListConnectedRepos))
	router.HandleFunc("GET /github/callback", s.HandleGitHubInstallCallback)
	router.HandleFunc("POST /github/webhook", s.HandleGitHubWebhook)

	// Live event streaming endpoint
	router.Handle("GET /tasks/{id}/events", protect(s.PushLiveTaskUpdatesToBrowser))

	// Health check endpoint
	router.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	return enableCORS(router)
}

// enableCORS adds standard CORS headers for local web dashboard communication.
func enableCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-User-ID")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
