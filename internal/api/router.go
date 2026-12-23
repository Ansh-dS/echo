package api

import (
	"net/http"
)

// NewRouter constructs and configures HTTP routes for the API gateway.
func NewRouter(s *Server) http.Handler {
	mux := http.NewServeMux()

	// Task endpoints
	mux.HandleFunc("POST /task", s.CreateTask)
	mux.HandleFunc("GET /tasks", s.ListTasks)
	mux.HandleFunc("GET /tasks/{id}", s.GetTask)
	mux.HandleFunc("POST /tasks/{id}/approve", s.ApproveTask)

	// Live event streaming endpoint
	mux.HandleFunc("GET /tasks/{id}/events", s.PushLiveTaskUpdatesToBrowser)

	// Health check endpoint
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	return enableCORS(mux)
}

// enableCORS adds standard CORS headers for local web dashboard communication.
func enableCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
