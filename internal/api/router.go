package api

import (
	"net/http"
)

// NewRouter constructs and configures HTTP routes for the API gateway.
func NewRouter(s *Server) http.Handler {
	router := http.NewServeMux()

	// Task endpoints
	router.HandleFunc("POST /task", s.CreateTask)
	router.HandleFunc("GET /tasks", s.ListTasks)
	router.HandleFunc("GET /tasks/{id}", s.GetTask)
	router.HandleFunc("POST /tasks/{id}/approve", s.ApproveTask)

	// Live event streaming endpoint
	router.HandleFunc("GET /tasks/{id}/events", s.PushLiveTaskUpdatesToBrowser)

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
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
