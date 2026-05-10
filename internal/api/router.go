package api

import (
	"net/http"
	"time"

	"github.com/gorilla/mux"
	"github.com/primelpj/nexus/internal/queue"
	"github.com/primelpj/nexus/internal/worker"
)

func NewRouter(m *queue.Manager, p *worker.Pool) http.Handler {
	h := NewHandler(m, p)
	r := mux.NewRouter()

	// Middleware
	r.Use(loggingMiddleware)
	r.Use(corsMiddleware)

	// Health & metrics
	r.HandleFunc("/healthz", h.Healthz).Methods(http.MethodGet)
	r.HandleFunc("/metrics", h.Metrics).Methods(http.MethodGet)

	// API v1
	v1 := r.PathPrefix("/api/v1").Subrouter()
	v1.HandleFunc("/jobs",         h.EnqueueJob).Methods(http.MethodPost)
	v1.HandleFunc("/jobs",         h.ListJobs).Methods(http.MethodGet)
	v1.HandleFunc("/jobs/{id}",    h.GetJob).Methods(http.MethodGet)
	v1.HandleFunc("/jobs/{id}",    h.DeleteJob).Methods(http.MethodDelete)
	v1.HandleFunc("/stats",        h.GetStats).Methods(http.MethodGet)
	v1.HandleFunc("/queues/{queue}/retry-dead", h.RetryDead).Methods(http.MethodPost)

	return r
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(rw, r)
		_ = time.Since(start) // logged by caller in production
	})
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}
