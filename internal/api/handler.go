package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gorilla/mux"
	"github.com/primelpj/nexus/internal/models"
	"github.com/primelpj/nexus/internal/queue"
	"github.com/primelpj/nexus/internal/worker"
)

// Handler holds dependencies for all HTTP handlers
type Handler struct {
	manager *queue.Manager
	pool    *worker.Pool
}

func NewHandler(m *queue.Manager, p *worker.Pool) *Handler {
	return &Handler{manager: m, pool: p}
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// POST /api/v1/jobs
func (h *Handler) EnqueueJob(w http.ResponseWriter, r *http.Request) {
	var req models.EnqueueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	job, err := h.manager.Enqueue(&req)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, job)
}

// GET /api/v1/jobs/{id}
func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	job, err := h.manager.GetJob(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, job)
}

// DELETE /api/v1/jobs/{id}
func (h *Handler) DeleteJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	if err := h.manager.DeleteJob(id); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// GET /api/v1/jobs?queue=x&status=pending&limit=50&offset=0
func (h *Handler) ListJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	queueName := q.Get("queue")
	status := models.JobStatus(q.Get("status"))

	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 50
	}
	offset, _ := strconv.Atoi(q.Get("offset"))

	jobs, total, err := h.manager.ListJobs(queueName, status, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"jobs": jobs, "total": total, "limit": limit, "offset": offset,
	})
}

// POST /api/v1/queues/{queue}/retry-dead
func (h *Handler) RetryDead(w http.ResponseWriter, r *http.Request) {
	queueName := mux.Vars(r)["queue"]
	count, err := h.manager.RetryDead(queueName)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"requeued": count, "queue": queueName})
}

// GET /api/v1/stats
func (h *Handler) GetStats(w http.ResponseWriter, r *http.Request) {
	stats, err := h.manager.GetStats()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	processed, failed, size := h.pool.Stats()
	stats.WorkerCount = size
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"system":  stats,
		"workers": map[string]interface{}{"count": size, "processed": processed, "failed": failed},
	})
}

// GET /healthz
func (h *Handler) Healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// GET /metrics  — Prometheus text format
func (h *Handler) Metrics(w http.ResponseWriter, r *http.Request) {
	stats, _ := h.manager.GetStats()
	processed, failed, workerCount := h.pool.Stats()

	var sb strings.Builder
	sb.WriteString("# HELP nexus_jobs_pending Pending jobs per queue\n")
	sb.WriteString("# TYPE nexus_jobs_pending gauge\n")
	if stats != nil {
		for _, qs := range stats.Queues {
			sb.WriteString(fmt.Sprintf("nexus_jobs_pending{queue=%q} %d\n", qs.Name, qs.Pending))
			sb.WriteString(fmt.Sprintf("nexus_jobs_running{queue=%q} %d\n", qs.Name, qs.Running))
			sb.WriteString(fmt.Sprintf("nexus_jobs_completed{queue=%q} %d\n", qs.Name, qs.Completed))
			sb.WriteString(fmt.Sprintf("nexus_jobs_dead{queue=%q} %d\n", qs.Name, qs.Dead))
		}
	}
	sb.WriteString(fmt.Sprintf("nexus_workers_total %d\n", workerCount))
	sb.WriteString(fmt.Sprintf("nexus_jobs_processed_total %d\n", processed))
	sb.WriteString(fmt.Sprintf("nexus_jobs_failed_total %d\n", failed))

	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(sb.String()))
}
