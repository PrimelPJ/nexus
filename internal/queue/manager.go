package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/primelpj/nexus/internal/models"
	"github.com/primelpj/nexus/internal/storage"
)

const (
	defaultMaxAttempts = 3
	defaultTimeout     = 30 * time.Second
)

// Handler processes a job and returns optional result bytes
type Handler func(ctx context.Context, job *models.Job) ([]byte, error)

// Manager owns all named queues and coordinates enqueue/dequeue
type Manager struct {
	mu        sync.RWMutex
	queues    map[string]*PriorityQueue
	handlers  map[string]Handler
	store     storage.Store
	notify    chan struct{}
	startedAt time.Time
}

func NewManager(store storage.Store) *Manager {
	m := &Manager{
		queues:    make(map[string]*PriorityQueue),
		handlers:  make(map[string]Handler),
		store:     store,
		notify:    make(chan struct{}, 1),
		startedAt: time.Now(),
	}
	m.loadFromStorage()
	go m.schedulerLoop()
	return m
}

func (m *Manager) Register(jobType string, h Handler) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handlers[jobType] = h
}

func (m *Manager) GetHandler(jobType string) (Handler, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, ok := m.handlers[jobType]
	return h, ok
}

func (m *Manager) Enqueue(req *models.EnqueueRequest) (*models.Job, error) {
	if req.Queue == "" {
		return nil, fmt.Errorf("queue name required")
	}
	if req.Type == "" {
		return nil, fmt.Errorf("job type required")
	}

	payload, err := json.Marshal(req.Payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}

	now := time.Now().UTC()
	runAt := now
	if req.RunAt != nil && req.RunAt.After(now) {
		runAt = *req.RunAt
	}
	priority := req.Priority
	if priority == 0 {
		priority = models.PriorityNormal
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	timeout := time.Duration(req.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = defaultTimeout
	}

	job := &models.Job{
		ID:          uuid.New().String(),
		Queue:       req.Queue,
		Type:        req.Type,
		Payload:     payload,
		Priority:    priority,
		Status:      models.StatusPending,
		MaxAttempts: maxAttempts,
		CreatedAt:   now,
		UpdatedAt:   now,
		RunAt:       runAt,
		Metadata:    req.Metadata,
		Timeout:     timeout,
	}

	if err := m.store.SaveJob(job); err != nil {
		return nil, fmt.Errorf("persist job: %w", err)
	}

	if !runAt.After(now) {
		m.mu.Lock()
		m.getOrCreate(req.Queue).Push(job)
		m.mu.Unlock()
		m.signal()
	}
	return job, nil
}

func (m *Manager) Dequeue(ctx context.Context, queues []string) (*models.Job, error) {
	for {
		if job := m.tryDequeue(queues); job != nil {
			return job, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-m.notify:
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (m *Manager) Complete(jobID string, result []byte) error {
	return m.store.UpdateJob(jobID, func(j *models.Job) {
		now := time.Now().UTC()
		j.Status = models.StatusCompleted
		j.Result = result
		j.FinishedAt = &now
	})
}

func (m *Manager) Fail(jobID string, jobErr error) error {
	return m.store.UpdateJob(jobID, func(j *models.Job) {
		now := time.Now().UTC()
		j.Attempts++
		j.Error = jobErr.Error()
		if j.Attempts >= j.MaxAttempts {
			j.Status = models.StatusDead
			j.FinishedAt = &now
			log.Printf("[nexus] DLQ: job %s (%s) exhausted %d attempts", j.ID, j.Type, j.Attempts)
		} else {
			backoff := time.Duration(math.Pow(2, float64(j.Attempts))) * 5 * time.Second
			j.Status = models.StatusRetrying
			j.RunAt = now.Add(backoff)
			log.Printf("[nexus] retry %d/%d for job %s in %v", j.Attempts, j.MaxAttempts, j.ID, backoff)
		}
	})
}

func (m *Manager) GetJob(id string) (*models.Job, error) {
	return m.store.GetJob(id)
}

func (m *Manager) ListJobs(queue string, status models.JobStatus, limit, offset int) ([]*models.Job, int64, error) {
	return m.store.ListJobs(queue, status, limit, offset)
}

func (m *Manager) GetStats() (*models.SystemStats, error) {
	st, err := m.store.GetStats()
	if err != nil {
		return nil, err
	}
	st.Uptime = time.Since(m.startedAt).Round(time.Second).String()
	return st, nil
}

func (m *Manager) DeleteJob(id string) error {
	return m.store.DeleteJob(id)
}

func (m *Manager) RetryDead(queueName string) (int, error) {
	jobs, _, err := m.store.ListJobs(queueName, models.StatusDead, 1000, 0)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, job := range jobs {
		now := time.Now().UTC()
		if err := m.store.UpdateJob(job.ID, func(j *models.Job) {
			j.Status = models.StatusPending
			j.Attempts = 0
			j.Error = ""
			j.RunAt = now
		}); err != nil {
			continue
		}
		job.Status = models.StatusPending
		m.mu.Lock()
		m.getOrCreate(job.Queue).Push(job)
		m.mu.Unlock()
		count++
	}
	if count > 0 {
		m.signal()
	}
	return count, nil
}

func (m *Manager) tryDequeue(queues []string) *models.Job {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	for _, name := range queues {
		pq, ok := m.queues[name]
		if !ok {
			continue
		}
		for pq.Len() > 0 {
			top := pq.Peek()
			if top.RunAt.After(now) {
				break
			}
			job := pq.Pop()
			start := now
			job.Status = models.StatusRunning
			job.StartedAt = &start
			_ = m.store.SaveJob(job)
			return job
		}
	}
	return nil
}

func (m *Manager) getOrCreate(name string) *PriorityQueue {
	if pq, ok := m.queues[name]; ok {
		return pq
	}
	pq := NewPriorityQueue()
	m.queues[name] = pq
	return pq
}

func (m *Manager) signal() {
	select {
	case m.notify <- struct{}{}:
	default:
	}
}

func (m *Manager) loadFromStorage() {
	for _, status := range []models.JobStatus{models.StatusPending, models.StatusRetrying} {
		jobs, _, err := m.store.ListJobs("", status, 10000, 0)
		if err != nil {
			continue
		}
		for _, job := range jobs {
			m.getOrCreate(job.Queue).Push(job)
		}
		log.Printf("[nexus] loaded %d %s jobs", len(jobs), status)
	}
}

func (m *Manager) schedulerLoop() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		jobs, _, err := m.store.ListJobs("", models.StatusRetrying, 500, 0)
		if err != nil {
			continue
		}
		now := time.Now().UTC()
		m.mu.Lock()
		for _, job := range jobs {
			if !job.RunAt.After(now) {
				job.Status = models.StatusPending
				m.getOrCreate(job.Queue).Push(job)
				_ = m.store.UpdateJob(job.ID, func(j *models.Job) {
					j.Status = models.StatusPending
				})
			}
		}
		m.mu.Unlock()
	}
}
