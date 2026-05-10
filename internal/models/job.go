package models

import "time"

// Priority defines job execution urgency (higher = more urgent)
type Priority int

const (
	PriorityLow      Priority = 1
	PriorityNormal   Priority = 5
	PriorityHigh     Priority = 10
	PriorityCritical Priority = 20
)

// JobStatus is the lifecycle state of a job
type JobStatus string

const (
	StatusPending   JobStatus = "pending"
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusDead      JobStatus = "dead"
	StatusRetrying  JobStatus = "retrying"
)

// Job is the core unit of work in Nexus
type Job struct {
	ID          string            `json:"id"`
	Queue       string            `json:"queue"`
	Type        string            `json:"type"`
	Payload     []byte            `json:"payload"`
	Priority    Priority          `json:"priority"`
	Status      JobStatus         `json:"status"`
	Attempts    int               `json:"attempts"`
	MaxAttempts int               `json:"max_attempts"`
	Error       string            `json:"error,omitempty"`
	Result      []byte            `json:"result,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
	RunAt       time.Time         `json:"run_at"`
	StartedAt   *time.Time        `json:"started_at,omitempty"`
	FinishedAt  *time.Time        `json:"finished_at,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Timeout     time.Duration     `json:"timeout"`
}

// EnqueueRequest is the API payload to submit a new job
type EnqueueRequest struct {
	Queue       string            `json:"queue"`
	Type        string            `json:"type"`
	Payload     interface{}       `json:"payload"`
	Priority    Priority          `json:"priority,omitempty"`
	MaxAttempts int               `json:"max_attempts,omitempty"`
	RunAt       *time.Time        `json:"run_at,omitempty"`
	TimeoutSec  int               `json:"timeout_seconds,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// QueueStats holds aggregated stats for a single named queue
type QueueStats struct {
	Name      string `json:"name"`
	Pending   int64  `json:"pending"`
	Running   int64  `json:"running"`
	Completed int64  `json:"completed"`
	Dead      int64  `json:"dead"`
	Total     int64  `json:"total"`
}

// SystemStats is the top-level health/stats payload
type SystemStats struct {
	Queues        []QueueStats `json:"queues"`
	TotalPending  int64        `json:"total_pending"`
	TotalRunning  int64        `json:"total_running"`
	TotalComplete int64        `json:"total_completed"`
	TotalFailed   int64        `json:"total_failed"`
	WorkerCount   int          `json:"worker_count"`
	Uptime        string       `json:"uptime"`
}
