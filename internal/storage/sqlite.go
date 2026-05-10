package storage

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/primelpj/nexus/internal/models"
)

const schema = `
CREATE TABLE IF NOT EXISTS jobs (
	id           TEXT PRIMARY KEY,
	queue        TEXT NOT NULL,
	type         TEXT NOT NULL,
	payload      BLOB,
	priority     INTEGER NOT NULL DEFAULT 5,
	status       TEXT NOT NULL DEFAULT 'pending',
	attempts     INTEGER NOT NULL DEFAULT 0,
	max_attempts INTEGER NOT NULL DEFAULT 3,
	error        TEXT NOT NULL DEFAULT '',
	result       BLOB,
	metadata     TEXT NOT NULL DEFAULT '{}',
	timeout_ns   INTEGER NOT NULL DEFAULT 30000000000,
	run_at       TEXT NOT NULL,
	created_at   TEXT NOT NULL,
	updated_at   TEXT NOT NULL,
	started_at   TEXT,
	finished_at  TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_queue_status  ON jobs(queue, status);
CREATE INDEX IF NOT EXISTS idx_jobs_run_at         ON jobs(run_at);
`

// Store is the persistence interface for Nexus
type Store interface {
	SaveJob(job *models.Job) error
	GetJob(id string) (*models.Job, error)
	UpdateJob(id string, fn func(*models.Job)) error
	ListJobs(queue string, status models.JobStatus, limit, offset int) ([]*models.Job, int64, error)
	GetStats() (*models.SystemStats, error)
	DeleteJob(id string) error
	Close() error
}

// SQLiteStore is a WAL-mode SQLite backend
type SQLiteStore struct {
	db *sql.DB
}

func NewSQLiteStore(path string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return &SQLiteStore{db: db}, nil
}

func (s *SQLiteStore) Close() error { return s.db.Close() }

// ---- helpers ----

func ts(t time.Time) string      { return t.UTC().Format(time.RFC3339Nano) }
func pt(v string) time.Time      { t, _ := time.Parse(time.RFC3339Nano, v); return t }
func ptp(v *string) *time.Time {
	if v == nil { return nil }
	t := pt(*v); return &t
}

func jobToRow(j *models.Job) (meta string, startedAt, finishedAt *string) {
	b, _ := json.Marshal(j.Metadata)
	meta = string(b)
	if j.StartedAt != nil { s := ts(*j.StartedAt); startedAt = &s }
	if j.FinishedAt != nil { f := ts(*j.FinishedAt); finishedAt = &f }
	return
}

func scanJob(rows interface {
	Scan(...interface{}) error
}) (*models.Job, error) {
	var (
		id, queue, typ, status, errStr, meta, runAt, createdAt, updatedAt string
		payload, result                                                     []byte
		priority, attempts, maxAttempts                                     int
		timeoutNS                                                           int64
		startedAt, finishedAt                                              *string
	)
	if err := rows.Scan(&id, &queue, &typ, &payload, &priority, &status,
		&attempts, &maxAttempts, &errStr, &result, &meta, &timeoutNS,
		&runAt, &createdAt, &updatedAt, &startedAt, &finishedAt); err != nil {
		return nil, err
	}
	var metadata map[string]string
	_ = json.Unmarshal([]byte(meta), &metadata)
	return &models.Job{
		ID: id, Queue: queue, Type: typ, Payload: payload,
		Priority: models.Priority(priority), Status: models.JobStatus(status),
		Attempts: attempts, MaxAttempts: maxAttempts,
		Error: errStr, Result: result, Metadata: metadata,
		Timeout:    time.Duration(timeoutNS),
		RunAt:      pt(runAt),
		CreatedAt:  pt(createdAt),
		UpdatedAt:  pt(updatedAt),
		StartedAt:  ptp(startedAt),
		FinishedAt: ptp(finishedAt),
	}, nil
}

const selectCols = `id, queue, type, payload, priority, status, attempts,
	max_attempts, error, result, metadata, timeout_ns, run_at,
	created_at, updated_at, started_at, finished_at`

// ---- CRUD ----

func (s *SQLiteStore) SaveJob(j *models.Job) error {
	meta, sa, fa := jobToRow(j)
	_, err := s.db.Exec(`INSERT OR REPLACE INTO jobs
		(id,queue,type,payload,priority,status,attempts,max_attempts,error,result,
		 metadata,timeout_ns,run_at,created_at,updated_at,started_at,finished_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		j.ID, j.Queue, j.Type, j.Payload, int(j.Priority), string(j.Status),
		j.Attempts, j.MaxAttempts, j.Error, j.Result,
		meta, int64(j.Timeout),
		ts(j.RunAt), ts(j.CreatedAt), ts(j.UpdatedAt), sa, fa)
	return err
}

func (s *SQLiteStore) GetJob(id string) (*models.Job, error) {
	row := s.db.QueryRow("SELECT "+selectCols+" FROM jobs WHERE id=?", id)
	job, err := scanJob(row)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("job %s not found", id)
	}
	return job, err
}

func (s *SQLiteStore) UpdateJob(id string, fn func(*models.Job)) error {
	job, err := s.GetJob(id)
	if err != nil {
		return err
	}
	fn(job)
	job.UpdatedAt = time.Now().UTC()
	return s.SaveJob(job)
}

func (s *SQLiteStore) ListJobs(queue string, status models.JobStatus, limit, offset int) ([]*models.Job, int64, error) {
	args := []interface{}{}
	where := "1=1"
	if queue != "" {
		where += " AND queue=?"; args = append(args, queue)
	}
	if status != "" {
		where += " AND status=?"; args = append(args, string(status))
	}
	if limit <= 0 || limit > 1000 { limit = 50 }

	var total int64
	if err := s.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	args = append(args, limit, offset)
	rows, err := s.db.Query("SELECT "+selectCols+" FROM jobs WHERE "+where+
		" ORDER BY priority DESC, created_at ASC LIMIT ? OFFSET ?", args...)
	if err != nil { return nil, 0, err }
	defer rows.Close()

	var jobs []*models.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil { continue }
		jobs = append(jobs, j)
	}
	return jobs, total, rows.Err()
}

func (s *SQLiteStore) GetStats() (*models.SystemStats, error) {
	rows, err := s.db.Query("SELECT queue, status, COUNT(*) FROM jobs GROUP BY queue, status")
	if err != nil { return nil, err }
	defer rows.Close()

	qmap := map[string]*models.QueueStats{}
	var st models.SystemStats
	for rows.Next() {
		var q, status string; var cnt int64
		if err := rows.Scan(&q, &status, &cnt); err != nil { continue }
		if _, ok := qmap[q]; !ok { qmap[q] = &models.QueueStats{Name: q} }
		qs := qmap[q]
		qs.Total += cnt
		switch models.JobStatus(status) {
		case models.StatusPending:
			qs.Pending += cnt; st.TotalPending += cnt
		case models.StatusRunning:
			qs.Running += cnt; st.TotalRunning += cnt
		case models.StatusCompleted:
			qs.Completed += cnt; st.TotalComplete += cnt
		case models.StatusFailed, models.StatusDead, models.StatusRetrying:
			qs.Dead += cnt; st.TotalFailed += cnt
		}
	}
	for _, qs := range qmap { st.Queues = append(st.Queues, *qs) }
	return &st, rows.Err()
}

func (s *SQLiteStore) DeleteJob(id string) error {
	_, err := s.db.Exec("DELETE FROM jobs WHERE id=?", id)
	return err
}
