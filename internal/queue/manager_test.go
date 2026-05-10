package queue_test

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/primelpj/nexus/internal/models"
	"github.com/primelpj/nexus/internal/queue"
	"github.com/primelpj/nexus/internal/storage"
)

func newTestStore(t *testing.T) *storage.SQLiteStore {
	t.Helper()
	f, err := os.CreateTemp("", "nexus_test_*.db")
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	t.Cleanup(func() { os.Remove(f.Name()) })
	store, err := storage.NewSQLiteStore(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

func TestEnqueueAndDequeue(t *testing.T) {
	mgr := queue.NewManager(newTestStore(t))

	job, err := mgr.Enqueue(&models.EnqueueRequest{
		Queue:   "default",
		Type:    "test",
		Payload: map[string]string{"key": "value"},
	})
	if err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	if job.ID == "" {
		t.Fatal("Expected job ID")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	dequeued, err := mgr.Dequeue(ctx, []string{"default"})
	if err != nil {
		t.Fatalf("Dequeue failed: %v", err)
	}
	if dequeued.ID != job.ID {
		t.Fatalf("Expected job %s, got %s", job.ID, dequeued.ID)
	}
	if dequeued.Status != models.StatusRunning {
		t.Fatalf("Expected status running, got %s", dequeued.Status)
	}
}

func TestCompleteJob(t *testing.T) {
	mgr := queue.NewManager(newTestStore(t))

	job, _ := mgr.Enqueue(&models.EnqueueRequest{Queue: "q", Type: "t", Payload: nil})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	dequeued, _ := mgr.Dequeue(ctx, []string{"q"})
	if err := mgr.Complete(dequeued.ID, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}

	fetched, err := mgr.GetJob(job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if fetched.Status != models.StatusCompleted {
		t.Fatalf("Expected completed, got %s", fetched.Status)
	}
}

func TestRetryOnFailure(t *testing.T) {
	mgr := queue.NewManager(newTestStore(t))

	job, _ := mgr.Enqueue(&models.EnqueueRequest{
		Queue:       "retry-q",
		Type:        "flaky",
		Payload:     nil,
		MaxAttempts: 3,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	dequeued, _ := mgr.Dequeue(ctx, []string{"retry-q"})
	_ = mgr.Fail(dequeued.ID, fmt.Errorf("transient error"))

	fetched, _ := mgr.GetJob(job.ID)
	if fetched.Status != models.StatusRetrying {
		t.Fatalf("Expected retrying, got %s", fetched.Status)
	}
	if fetched.Attempts != 1 {
		t.Fatalf("Expected 1 attempt, got %d", fetched.Attempts)
	}
}

func TestDeadLetterQueue(t *testing.T) {
	mgr := queue.NewManager(newTestStore(t))

	job, _ := mgr.Enqueue(&models.EnqueueRequest{
		Queue:       "dlq-q",
		Type:        "failing",
		Payload:     nil,
		MaxAttempts: 1,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	dequeued, _ := mgr.Dequeue(ctx, []string{"dlq-q"})
	_ = mgr.Fail(dequeued.ID, fmt.Errorf("fatal error"))

	fetched, _ := mgr.GetJob(job.ID)
	if fetched.Status != models.StatusDead {
		t.Fatalf("Expected dead, got %s", fetched.Status)
	}
}

func TestPriorityOrdering(t *testing.T) {
	mgr := queue.NewManager(newTestStore(t))

	// Enqueue low priority first, then high
	_, _ = mgr.Enqueue(&models.EnqueueRequest{Queue: "prio", Type: "t", Payload: nil, Priority: models.PriorityLow})
	_, _ = mgr.Enqueue(&models.EnqueueRequest{Queue: "prio", Type: "t", Payload: nil, Priority: models.PriorityCritical})
	_, _ = mgr.Enqueue(&models.EnqueueRequest{Queue: "prio", Type: "t", Payload: nil, Priority: models.PriorityHigh})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	first, _ := mgr.Dequeue(ctx, []string{"prio"})
	second, _ := mgr.Dequeue(ctx, []string{"prio"})
	third, _ := mgr.Dequeue(ctx, []string{"prio"})

	_ = mgr.Complete(first.ID, nil)
	_ = mgr.Complete(second.ID, nil)
	_ = mgr.Complete(third.ID, nil)

	if first.Priority < second.Priority {
		t.Fatalf("Priority ordering wrong: first=%d second=%d", first.Priority, second.Priority)
	}
	if second.Priority < third.Priority {
		t.Fatalf("Priority ordering wrong: second=%d third=%d", second.Priority, third.Priority)
	}
}

func TestConcurrentEnqueue(t *testing.T) {
	mgr := queue.NewManager(newTestStore(t))

	var count int64
	const N = 50

	done := make(chan struct{})
	for i := 0; i < N; i++ {
		go func(i int) {
			defer func() { done <- struct{}{} }()
			_, err := mgr.Enqueue(&models.EnqueueRequest{
				Queue:   "concurrent",
				Type:    "noop",
				Payload: map[string]int{"i": i},
			})
			if err == nil {
				atomic.AddInt64(&count, 1)
			}
		}(i)
	}

	for i := 0; i < N; i++ {
		<-done
	}

	if atomic.LoadInt64(&count) != N {
		t.Fatalf("Expected %d enqueued, got %d", N, count)
	}
}
