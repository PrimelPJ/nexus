package worker

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/primelpj/nexus/internal/models"
	"github.com/primelpj/nexus/internal/queue"
)

// Pool manages a fixed number of concurrent workers
type Pool struct {
	manager    *queue.Manager
	size       int
	queues     []string
	wg         sync.WaitGroup
	cancelFunc context.CancelFunc
	mu         sync.Mutex
	processed  int64
	failed     int64
}

func NewPool(manager *queue.Manager, size int) *Pool {
	if size <= 0 {
		size = 5
	}
	return &Pool{
		manager: manager,
		size:    size,
		queues:  []string{}, // empty = all queues polled dynamically
	}
}

// SetQueues restricts the pool to consume from specific queues
func (p *Pool) SetQueues(queues ...string) {
	p.queues = queues
}

// Start launches all worker goroutines
func (p *Pool) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	p.cancelFunc = cancel

	for i := 0; i < p.size; i++ {
		p.wg.Add(1)
		go p.runWorker(ctx, i)
	}
	log.Printf("[nexus] worker pool started with %d workers", p.size)
}

// Stop gracefully shuts down all workers
func (p *Pool) Stop() {
	log.Println("[nexus] stopping worker pool...")
	p.cancelFunc()
	p.wg.Wait()
	log.Println("[nexus] worker pool stopped")
}

// Stats returns pool-level counters
func (p *Pool) Stats() (processed, failed int64, size int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.processed, p.failed, p.size
}

func (p *Pool) runWorker(ctx context.Context, id int) {
	defer p.wg.Done()
	log.Printf("[nexus] worker %d started", id)

	for {
		queues := p.resolveQueues()
		job, err := p.manager.Dequeue(ctx, queues)
		if err != nil {
			if ctx.Err() != nil {
				log.Printf("[nexus] worker %d stopping", id)
				return
			}
			continue
		}

		p.processJob(ctx, job)
	}
}

func (p *Pool) processJob(ctx context.Context, job *models.Job) {
	log.Printf("[nexus] processing job %s (type=%s queue=%s attempt=%d)", job.ID, job.Type, job.Queue, job.Attempts+1)

	timeout := job.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}

	jobCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	handler, ok := p.manager.GetHandler(job.Type)
	if !ok {
		err := fmt.Errorf("no handler registered for job type %q", job.Type)
		log.Printf("[nexus] %v", err)
		p.recordFailure(job.ID, err)
		return
	}

	result, err := handler(jobCtx, job)
	if err != nil {
		log.Printf("[nexus] job %s failed: %v", job.ID, err)
		p.recordFailure(job.ID, err)
		return
	}

	if err := p.manager.Complete(job.ID, result); err != nil {
		log.Printf("[nexus] failed to complete job %s: %v", job.ID, err)
	}

	p.mu.Lock()
	p.processed++
	p.mu.Unlock()
	log.Printf("[nexus] job %s completed successfully", job.ID)
}

func (p *Pool) recordFailure(jobID string, err error) {
	if ferr := p.manager.Fail(jobID, err); ferr != nil {
		log.Printf("[nexus] failed to record failure for job %s: %v", jobID, ferr)
	}
	p.mu.Lock()
	p.failed++
	p.mu.Unlock()
}

func (p *Pool) resolveQueues() []string {
	if len(p.queues) > 0 {
		return p.queues
	}
	// Consume from all known queues — manager will pick highest priority
	return []string{"default", "critical", "high", "low", "email", "notifications", "reports"}
}
