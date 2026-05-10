package queue

import (
	"container/heap"

	"github.com/primelpj/nexus/internal/models"
)

type heapItem struct {
	job   *models.Job
	index int
}

type jobHeap []*heapItem

func (h jobHeap) Len() int { return len(h) }
func (h jobHeap) Less(i, j int) bool {
	if h[i].job.Priority != h[j].job.Priority {
		return h[i].job.Priority > h[j].job.Priority // max-heap on priority
	}
	return h[i].job.CreatedAt.Before(h[j].job.CreatedAt) // FIFO on tie
}
func (h jobHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *jobHeap) Push(x interface{}) {
	it := x.(*heapItem)
	it.index = len(*h)
	*h = append(*h, it)
}
func (h *jobHeap) Pop() interface{} {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	it.index = -1
	*h = old[:n-1]
	return it
}

// PriorityQueue is a thread-unsafe heap-backed job queue.
// Callers must hold the manager mutex.
type PriorityQueue struct {
	h *jobHeap
}

func NewPriorityQueue() *PriorityQueue {
	h := &jobHeap{}
	heap.Init(h)
	return &PriorityQueue{h: h}
}

func (pq *PriorityQueue) Push(job *models.Job) {
	heap.Push(pq.h, &heapItem{job: job})
}

func (pq *PriorityQueue) Pop() *models.Job {
	if pq.h.Len() == 0 {
		return nil
	}
	return heap.Pop(pq.h).(*heapItem).job
}

func (pq *PriorityQueue) Peek() *models.Job {
	if pq.h.Len() == 0 {
		return nil
	}
	return (*pq.h)[0].job
}

func (pq *PriorityQueue) Len() int { return pq.h.Len() }
