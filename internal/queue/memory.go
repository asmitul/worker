// Package queue contains queue implementations for the worker.
package queue

import (
	"context"
	"sync"

	"worker/internal/job"
)

// MemoryQueue is a simple in-memory queue suitable for local development.
type MemoryQueue struct {
	mu   sync.Mutex
	jobs []job.Job
}

// NewMemoryQueue creates an empty in-memory queue.
func NewMemoryQueue() *MemoryQueue {
	return &MemoryQueue{jobs: make([]job.Job, 0)}
}

// Enqueue adds a job to the end of the queue.
func (q *MemoryQueue) Enqueue(ctx context.Context, j job.Job) error {
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.jobs = append(q.jobs, j)
	return nil
}

// Fetch returns the next job from the queue or ErrEmpty if none exist.
func (q *MemoryQueue) Fetch(ctx context.Context) (job.Job, error) {
	if ctx != nil {
		select {
		case <-ctx.Done():
			return job.Job{}, ctx.Err()
		default:
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.jobs) == 0 {
		return job.Job{}, ErrEmpty
	}

	next := q.jobs[0]
	q.jobs = q.jobs[1:]
	return next, nil
}

// Ack acknowledges successful processing. It's a no-op for memory queues.
func (q *MemoryQueue) Ack(ctx context.Context, j job.Job) error {
	return nil
}

// Nack requeues the job for another attempt.
func (q *MemoryQueue) Nack(ctx context.Context, j job.Job, err error) error {
	return q.Enqueue(ctx, j)
}
