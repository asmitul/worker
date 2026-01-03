// Package queue defines the contract for job queues.
package queue

import (
	"context"
	"errors"

	"worker/internal/job"
)

// ErrEmpty indicates the queue has no jobs available.
var ErrEmpty = errors.New("queue empty")

// Queue represents a source of jobs for the worker.
// Fetch should respect context cancellation and return ErrEmpty when no jobs are available.
type Queue interface {
	Fetch(ctx context.Context) (job.Job, error)
	Ack(ctx context.Context, job job.Job) error
	Nack(ctx context.Context, job job.Job, err error) error
}
