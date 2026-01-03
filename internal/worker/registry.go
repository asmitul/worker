// Package worker provides the job handler registry.
package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"worker/internal/job"
)

// ErrUnknownJobType indicates no handler is registered for the job type.
var ErrUnknownJobType = errors.New("unknown job type")

// Handler processes a job.
type Handler interface {
	Handle(ctx context.Context, job job.Job) error
}

// HandlerFunc is a function adapter that implements Handler.
type HandlerFunc func(ctx context.Context, job job.Job) error

// Handle executes the handler function.
func (fn HandlerFunc) Handle(ctx context.Context, job job.Job) error {
	return fn(ctx, job)
}

// Registry stores handlers by job type.
type Registry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewRegistry creates an empty handler registry.
func NewRegistry() *Registry {
	return &Registry{handlers: make(map[string]Handler)}
}

// Register adds a handler for the given job type.
func (r *Registry) Register(jobType string, handler Handler) error {
	jobType = strings.TrimSpace(jobType)
	if jobType == "" {
		return errors.New("job type is required")
	}
	if handler == nil {
		return errors.New("handler is required")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.handlers[jobType]; exists {
		return fmt.Errorf("handler already registered for %q", jobType)
	}

	r.handlers[jobType] = handler
	return nil
}

// Handle dispatches the job to the matching handler.
func (r *Registry) Handle(ctx context.Context, job job.Job) error {
	if r == nil {
		return errors.New("registry is required")
	}

	r.mu.RLock()
	handler := r.handlers[job.Type]
	r.mu.RUnlock()

	if handler == nil {
		return fmt.Errorf("%w: %s", ErrUnknownJobType, job.Type)
	}

	return handler.Handle(ctx, job)
}
