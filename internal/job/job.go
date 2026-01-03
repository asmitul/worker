// Package job defines the unit of work handled by the worker.
package job

import (
	"fmt"
	"time"
)

// Job captures the data needed to process a unit of work.
type Job struct {
	ID         string
	Type       string
	Payload    []byte
	EnqueuedAt time.Time
}

// New creates a new job with a simple time-based identifier.
func New(jobType string, payload []byte) Job {
	return Job{
		ID:         fmt.Sprintf("%d", time.Now().UnixNano()),
		Type:       jobType,
		Payload:    payload,
		EnqueuedAt: time.Now().UTC(),
	}
}
