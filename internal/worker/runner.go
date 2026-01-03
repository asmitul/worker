// Package worker provides the job processing loop.
package worker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"worker/internal/job"
	"worker/internal/logging"
	"worker/internal/queue"
)

const (
	// DefaultConcurrency is used when no explicit setting is provided.
	DefaultConcurrency = 4
	// DefaultPollInterval is used when no explicit setting is provided.
	DefaultPollInterval = 2 * time.Second
)

// Options configure the worker runtime.
type Options struct {
	Concurrency  int
	PollInterval time.Duration
}

// Runner processes jobs using a queue and a handler registry.
type Runner struct {
	queue        queue.Queue
	registry     *Registry
	logger       *logrus.Entry
	concurrency  int
	pollInterval time.Duration
}

// NewRunner constructs a Runner with basic validation.
func NewRunner(q queue.Queue, registry *Registry, logger *logrus.Entry, opts Options) (*Runner, error) {
	if q == nil {
		return nil, errors.New("queue is required")
	}
	if registry == nil {
		return nil, errors.New("registry is required")
	}
	if logger == nil {
		logger = logging.Logger()
	}

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}

	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = DefaultPollInterval
	}

	return &Runner{
		queue:        q,
		registry:     registry,
		logger:       logger,
		concurrency:  concurrency,
		pollInterval: pollInterval,
	}, nil
}

// Run starts job processing until the context is canceled.
func (r *Runner) Run(ctx context.Context) error {
	if r == nil {
		return errors.New("runner is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	r.logger.WithFields(logging.Fields{
		"event":         "startup",
		"concurrency":   r.concurrency,
		"poll_interval": r.pollInterval.String(),
	}).Info("worker started")

	var wg sync.WaitGroup

	for i := 0; i < r.concurrency; i++ {
		workerID := i + 1
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.workerLoop(ctx, workerID)
		}()
	}

	<-ctx.Done()
	r.logger.WithField("event", "shutdown_signal").Info("shutdown requested")

	wg.Wait()
	r.logger.WithField("event", "shutdown_complete").Info("worker stopped")
	return nil
}

func (r *Runner) workerLoop(ctx context.Context, workerID int) {
	for {
		if ctx.Err() != nil {
			return
		}

		j, err := r.queue.Fetch(ctx)
		if err != nil {
			switch {
			case errors.Is(err, queue.ErrEmpty):
				sleep(ctx, r.pollInterval)
				continue
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				return
			default:
				r.logger.WithError(err).WithFields(logging.Fields{
					"event":     "queue_fetch_error",
					"worker_id": workerID,
				}).Warn("queue fetch failed")
				sleep(ctx, r.pollInterval)
				continue
			}
		}

		fields := jobFields(j, workerID)
		if err := r.registry.Handle(ctx, j); err != nil {
			fields["event"] = "job_failed"
			r.logger.WithError(err).WithFields(fields).Warn("job failed")

			if nackErr := r.queue.Nack(ctx, j, err); nackErr != nil {
				r.logger.WithError(nackErr).WithFields(fields).Warn("job nack failed")
			}

			continue
		}

		if err := r.queue.Ack(ctx, j); err != nil {
			fields["event"] = "job_ack_failed"
			r.logger.WithError(err).WithFields(fields).Warn("job ack failed")
			continue
		}

		fields["event"] = "job_done"
		r.logger.WithFields(fields).Info("job completed")
	}
}

func jobFields(j job.Job, workerID int) logrus.Fields {
	fields := logrus.Fields{
		"worker_id": workerID,
		"job_type":  j.Type,
	}

	if strings.TrimSpace(j.ID) != "" {
		fields["job_id"] = j.ID
	}
	if !j.EnqueuedAt.IsZero() {
		fields["enqueued_at"] = j.EnqueuedAt.UTC().Format(time.RFC3339Nano)
	}

	return fields
}

func sleep(ctx context.Context, duration time.Duration) {
	if duration <= 0 {
		return
	}

	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
