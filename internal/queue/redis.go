// Package queue contains queue implementations for the worker.
package queue

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	redis "github.com/redis/go-redis/v9"

	"worker/internal/job"
)

const defaultRedisBlockTimeout = 1 * time.Second

// RedisOptions configures the Redis-backed queue.
type RedisOptions struct {
	PendingKey    string
	ProcessingKey string
	BlockTimeout  time.Duration
}

// RedisQueue stores jobs in Redis lists with a processing buffer.
type RedisQueue struct {
	client        *redis.Client
	pendingKey    string
	processingKey string
	blockTimeout  time.Duration
}

type redisJob struct {
	ID         string `json:"id"`
	Type       string `json:"type"`
	Payload    string `json:"payload,omitempty"`
	EnqueuedAt string `json:"enqueued_at"`
}

// NewRedisQueue constructs a Redis-backed queue.
func NewRedisQueue(client *redis.Client, opts RedisOptions) (*RedisQueue, error) {
	if client == nil {
		return nil, errors.New("redis client is required")
	}

	pendingKey := strings.TrimSpace(opts.PendingKey)
	if pendingKey == "" {
		return nil, errors.New("pending key is required")
	}

	processingKey := strings.TrimSpace(opts.ProcessingKey)
	if processingKey == "" {
		return nil, errors.New("processing key is required")
	}

	blockTimeout := opts.BlockTimeout
	if blockTimeout <= 0 {
		blockTimeout = defaultRedisBlockTimeout
	}

	return &RedisQueue{
		client:        client,
		pendingKey:    pendingKey,
		processingKey: processingKey,
		blockTimeout:  blockTimeout,
	}, nil
}

// Enqueue pushes a job onto the Redis pending list.
func (q *RedisQueue) Enqueue(ctx context.Context, j job.Job) error {
	if q == nil {
		return errors.New("redis queue is required")
	}

	payload, err := encodeRedisJob(j)
	if err != nil {
		return err
	}

	return q.client.LPush(ctx, q.pendingKey, payload).Err()
}

// Fetch moves the next job into the processing list or returns ErrEmpty when none are available.
func (q *RedisQueue) Fetch(ctx context.Context) (job.Job, error) {
	if q == nil {
		return job.Job{}, errors.New("redis queue is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	payload, err := q.client.BRPopLPush(ctx, q.pendingKey, q.processingKey, q.blockTimeout).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return job.Job{}, ErrEmpty
		}
		return job.Job{}, err
	}

	return decodeRedisJob(payload)
}

// Ack removes the job from the processing list.
func (q *RedisQueue) Ack(ctx context.Context, j job.Job) error {
	if q == nil {
		return errors.New("redis queue is required")
	}

	payload, err := encodeRedisJob(j)
	if err != nil {
		return err
	}

	removed, err := q.client.LRem(ctx, q.processingKey, 1, payload).Result()
	if err != nil {
		return err
	}
	if removed == 0 {
		return fmt.Errorf("job not found in processing list")
	}

	return nil
}

// Nack removes the job from processing and requeues it.
func (q *RedisQueue) Nack(ctx context.Context, j job.Job, err error) error {
	if q == nil {
		return errors.New("redis queue is required")
	}

	payload, encodeErr := encodeRedisJob(j)
	if encodeErr != nil {
		return encodeErr
	}

	pipe := q.client.TxPipeline()
	pipe.LRem(ctx, q.processingKey, 1, payload)
	pipe.LPush(ctx, q.pendingKey, payload)

	_, execErr := pipe.Exec(ctx)
	return execErr
}

func encodeRedisJob(j job.Job) (string, error) {
	payload := ""
	if len(j.Payload) > 0 {
		payload = base64.StdEncoding.EncodeToString(j.Payload)
	}

	enqueuedAt := j.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = time.Now().UTC()
	}

	wire := redisJob{
		ID:         strings.TrimSpace(j.ID),
		Type:       strings.TrimSpace(j.Type),
		Payload:    payload,
		EnqueuedAt: enqueuedAt.UTC().Format(time.RFC3339Nano),
	}

	encoded, err := json.Marshal(wire)
	if err != nil {
		return "", fmt.Errorf("encode redis job: %w", err)
	}

	return string(encoded), nil
}

func decodeRedisJob(payload string) (job.Job, error) {
	var wire redisJob
	if err := json.Unmarshal([]byte(payload), &wire); err != nil {
		return job.Job{}, fmt.Errorf("decode redis job: %w", err)
	}

	var decodedPayload []byte
	if strings.TrimSpace(wire.Payload) != "" {
		bytes, err := base64.StdEncoding.DecodeString(wire.Payload)
		if err != nil {
			return job.Job{}, fmt.Errorf("decode redis job payload: %w", err)
		}
		decodedPayload = bytes
	}

	var enqueuedAt time.Time
	if strings.TrimSpace(wire.EnqueuedAt) != "" {
		parsed, err := time.Parse(time.RFC3339Nano, wire.EnqueuedAt)
		if err != nil {
			return job.Job{}, fmt.Errorf("decode redis job timestamp: %w", err)
		}
		enqueuedAt = parsed
	}

	return job.Job{
		ID:         strings.TrimSpace(wire.ID),
		Type:       strings.TrimSpace(wire.Type),
		Payload:    decodedPayload,
		EnqueuedAt: enqueuedAt,
	}, nil
}
