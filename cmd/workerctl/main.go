package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	relredis "github.com/redis/go-redis/v9"

	"worker/internal/config"
	"worker/internal/job"
	"worker/internal/queue"
)

const (
	commandEnqueue = "enqueue"
	defaultTimeout = 5 * time.Second
)

func main() {
	if len(os.Args) < 2 {
		usage(os.Stderr)
		os.Exit(1)
	}

	switch os.Args[1] {
	case commandEnqueue:
		if err := runEnqueue(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "enqueue error: %v\n", err)
			os.Exit(1)
		}
	default:
		usage(os.Stderr)
		os.Exit(1)
	}
}

func runEnqueue(args []string) error {
	fs := flag.NewFlagSet(commandEnqueue, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.Usage = func() {
		usage(os.Stderr)
		fs.PrintDefaults()
	}

	jobType := fs.String("type", "", "job type (required)")
	payload := fs.String("payload", "", "payload string")
	payloadFile := fs.String("payload-file", "", "path to payload file")
	count := fs.Int("count", 1, "number of jobs to enqueue")
	timeout := fs.Duration("timeout", defaultTimeout, "enqueue timeout")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*jobType) == "" {
		return errors.New("-type is required")
	}
	if strings.TrimSpace(*payload) != "" && strings.TrimSpace(*payloadFile) != "" {
		return errors.New("use either -payload or -payload-file")
	}
	if *count <= 0 {
		return errors.New("-count must be greater than zero")
	}
	if *timeout <= 0 {
		return errors.New("-timeout must be greater than zero")
	}

	payloadBytes, err := resolvePayload(*payload, *payloadFile)
	if err != nil {
		return err
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if cfg.QueueDriver != config.QueueDriverRedis {
		return fmt.Errorf("QUEUE_DRIVER is %q; set it to %q", cfg.QueueDriver, config.QueueDriverRedis)
	}

	client := relredis.NewClient(&relredis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer client.Close()

	pingCtx, cancel := context.WithTimeout(context.Background(), *timeout)
	if err := client.Ping(pingCtx).Err(); err != nil {
		cancel()
		return fmt.Errorf("redis ping error: %w", err)
	}
	cancel()

	redisQueue, err := queue.NewRedisQueue(client, queue.RedisOptions{
		PendingKey:    cfg.RedisQueue,
		ProcessingKey: cfg.RedisProcessing,
		BlockTimeout:  cfg.WorkerPollInterval,
	})
	if err != nil {
		return err
	}

	enqueueCtx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	for i := 0; i < *count; i++ {
		j := job.New(*jobType, payloadBytes)
		if err := redisQueue.Enqueue(enqueueCtx, j); err != nil {
			return err
		}
		fmt.Printf("enqueued job %s (%s)\n", j.ID, j.Type)
	}

	return nil
}

func resolvePayload(payload string, payloadFile string) ([]byte, error) {
	payload = strings.TrimSpace(payload)
	payloadFile = strings.TrimSpace(payloadFile)

	if payloadFile != "" {
		data, err := os.ReadFile(payloadFile)
		if err != nil {
			return nil, fmt.Errorf("read payload file: %w", err)
		}
		return data, nil
	}

	return []byte(payload), nil
}

func usage(w io.Writer) {
	fmt.Fprintf(w, "Usage:\n")
	fmt.Fprintf(w, "  workerctl %s -type <job_type> [-payload <string> | -payload-file <path>] [-count N] [-timeout 5s]\n", commandEnqueue)
}
