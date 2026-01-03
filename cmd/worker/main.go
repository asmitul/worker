package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	redis "github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"

	"worker/internal/config"
	"worker/internal/job"
	"worker/internal/logging"
	"worker/internal/queue"
	"worker/internal/worker"
)

const (
	jobTypeHeartbeat = "heartbeat"
	jobTypeEcho      = "echo"
)

func main() {
	configOnly := flag.Bool("config-only", false, "load and print configuration then exit")
	seedDemo := flag.Bool("seed-demo", false, "seed demo jobs into the queue")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		logging.Error("configuration error", logging.Fields{"error": err})
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		os.Exit(1)
	}

	logger, err := logging.Setup(cfg)
	if err != nil {
		logging.Error("logger setup error", logging.Fields{"error": err})
		fmt.Fprintf(os.Stderr, "logger setup error: %v\n", err)
		os.Exit(1)
	}

	if *configOnly {
		logging.Info("configuration check", logging.Fields{"event": "config_only"})
		fmt.Println("configuration check: ok")
		fmt.Println(config.FormatRedacted(cfg))
		return
	}

	var q queue.Queue
	var enqueueTarget enqueueable
	pollInterval := cfg.WorkerPollInterval
	var redisClient *redis.Client
	switch cfg.QueueDriver {
	case config.DefaultQueueDriver:
		memQueue := queue.NewMemoryQueue()
		q = memQueue
		enqueueTarget = memQueue
	case config.QueueDriverRedis:
		redisClient = redis.NewClient(&redis.Options{
			Addr:     cfg.RedisAddr,
			Password: cfg.RedisPassword,
			DB:       cfg.RedisDB,
		})
		pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := redisClient.Ping(pingCtx).Err(); err != nil {
			cancel()
			logger.WithError(err).Error("redis ping error")
			fmt.Fprintf(os.Stderr, "redis ping error: %v\n", err)
			os.Exit(1)
		}
		cancel()

		redisQueue, err := queue.NewRedisQueue(redisClient, queue.RedisOptions{
			PendingKey:    cfg.RedisQueue,
			ProcessingKey: cfg.RedisProcessing,
			BlockTimeout:  cfg.WorkerPollInterval,
		})
		if err != nil {
			logger.WithError(err).Error("redis queue setup error")
			fmt.Fprintf(os.Stderr, "redis queue setup error: %v\n", err)
			os.Exit(1)
		}
		q = redisQueue
		enqueueTarget = redisQueue
		pollInterval = 0
	default:
		logger.WithField("queue_driver", cfg.QueueDriver).Error("unsupported queue driver")
		fmt.Fprintf(os.Stderr, "unsupported queue driver: %s\n", cfg.QueueDriver)
		os.Exit(1)
	}

	if redisClient != nil {
		defer redisClient.Close()
	}

	if *seedDemo {
		if enqueueTarget == nil {
			logger.Error("demo seed error", logrus.Fields{"error": "queue driver does not support enqueue"})
			fmt.Fprintln(os.Stderr, "demo seed error: queue driver does not support enqueue")
			os.Exit(1)
		}
		if err := seedDemoJobs(enqueueTarget); err != nil {
			logger.WithError(err).Error("demo seed error")
			fmt.Fprintf(os.Stderr, "demo seed error: %v\n", err)
			os.Exit(1)
		}
	}

	registry := worker.NewRegistry()
	if err := registerHandlers(registry, logger); err != nil {
		logger.WithError(err).Error("handler registry error")
		fmt.Fprintf(os.Stderr, "handler registry error: %v\n", err)
		os.Exit(1)
	}

	runner, err := worker.NewRunner(q, registry, logger, worker.Options{
		Concurrency:  cfg.WorkerConcurrency,
		PollInterval: pollInterval,
	})
	if err != nil {
		logger.WithError(err).Error("worker setup error")
		fmt.Fprintf(os.Stderr, "worker setup error: %v\n", err)
		os.Exit(1)
	}

	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runner.Run(signalCtx); err != nil {
		logger.WithError(err).Error("worker runtime error")
		fmt.Fprintf(os.Stderr, "worker runtime error: %v\n", err)
		os.Exit(1)
	}
}

func registerHandlers(registry *worker.Registry, logger *logrus.Entry) error {
	if err := registry.Register(jobTypeHeartbeat, worker.HandlerFunc(func(ctx context.Context, j job.Job) error {
		logger.WithFields(logrus.Fields{
			"event":    "heartbeat",
			"job_id":   j.ID,
			"job_type": j.Type,
		}).Info("heartbeat job handled")
		return nil
	})); err != nil {
		return err
	}

	if err := registry.Register(jobTypeEcho, worker.HandlerFunc(func(ctx context.Context, j job.Job) error {
		logger.WithFields(logrus.Fields{
			"event":    "echo",
			"job_id":   j.ID,
			"job_type": j.Type,
			"payload":  string(j.Payload),
		}).Info("echo job handled")
		return nil
	})); err != nil {
		return err
	}

	return nil
}

type enqueueable interface {
	Enqueue(context.Context, job.Job) error
}

func seedDemoJobs(target enqueueable) error {
	ctx := context.Background()

	if err := target.Enqueue(ctx, job.New(jobTypeHeartbeat, nil)); err != nil {
		return err
	}

	payload := []byte("hello from the worker")
	if err := target.Enqueue(ctx, job.New(jobTypeEcho, payload)); err != nil {
		return err
	}

	return nil
}
