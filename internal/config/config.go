// Package config defines configuration loading and validation for the worker.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

const (
	// Canonical environment variable keys.
	KeyAppEnv             = "APP_ENV"
	KeyLogLevel           = "LOG_LEVEL"
	KeyWorkerName         = "WORKER_NAME"
	KeyWorkerConcurrency  = "WORKER_CONCURRENCY"
	KeyWorkerPollInterval = "WORKER_POLL_INTERVAL"
	KeyQueueDriver        = "QUEUE_DRIVER"
	KeyRedisAddr          = "REDIS_ADDR"
	KeyRedisPassword      = "REDIS_PASSWORD"
	KeyRedisDB            = "REDIS_DB"
	KeyRedisQueue         = "REDIS_QUEUE"
	KeyRedisProcessing    = "REDIS_PROCESSING"

	// Allowed environment values.
	EnvDevelopment = "development"
	EnvProduction  = "production"

	// Queue driver values.
	QueueDriverMemory = "memory"
	QueueDriverRedis  = "redis"

	// Defaults for optional settings.
	DefaultAppEnv             = EnvProduction
	DefaultLogLevel           = "info"
	DefaultWorkerName         = "worker"
	DefaultWorkerConcurrency  = 4
	DefaultWorkerPollInterval = 2 * time.Second
	DefaultQueueDriver        = QueueDriverMemory
	DefaultRedisAddr          = "localhost:6379"
	DefaultRedisDB            = 0
)

// VarSpec describes a single configuration key.
type VarSpec struct {
	Key         string // environment variable name
	Example     string // human-friendly sample value
	Required    bool   // whether the worker must refuse to start without this value
	Default     string // default when unset (empty when required)
	Description string // what the variable controls
	Notes       string // extra guidance or policies
}

// Contract enumerates the authoritative configuration keys for the worker.
// .env loading is only permitted when APP_ENV=development; production must rely
// on environment variables supplied by the runtime.
var Contract = []VarSpec{
	{
		Key:         KeyWorkerName,
		Example:     DefaultWorkerName,
		Default:     DefaultWorkerName,
		Description: "Logical name for the worker service.",
	},
	{
		Key:         KeyWorkerConcurrency,
		Example:     strconv.Itoa(DefaultWorkerConcurrency),
		Default:     strconv.Itoa(DefaultWorkerConcurrency),
		Description: "Number of worker goroutines processing jobs.",
	},
	{
		Key:         KeyWorkerPollInterval,
		Example:     DefaultWorkerPollInterval.String(),
		Default:     DefaultWorkerPollInterval.String(),
		Description: "Polling interval used when the queue is empty.",
	},
	{
		Key:         KeyQueueDriver,
		Example:     DefaultQueueDriver,
		Default:     DefaultQueueDriver,
		Description: "Queue driver identifier (memory, redis).",
	},
	{
		Key:         KeyRedisAddr,
		Example:     DefaultRedisAddr,
		Default:     DefaultRedisAddr,
		Description: "Redis server address (host:port) for the redis queue driver.",
	},
	{
		Key:         KeyRedisPassword,
		Example:     "<empty>",
		Default:     "",
		Description: "Redis password (optional).",
	},
	{
		Key:         KeyRedisDB,
		Example:     strconv.Itoa(DefaultRedisDB),
		Default:     strconv.Itoa(DefaultRedisDB),
		Description: "Redis database index.",
	},
	{
		Key:         KeyRedisQueue,
		Example:     defaultRedisQueue(DefaultWorkerName),
		Default:     defaultRedisQueue(DefaultWorkerName),
		Description: "Redis list key for pending jobs.",
		Notes:       "Defaults to <worker_name>:queue when unset.",
	},
	{
		Key:         KeyRedisProcessing,
		Example:     defaultRedisProcessing(DefaultWorkerName),
		Default:     defaultRedisProcessing(DefaultWorkerName),
		Description: "Redis list key for in-flight jobs.",
		Notes:       "Defaults to <worker_name>:processing when unset.",
	},
	{
		Key:         KeyAppEnv,
		Example:     EnvDevelopment + " / " + EnvProduction,
		Default:     DefaultAppEnv,
		Description: "Runtime environment; controls dotenv usage.",
		Notes:       "Load .env files only when APP_ENV=" + EnvDevelopment + ".",
	},
	{
		Key:         KeyLogLevel,
		Example:     DefaultLogLevel,
		Default:     DefaultLogLevel,
		Description: "Overrides default log level.",
	},
}

// Config mirrors resolved configuration values after loading.
type Config struct {
	AppEnv             string
	LogLevel           string
	WorkerName         string
	WorkerConcurrency  int
	WorkerPollInterval time.Duration
	QueueDriver        string
	RedisAddr          string
	RedisPassword      string
	RedisDB            int
	RedisQueue         string
	RedisProcessing    string
}

// Load resolves configuration from the environment (with optional dotenv in development).
func Load() (Config, error) {
	appEnv, err := resolveAppEnv()
	if err != nil {
		return Config{}, err
	}

	if err := loadDotEnv(appEnv); err != nil {
		return Config{}, err
	}

	cfg := Config{
		AppEnv:     firstNonEmpty(normalizeEnv(os.Getenv(KeyAppEnv)), appEnv),
		LogLevel:   firstNonEmpty(strings.TrimSpace(os.Getenv(KeyLogLevel)), DefaultLogLevel),
		WorkerName: firstNonEmpty(strings.TrimSpace(os.Getenv(KeyWorkerName)), DefaultWorkerName),
	}

	if err := validateAppEnv(cfg.AppEnv); err != nil {
		return Config{}, err
	}

	concurrency, err := parseIntEnv(KeyWorkerConcurrency, DefaultWorkerConcurrency)
	if err != nil {
		return Config{}, err
	}
	if concurrency <= 0 {
		return Config{}, fmt.Errorf("invalid %s: must be greater than zero", KeyWorkerConcurrency)
	}
	cfg.WorkerConcurrency = concurrency

	pollInterval, err := parseDurationEnv(KeyWorkerPollInterval, DefaultWorkerPollInterval)
	if err != nil {
		return Config{}, err
	}
	if pollInterval <= 0 {
		return Config{}, fmt.Errorf("invalid %s: must be greater than zero", KeyWorkerPollInterval)
	}
	cfg.WorkerPollInterval = pollInterval

	queueDriver := firstNonEmpty(strings.TrimSpace(os.Getenv(KeyQueueDriver)), DefaultQueueDriver)
	queueDriver = strings.ToLower(queueDriver)
	if err := validateQueueDriver(queueDriver); err != nil {
		return Config{}, err
	}
	cfg.QueueDriver = queueDriver

	redisAddr := firstNonEmpty(strings.TrimSpace(os.Getenv(KeyRedisAddr)), DefaultRedisAddr)
	redisPassword := strings.TrimSpace(os.Getenv(KeyRedisPassword))
	redisDB, err := parseIntEnv(KeyRedisDB, DefaultRedisDB)
	if err != nil {
		return Config{}, err
	}
	if redisDB < 0 {
		return Config{}, fmt.Errorf("invalid %s: must be zero or greater", KeyRedisDB)
	}

	redisQueue := firstNonEmpty(strings.TrimSpace(os.Getenv(KeyRedisQueue)), defaultRedisQueue(cfg.WorkerName))
	redisProcessing := firstNonEmpty(strings.TrimSpace(os.Getenv(KeyRedisProcessing)), defaultRedisProcessing(cfg.WorkerName))

	cfg.RedisAddr = redisAddr
	cfg.RedisPassword = redisPassword
	cfg.RedisDB = redisDB
	cfg.RedisQueue = redisQueue
	cfg.RedisProcessing = redisProcessing

	return cfg, nil
}

// IsDevelopment reports if APP_ENV is development.
func (c Config) IsDevelopment() bool {
	return c.AppEnv == EnvDevelopment
}

// FormatRedacted returns a human-readable summary of the resolved configuration.
func FormatRedacted(cfg Config) string {
	lines := []string{
		"app_env: " + cfg.AppEnv,
		"log_level: " + cfg.LogLevel,
		"worker_name: " + cfg.WorkerName,
		fmt.Sprintf("worker_concurrency: %d", cfg.WorkerConcurrency),
		"worker_poll_interval: " + cfg.WorkerPollInterval.String(),
		"queue_driver: " + cfg.QueueDriver,
		"redis_addr: " + cfg.RedisAddr,
		"redis_password: " + maskSecret(cfg.RedisPassword),
		fmt.Sprintf("redis_db: %d", cfg.RedisDB),
		"redis_queue: " + cfg.RedisQueue,
		"redis_processing: " + cfg.RedisProcessing,
	}

	return strings.Join(lines, "\n")
}

func resolveAppEnv() (string, error) {
	if explicit := normalizeEnv(os.Getenv(KeyAppEnv)); explicit != "" {
		return explicit, nil
	}

	dotEnvValues, err := godotenv.Read()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return DefaultAppEnv, nil
		}
		return "", fmt.Errorf("read .env: %w", err)
	}

	if envFromFile := normalizeEnv(dotEnvValues[KeyAppEnv]); envFromFile != "" {
		return envFromFile, nil
	}

	return DefaultAppEnv, nil
}

func loadDotEnv(appEnv string) error {
	if appEnv != EnvDevelopment {
		return nil
	}

	if err := godotenv.Load(); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("load .env: %w", err)
	}

	return nil
}

func validateAppEnv(appEnv string) error {
	if appEnv == EnvDevelopment || appEnv == EnvProduction {
		return nil
	}

	return fmt.Errorf("invalid %s: must be %q or %q", KeyAppEnv, EnvDevelopment, EnvProduction)
}

func validateQueueDriver(value string) error {
	switch value {
	case QueueDriverMemory, QueueDriverRedis:
		return nil
	}

	return fmt.Errorf("invalid %s: unsupported driver %q", KeyQueueDriver, value)
}

func defaultRedisQueue(workerName string) string {
	return fmt.Sprintf("%s:queue", strings.TrimSpace(workerName))
}

func defaultRedisProcessing(workerName string) string {
	return fmt.Sprintf("%s:processing", strings.TrimSpace(workerName))
}

func parseIntEnv(key string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", key, err)
	}

	return parsed, nil
}

func parseDurationEnv(key string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", key, err)
	}

	return parsed, nil
}

func normalizeEnv(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

func firstNonEmpty(values ...string) string {
	for _, val := range values {
		if strings.TrimSpace(val) != "" {
			return strings.TrimSpace(val)
		}
	}
	return ""
}

func maskSecret(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "<empty>"
	}

	if len(value) <= 4 {
		return "***"
	}

	return value[:4] + "...redacted"
}
