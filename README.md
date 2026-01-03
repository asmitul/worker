# Worker (Go) skeleton

Lightweight starter for a background worker. It keeps the core wiring (config, logging, queue contract, handler registry, graceful shutdown) so you can plug in your own queue driver and jobs.

## What's inside
- Environment config loader with validation (`internal/config`).
- Structured logging setup using logrus (`internal/logging`).
- Queue interface plus an in-memory implementation (`internal/queue`).
- Job handler registry and worker runner (`internal/worker`).
- Job model (`internal/job`).

## Configuration
Environment variables (all optional; defaults shown in `.env.example`):
- `APP_ENV`: `development` or `production` (controls dotenv loading).
- `LOG_LEVEL`: logrus log level (`info`, `debug`, `warn`, `error`, ...).
- `WORKER_NAME`: logical name for the worker service.
- `WORKER_CONCURRENCY`: number of worker goroutines.
- `WORKER_POLL_INTERVAL`: sleep duration when the queue is empty (`2s`, `500ms`).
- `QUEUE_DRIVER`: queue driver identifier (`memory` or `redis`).
- `REDIS_ADDR`: redis address (`localhost:6379`).
- `REDIS_PASSWORD`: redis password (optional).
- `REDIS_DB`: redis database index.
- `REDIS_QUEUE`: redis list key for pending jobs (default `<worker_name>:queue`).
- `REDIS_PROCESSING`: redis list key for in-flight jobs (default `<worker_name>:processing`).

## Local development
- No external services are required with the default `memory` queue.
- Optional: copy `.env.example` to `.env`, set `APP_ENV=development` to load it, and edit as needed.
- Optional (if you add a Redis queue driver): start Redis with `docker compose -f docker-compose.local.yml up -d`.
- Run the worker: `go run ./cmd/worker` with env vars `APP_ENV`, `LOG_LEVEL`, `WORKER_NAME`, `WORKER_CONCURRENCY`, `WORKER_POLL_INTERVAL`, `QUEUE_DRIVER` (plus Redis vars when `QUEUE_DRIVER=redis`).
- Validate config: `go run ./cmd/worker -config-only`.
- Seed demo jobs (memory queue): `go run ./cmd/worker -seed-demo`.
- Enqueue a Redis job manually: `QUEUE_DRIVER=redis go run ./cmd/workerctl enqueue -type echo -payload "hello"`.

## CLI helper (workerctl)
- Enqueue from a file: `QUEUE_DRIVER=redis go run ./cmd/workerctl enqueue -type echo -payload-file ./payload.txt`.
- Enqueue multiple jobs: `QUEUE_DRIVER=redis go run ./cmd/workerctl enqueue -type echo -payload "hello" -count 5`.

## CI/CD
- `CI` workflow: gofmt, go test, go build on pushes/PRs.
- `Release` workflow: builds and pushes a Docker image to GHCR on successful CI runs.
- `Production Deploy` workflow: deploys the GHCR image to a VPS via SSH on successful Release from `main`.

Required GitHub secrets for deployment:
- `VPS_HOST`, `VPS_USER`, `VPS_PORT`, `SSH_KEY`
- Optional (if using Redis): `REDIS_PASSWORD`

Optional GitHub repository variables for deployment:
- `LOG_LEVEL`, `WORKER_NAME`, `WORKER_CONCURRENCY`, `WORKER_POLL_INTERVAL`, `QUEUE_DRIVER`
- Optional (if using Redis): `REDIS_ADDR`, `REDIS_DB`, `REDIS_QUEUE`, `REDIS_PROCESSING`

## Next steps
- Replace the memory queue with your queue driver.
- Register real job handlers in `cmd/worker/main.go` or a dedicated package.
